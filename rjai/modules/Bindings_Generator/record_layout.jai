// Operation-owned immutable views of emitted C types and physical records.
#scope_module

Emitted_C_Type_Kind :: enum u8 {
    VOID;
    BOOLEAN;
    JAI_STRING;  // A wrapper value, never a C object or ABI parameter.
    NUMBER;
    POINTER;
    ARRAY;
    NOMINAL;
    FUNCTION;
    UNSUPPORTED;
}

Emitted_C_Nominal_Kind :: enum u8 {
    TYPEDEF;
    STRUCT;
    ENUM;
}

Emitted_C_Array_Type :: struct {
    element: *Emitted_C_Type;
    count: s64;
}

Emitted_C_Nominal_Type :: struct {
    kind: Emitted_C_Nominal_Kind;
    declaration: *Declaration;
    output_name: string;
    underlying: *Emitted_C_Type;
    record: *Prepared_C_Record;
}

Emitted_C_Function_Argument :: struct {
    source: *Declaration;
    name: string;
    output_name: string;
    type: *Emitted_C_Type;
}

Emitted_C_Function_Type :: struct {
    flags: Function_Type.Function_Type_Flags;
    return_type: *Emitted_C_Type;
    arguments: [..] Emitted_C_Function_Argument;
}

Emitted_C_Unsupported_Form :: struct {
    spelling: string;
    nominal_owner: *Declaration;
    is_function: bool;
    is_function_pointer: bool;
}

// Keep the discriminator with the overlapping payload so native visibility
// can distinguish active graph edges from an inactive pointer-shaped field.
Emitted_C_Type_Data :: union kind: Emitted_C_Type_Kind = .VOID {
    .NUMBER,, number_flags: Number_Flags;
    .POINTER,, pointer_to: *Emitted_C_Type;
    .ARRAY,, array: Emitted_C_Array_Type;
    .NOMINAL,, nominal: Emitted_C_Nominal_Type;
    .FUNCTION,, function: Emitted_C_Function_Type;
    .UNSUPPORTED,, unsupported: Emitted_C_Unsupported_Form;
}

// A sealed type form copies representation facts. source_identity is only an
// identity edge; row and type-form consumers must use the copied fields.
Emitted_C_Type :: struct {
    source_identity: *CType;
    size: s64;
    alignment: s64;
    is_const: bool;
    using data: Emitted_C_Type_Data;
}

Emitted_C_Type_Builder :: struct {
    generation: *Generator_State;
    record_plans: *Address_Map;
    by_source: Address_Map;
    active: [..] *CType;
}

Emitted_C_Type_Product_Pair :: struct {
    left: *Emitted_C_Type;
    right: *Emitted_C_Type;
}

Prepared_C_Record_Product_Pair :: struct {
    left: *Prepared_C_Record;
    right: *Prepared_C_Record;
}

emitted_c_type_products_match :: (
    left: *Emitted_C_Type,
    right: *Emitted_C_Type,
    allocator: Allocator,
) -> bool {
    pending_types: [..] Emitted_C_Type_Product_Pair;
    pending_types.allocator = allocator;
    defer array_free(pending_types);
    seen_types: [..] Emitted_C_Type_Product_Pair;
    seen_types.allocator = allocator;
    defer array_free(seen_types);
    pending_records: [..] Prepared_C_Record_Product_Pair;
    pending_records.allocator = allocator;
    defer array_free(pending_records);
    seen_records: [..] Prepared_C_Record_Product_Pair;
    seen_records.allocator = allocator;
    defer array_free(seen_records);
    array_add(*pending_types, .{left, right});

    while pending_types.count || pending_records.count {
        while pending_types.count {
            pair := pending_types[pending_types.count - 1];
            pending_types.count -= 1;
            if !pair.left || !pair.right return false;
            already_seen := false;
            for seen_types if it.left == pair.left && it.right == pair.right {
                already_seen = true;
                break;
            }
            if already_seen continue;
            array_add(*seen_types, pair);

            a := pair.left;
            b := pair.right;
            if a.kind != b.kind || a.size != b.size
                || a.alignment != b.alignment || a.is_const != b.is_const
            {
                return false;
            }
            if a.kind == {
                case .NUMBER;
                    if a.data.number_flags != b.data.number_flags return false;
                case .POINTER;
                    array_add(*pending_types, .{a.data.pointer_to, b.data.pointer_to});
                case .ARRAY;
                    if a.data.array.count != b.data.array.count return false;
                    array_add(*pending_types, .{
                        a.data.array.element, b.data.array.element,
                    });
                case .NOMINAL;
                    left_nominal := a.data.nominal;
                    right_nominal := b.data.nominal;
                    if left_nominal.kind != right_nominal.kind
                        || left_nominal.declaration != right_nominal.declaration
                        || left_nominal.output_name != right_nominal.output_name
                    {
                        return false;
                    }
                    if left_nominal.kind == .STRUCT {
                        if (left_nominal.record != null)
                                != (right_nominal.record != null)
                        {
                            return false;
                        }
                        if left_nominal.record {
                            array_add(*pending_records, .{
                                left_nominal.record, right_nominal.record,
                            });
                        }
                    } else {
                        array_add(*pending_types, .{
                            left_nominal.underlying, right_nominal.underlying,
                        });
                    }
                case .FUNCTION;
                    left_function := a.data.function;
                    right_function := b.data.function;
                    if left_function.flags != right_function.flags
                        || left_function.arguments.count != right_function.arguments.count
                    {
                        return false;
                    }
                    array_add(*pending_types, .{
                        left_function.return_type, right_function.return_type,
                    });
                    for index: 0..left_function.arguments.count - 1 {
                        left_argument := left_function.arguments[index];
                        right_argument := right_function.arguments[index];
                        if left_argument.name != right_argument.name
                            || left_argument.output_name != right_argument.output_name
                        {
                            return false;
                        }
                        array_add(*pending_types, .{
                            left_argument.type, right_argument.type,
                        });
                    }
                case .UNSUPPORTED;
                    // The spelling is diagnostic text; marker presence and
                    // nominal ownership carry the emitted form's semantics.
                    if (a.data.unsupported.spelling != "")
                            != (b.data.unsupported.spelling != "")
                        || a.data.unsupported.nominal_owner
                            != b.data.unsupported.nominal_owner
                        || a.data.unsupported.is_function != b.data.unsupported.is_function
                        || a.data.unsupported.is_function_pointer
                            != b.data.unsupported.is_function_pointer
                    {
                        return false;
                    }
                case .VOID; #through;
                case .JAI_STRING; #through;
                case .BOOLEAN;
            }
        }

        if pending_records.count {
            pair := pending_records[pending_records.count - 1];
            pending_records.count -= 1;
            if !pair.left && !pair.right continue;
            if !pair.left || !pair.right return false;
            already_seen := false;
            for seen_records if it.left == pair.left && it.right == pair.right {
                already_seen = true;
                break;
            }
            if already_seen continue;
            array_add(*seen_records, pair);

            a := pair.left;
            b := pair.right;
            if a.record != b.record || a.output_name != b.output_name
                || a.body_owner != b.body_owner
                || a.body_owner_name != b.body_owner_name
                || a.source_backed != b.source_backed
                || a.requires_body_owner != b.requires_body_owner
                || a.uses_packed_inner != b.uses_packed_inner
                || a.packed_inner_name != b.packed_inner_name
                || a.packed_data_name != b.packed_data_name
                || a.packed_view_name != b.packed_view_name
                || a.size != b.size || a.alignment != b.alignment
                || a.is_union != b.is_union || a.is_packed != b.is_packed
                || a.has_flexible_tail != b.has_flexible_tail
                || a.layout_valid != b.layout_valid
                || a.failure_member != b.failure_member
                || a.representation != b.representation
                || a.rows.count != b.rows.count
                || a.packed_inner_rows.count != b.packed_inner_rows.count
                || a.bitfields.count != b.bitfields.count
                || a.bitfield_spans.count != b.bitfield_spans.count
            {
                return false;
            }
            for row_index: 0..a.rows.count - 1 {
                left_row := a.rows[row_index];
                right_row := b.rows[row_index];
                if left_row.source != right_row.source
                    || left_row.name != right_row.name
                    || left_row.output_name != right_row.output_name
                    || left_row.offset != right_row.offset
                    || left_row.size != right_row.size
                    || left_row.alignment != right_row.alignment
                    || left_row.role != right_row.role
                    || left_row.is_private != right_row.is_private
                {
                    return false;
                }
                array_add(*pending_types, .{left_row.type, right_row.type});
            }
            for row_index: 0..a.packed_inner_rows.count - 1 {
                left_row := a.packed_inner_rows[row_index];
                right_row := b.packed_inner_rows[row_index];
                if left_row.source != right_row.source
                    || left_row.name != right_row.name
                    || left_row.output_name != right_row.output_name
                    || left_row.offset != right_row.offset
                    || left_row.size != right_row.size
                    || left_row.alignment != right_row.alignment
                    || left_row.role != right_row.role
                    || left_row.is_private != right_row.is_private
                {
                    return false;
                }
                array_add(*pending_types, .{left_row.type, right_row.type});
            }
            for index: 0..a.bitfields.count - 1 {
                left_field := a.bitfields[index];
                right_field := b.bitfields[index];
                if left_field.source != right_field.source
                    || left_field.name != right_field.name
                    || left_field.output_name != right_field.output_name
                    || left_field.is_private != right_field.is_private
                    || left_field.width != right_field.width
                    || left_field.is_signed != right_field.is_signed
                    || left_field.span_start != right_field.span_start
                    || left_field.span_count != right_field.span_count
                {
                    return false;
                }
                array_add(*pending_types, .{left_field.type, right_field.type});
            }
            for index: 0..a.bitfield_spans.count - 1 {
                left_span := a.bitfield_spans[index];
                right_span := b.bitfield_spans[index];
                if left_span.row_index != right_span.row_index
                    || left_span.byte_index != right_span.byte_index
                    || left_span.field_bit_start != right_span.field_bit_start
                    || left_span.byte_bit_start != right_span.byte_bit_start
                    || left_span.bit_count != right_span.bit_count
                {
                    return false;
                }
            }
        }
    }
    return true;
}

emitted_c_type_product_mentions_enum :: (
    generation: *Generator_State,
    root: *Emitted_C_Type,
    enum_type: *Enum,
) -> bool {
    if !generation.success return false;
    pending: [..] *Emitted_C_Type;
    pending.allocator = generation.allocator;
    defer array_free(pending);
    seen: Address_Map;
    seen.allocator = generation.allocator;
    defer dispose_address_map(*seen);
    array_add(*pending, root);
    while pending.count {
        type := pending[pending.count - 1];
        pending.count -= 1;
        if !type || map_contains(*seen, type) continue;
        if !map_set(*seen, type, type) {
            report_error(generation, "Bindings_Generator: could not track emitted type references.");
            return false;
        }
        if type.kind == {
            case .POINTER;
                array_add(*pending, type.data.pointer_to);
            case .ARRAY;
                array_add(*pending, type.data.array.element);
            case .NOMINAL;
                nominal := type.data.nominal;
                if nominal.kind == .ENUM
                    && nominal.declaration == cast(*Declaration) enum_type
                {
                    return true;
                }
                if nominal.underlying array_add(*pending, nominal.underlying);
                if nominal.record {
                    for nominal.record.rows array_add(*pending, it.type);
                    for nominal.record.packed_inner_rows array_add(*pending, it.type);
                    for nominal.record.bitfields array_add(*pending, it.type);
                }
            case .FUNCTION;
                function := type.data.function;
                array_add(*pending, function.return_type);
                for function.arguments array_add(*pending, it.type);
            case .VOID; #through;
            case .JAI_STRING; #through;
            case .BOOLEAN; #through;
            case .NUMBER; #through;
            case .UNSUPPORTED;
        }
    }
    return false;
}

emitted_c_unsupported_callable_shape :: (
    builder: *Emitted_C_Type_Builder,
    source: *CType,
) -> bool, bool {
    generation := builder.generation;
    seen: [..] *CType;
    seen.allocator = generation.allocator;
    defer array_free(seen);
    current := source;
    while current {
        for seen {
            if it == current {
                report_error(generation, "Bindings_Generator: an unsupported CType graph contains a cycle.");
                return false, false;
            }
        }
        array_add(*seen, current);
        if current.type_of_function return true, false;
        if current.type_of_typedef {
            current = current.type_of_typedef.type;
            continue;
        }
        if current.pointer_to {
            current = current.pointer_to;
            while current {
                for seen {
                    if it == current {
                        report_error(generation, "Bindings_Generator: an unsupported pointer CType graph contains a cycle.");
                        return false, false;
                    }
                }
                array_add(*seen, current);
                if current.type_of_function return false, true;
                if current.type_of_typedef {
                    current = current.type_of_typedef.type;
                    continue;
                }
                break;
            }
        }
        break;
    }
    return false, false;
}

// For shape queries only. Keep the alias chain for layout and owner checks.
emitted_c_unalias :: (type: *Emitted_C_Type) -> *Emitted_C_Type {
    current := type;
    while current && current.kind == .NOMINAL
        && current.data.nominal.kind == .TYPEDEF
    {
        current = current.data.nominal.underlying;
    }
    return current;
}

emitted_c_type_is_callable :: (type: *Emitted_C_Type) -> bool {
    // Object pointers to callback storage are not callable declarations.
    current := emitted_c_unalias(type);
    if !current return false;
    if current.kind == .FUNCTION return true;
    if current.kind == .UNSUPPORTED
        return current.data.unsupported.is_function;
    return false;
}

emitted_c_flexible_array_element :: (type: *Emitted_C_Type) -> *Emitted_C_Type {
    current := emitted_c_unalias(type);
    if current && current.kind == .ARRAY return current.data.array.element;
    return null;
}

C_Physical_Row_Role :: enum u8 {
    VALUE;
    OPAQUE_STORAGE;
    PADDING_BYTES;
    BITFIELD_BYTE;
    ALIGNMENT_ONLY;
    FLEXIBLE_TAIL;
}

C_Physical_Row :: struct {
    source: *Declaration;
    name: string;
    output_name: string;
    type: *Emitted_C_Type;
    offset: s64;
    size: s64;
    alignment: s64;
    role: C_Physical_Row_Role;
    is_private: bool;
}

C_Bitfield_Span :: struct {
    row_index: s64;
    byte_index: s64;
    field_bit_start: s32;
    byte_bit_start: s32;
    bit_count: s32;
}

C_Bitfield_Access :: struct {
    source: *Declaration;
    name: string;
    output_name: string;
    is_private: bool;
    type: *Emitted_C_Type;
    width: s32;
    is_signed: bool;
    span_start: s64;
    span_count: s64;
}

C_Type_Representation :: enum u8 {
    VALUE_ABI;
    TYPED_STORAGE;  // Named fields are exact, but not the by-value calling convention.
    LAYOUT_STORAGE; // Preserve geometry as opaque storage.
    OPAQUE_POINTEE;
    UNSUPPORTED_REQUIRED;
}

c_type_has_typed_storage :: (representation: C_Type_Representation) -> bool {
    return representation == .VALUE_ABI || representation == .TYPED_STORAGE;
}

Prepared_C_Record :: struct {
    // Identity only; the output name and physical layout are copied below.
    record: *Struct;
    output_name: string;
    body_owner: *Declaration;
    body_owner_name: string;
    source_backed: bool;
    requires_body_owner: bool;
    uses_packed_inner: bool;
    packed_inner_name: string;
    packed_data_name: string;
    packed_view_name: string;
    size: s64;
    alignment: s64;
    is_union: bool;
    is_packed: bool;
    has_flexible_tail: bool;
    preparing: bool;
    layout_valid := true;
    failure_member: *Declaration;
    representation: C_Type_Representation;
    rows: [..] C_Physical_Row;
    packed_inner_rows: [..] C_Physical_Row;
    bitfields: [..] C_Bitfield_Access;
    bitfield_spans: [..] C_Bitfield_Span;
}

release_emitted_c_type :: (type: *Emitted_C_Type, allocator: Allocator) {
    if !type return;
    if type.kind == .FUNCTION array_free(type.data.function.arguments);
    free(type, allocator);
}

release_prepared_c_record :: (record: *Prepared_C_Record, allocator: Allocator) {
    if !record return;
    // Emitted type nodes have a separate operation owner in emitted_types.
    array_free(record.rows);
    array_free(record.packed_inner_rows);
    array_free(record.bitfields);
    array_free(record.bitfield_spans);
    free(record, allocator);
}

release_record_layout_state :: (operation: *Generator_State) {
    if !operation return;
    for operation.prepared_records
        release_prepared_c_record(it, operation.allocator);
    array_free(operation.prepared_records);
    for operation.emitted_types
        release_emitted_c_type(it, operation.allocator);
    array_free(operation.emitted_types);
}

capture_source_type_identity :: (
    generation: *Generator_State,
    info: *Declaration_Info,
    source: CXType,
) {
    if !generation.success || !info return;
    info.source_type = source;
    info.has_source_type = source.kind != .Invalid;
}

capture_source_type_facts :: (
    generation: *Generator_State,
    info: *Declaration_Info,
    source: CXType,
    source_graph: *CType,
) {
    if !generation.success || !info return;
    capture_source_type_identity(generation, info, source);
    info.source_type_graph = source_graph;
    if !info.has_source_type return;
    info.source_size = clang_Type_getSizeOf(source);
    info.source_alignment = clang_Type_getAlignOf(source);
    info.has_source_layout = info.source_size >= 0 && info.source_alignment > 0;
    canonical := clang_getCanonicalType(source);
    if canonical.kind == .Enum
        canonical = clang_getEnumDeclIntegerType(clang_getTypeDeclaration(canonical));
    integer, valid := c_integer_type_from_cx(generation, canonical);
    if !generation.success return;
    if valid info.source_is_signed = integer.is_signed;
}

first_nested_field_name :: (generation: *Generator_State, record_cursor: CXCursor) -> string {
    for children_of(generation, record_cursor) {
        kind := clang_getCursorKind(it);
        if kind == .FieldDecl {
            name := cursor_spelling(generation, it);
            if !generation.success return "";
            if name return name;
        } else if (kind == .StructDecl || kind == .UnionDecl || kind == .ClassDecl)
            && clang_Cursor_isAnonymousRecordDecl(it)
        {
            name := first_nested_field_name(generation, it);
            if !generation.success || name return name;
        }
    }
    return "";
}

anonymous_record_offset :: (
    generation: *Generator_State,
    parent_cursor: CXCursor,
    nested_cursor: CXCursor,
) -> s64 {
    name := first_nested_field_name(generation, nested_cursor);
    if !generation.success || !name return -1;
    parent_type := clang_getCursorType(parent_cursor);
    nested_type := clang_getCursorType(nested_cursor);
    c_name := operation_c_string(generation, name);
    parent_offset := clang_Type_getOffsetOf(parent_type, c_name);
    nested_offset := clang_Type_getOffsetOf(nested_type, c_name);
    if !generation.success || parent_offset < 0 || nested_offset < 0
        || parent_offset < nested_offset
    {
        return -1;
    }
    return parent_offset - nested_offset;
}

emitted_layout_has_valid_extents :: (size: s64, alignment: s64, require_size := false) -> bool {
    if size < 0 || (require_size && size == 0) || alignment <= 0 return false;
    return (alignment & (alignment - 1)) == 0;
}

emitted_number_width :: (flags: Number_Flags) -> s64 {
    width_flags := flags & (Number_Flags._8BIT | ._16BIT | ._32BIT | ._64BIT);
    width: s64;
    if width_flags == ._8BIT width = 1;
    else if width_flags == ._16BIT width = 2;
    else if width_flags == ._32BIT width = 4;
    else if width_flags == ._64BIT width = 8;
    else return 0;

    if flags != width_flags
        && flags != (width_flags | .SIGNED)
        && flags != (width_flags | .FLOAT)
        && flags != (width_flags | .SIGNED | .FLOAT)
    {
        return 0;
    }
    if flags & .FLOAT && width != 4 && width != 8 return 0;
    return width;
}

emitted_type_geometry :: (type: *Emitted_C_Type) -> s64, s64, bool {
    if !type || !emitted_layout_has_valid_extents(type.size, type.alignment) return 0, 0, false;
    if type.kind == {
        case .BOOLEAN;
            if type.size != 1 return 0, 0, false;
            return type.size, type.alignment, true;

        case .NUMBER;
            if emitted_number_width(type.data.number_flags) != type.size return 0, 0, false;
            return type.size, type.alignment, true;

        case .POINTER;
            if !type.data.pointer_to return 0, 0, false;
            return type.size, type.alignment, true;

        case .ARRAY;
            array := type.data.array;
            if !array.element || array.count < 0 return 0, 0, false;
            element_size, element_alignment, valid := emitted_type_geometry(array.element);
            if !valid || type.alignment != element_alignment return 0, 0, false;
            if element_size > 0 && array.count > S64_MAX / element_size return 0, 0, false;
            expected_size := element_size * array.count;
            if type.size != expected_size return 0, 0, false;
            return expected_size, element_alignment, true;

        case .NOMINAL;
            nominal := type.data.nominal;
            if !nominal.declaration return 0, 0, false;
            if nominal.kind == {
                case .TYPEDEF;
                    if nominal.declaration.kind != .TYPEDEF || !nominal.underlying
                        return 0, 0, false;
                    size, alignment, valid := emitted_type_geometry(nominal.underlying);
                    if !valid || type.size != size || type.alignment != alignment
                        return 0, 0, false;
                    return size, alignment, true;

                case .ENUM;
                    if nominal.declaration.kind != .ENUM || !nominal.underlying
                        return 0, 0, false;
                    size, alignment, valid := emitted_type_geometry(nominal.underlying);
                    backing := emitted_c_unalias(nominal.underlying);
                    if !valid || !backing || backing.kind != .NUMBER
                        || backing.data.number_flags & .FLOAT
                        || type.size != size || type.alignment != alignment
                    {
                        return 0, 0, false;
                    }
                    return size, alignment, true;

                case .STRUCT;
                    if nominal.declaration.kind != .STRUCT || !nominal.record
                        || nominal.record.record != cast(*Struct) nominal.declaration
                        || nominal.record.preparing || !nominal.record.layout_valid
                        || !emitted_layout_has_valid_extents(
                            nominal.record.size, nominal.record.alignment, true,
                        )
                        || type.size != nominal.record.size
                        || type.alignment != nominal.record.alignment
                    {
                        return 0, 0, false;
                    }
                    return nominal.record.size, nominal.record.alignment, true;
            }
            return 0, 0, false;

        case .VOID; #through;
        case .FUNCTION; #through;
        case .JAI_STRING; #through;
        case .UNSUPPORTED; return 0, 0, false;
    }
    return 0, 0, false;
}

cx_type_is_reference :: (source: CXType) -> bool {
    if source.kind == .LValueReference || source.kind == .RValueReference return true;
    if source.kind != .Typedef && source.kind != .Elaborated
        && source.kind != .Attributed && source.kind != .BTFTagAttributed
        && source.kind != .Unexposed
    {
        return false;
    }
    canonical := clang_getCanonicalType(source);
    return canonical.kind == .LValueReference || canonical.kind == .RValueReference;
}

target_pointer_storage_geometry :: (
    generation: *Generator_State,
) -> s64, s64, bool {
    if !generation.success return 0, 0, false;
    profile := generation.c_integer_profile;
    if profile.char_bits == 0 || profile.pointer_width == 0
        || profile.pointer_width % profile.char_bits != 0
        || profile.pointer_alignment == 0
    {
        return 0, 0, false;
    }
    size := cast(s64) (profile.pointer_width / profile.char_bits);
    alignment := cast(s64) profile.pointer_alignment;
    if !emitted_layout_has_valid_extents(size, alignment, true)
        return 0, 0, false;
    return size, alignment, true;
}

cx_type_reference_layout_matches_emitted :: (
    generation: *Generator_State,
    emitted: *Emitted_C_Type,
) -> bool {
    if !generation.success || !emitted return false;
    size, alignment, valid := emitted_type_geometry(emitted);
    if !valid || !c_target_pointer_geometry_matches(generation, size, alignment)
        return false;
    if emitted.kind == .POINTER return true;
    if emitted.kind != .NOMINAL
        || emitted.data.nominal.kind != .TYPEDEF
        || !emitted.data.nominal.declaration
        || emitted.data.nominal.declaration.kind != .TYPEDEF
        || !emitted.data.nominal.underlying
    {
        return false;
    }
    return cx_type_reference_layout_matches_emitted(
        generation, emitted.data.nominal.underlying,
    );
}

c_target_pointer_geometry_matches :: (
    generation: *Generator_State,
    size: s64,
    alignment: s64,
) -> bool {
    expected_size, expected_alignment, valid :=
        target_pointer_storage_geometry(generation);
    return valid && size == expected_size && alignment == expected_alignment;
}

emitted_c_type_is_target_pointer_storage :: (
    generation: *Generator_State,
    type: *Emitted_C_Type,
) -> bool {
    if !type return false;
    if type.kind == .NOMINAL && type.data.nominal.kind == .TYPEDEF
        return emitted_c_type_is_target_pointer_storage(
            generation, type.data.nominal.underlying,
        );
    if type.kind == .POINTER {
        _, _, geometry_valid := emitted_type_geometry(type);
        return geometry_valid
            && c_target_pointer_geometry_matches(
                generation, type.size, type.alignment,
            );
    }
    return type.kind == .UNSUPPORTED
        && type.data.unsupported.is_function_pointer
        && c_target_pointer_geometry_matches(
            generation, type.size, type.alignment,
        );
}
cx_type_layout_matches_emitted_if_known :: (
    generation: *Generator_State,
    source: CXType,
    emitted: *Emitted_C_Type,
) -> bool {
    if !emitted return false;
    if cx_type_is_reference(source)
        return cx_type_reference_layout_matches_emitted(generation, emitted);
    source_size := clang_Type_getSizeOf(source);
    source_alignment := clang_Type_getAlignOf(source);
    if source_alignment > 0 && emitted.alignment != source_alignment return false;
    if source_size < 0 return true;
    if source_alignment <= 0 return false;
    // Physical products validate component geometry separately; this compares
    // only the layout facts captured from this selected source type.
    return emitted.size == source_size && emitted.alignment == source_alignment;
}

cx_type_opaque_pointer_storage_matches :: (
    generation: *Generator_State,
    source: CXType,
    emitted: *Emitted_C_Type,
) -> bool {
    if !generation.success || !emitted return false;
    current_source := clang_getCanonicalType(source);
    while current_source.kind == .Elaborated
        || current_source.kind == .Attributed
        || current_source.kind == .BTFTagAttributed
        || current_source.kind == .Unexposed
    {
        previous := current_source;
        if current_source.kind == .Elaborated
            current_source = clang_Type_getNamedType(current_source);
        else if current_source.kind == .Attributed
            || current_source.kind == .BTFTagAttributed
        {
            current_source = clang_Type_getModifiedType(current_source);
        } else current_source = clang_getCanonicalType(current_source);
        if current_source.kind == .Invalid
            || current_source.kind == previous.kind
        {
            return false;
        }
    }
    if current_source.kind != .Pointer
        && current_source.kind != .LValueReference
        && current_source.kind != .RValueReference
        && current_source.kind != .BlockPointer
    {
        return false;
    }
    size := clang_Type_getSizeOf(current_source);
    alignment := clang_Type_getAlignOf(current_source);
    return emitted_c_type_is_target_pointer_storage(generation, emitted)
        && c_target_pointer_geometry_matches(generation, size, alignment)
        && emitted.size == size && emitted.alignment == alignment;
}

cx_type_declaration_owner :: (
    generation: *Generator_State,
    cursor: CXCursor,
    is_record: bool,
) -> *Declaration {
    if !generation.success || is_null_cursor(cursor) return null;
    key := ifx is_record then record_key(generation, cursor) else cursor_usr(generation, cursor);
    if !generation.success || !key return null;
    return find_by_usr(generation, key);
}

cx_integer_emitted_flags :: (integer: C_Integer_Type) -> Number_Flags, bool {
    if !integer.rank_known return 0, false;
    flags: Number_Flags;
    if integer.width == 8 flags |= ._8BIT;
    else if integer.width == 16 flags |= ._16BIT;
    else if integer.width == 32 flags |= ._32BIT;
    else if integer.width == 64 flags |= ._64BIT;
    else return 0, false;
    if integer.is_signed flags |= .SIGNED;
    return flags, true;
}

// An explicit change_type_to_enum on a direct C use can connect an omitted
// integer typedef to the generated enum supplying its Jai name. The source
// typedef identity and the selected enum matter, not their spelling pattern.
integer_enum_substitution :: (
    generation: *Generator_State, declaration: *Declaration, emitted: *Emitted_C_Type,
) -> *Declaration_Info {
    if !declaration || !(declaration.decl_flags & .NEEDS_DEFAULT_ARGUMENT_CAST)
        || emitted.kind != .NOMINAL || emitted.data.nominal.kind != .ENUM return null;
    use := info_of(generation, declaration);
    if !use || !use.has_source_layout || use.source_type_graph == emitted.source_identity return null;
    original := strip_elaboration(use.source_type);
    if original.kind != .Typedef return null;
    alias := cx_type_declaration_owner(generation, clang_getTypeDeclaration(original), false);
    nominal := emitted.data.nominal;
    if !alias || alias.kind != .TYPEDEF || (cast(*Typedef) alias).flags
        || alias.output_name != nominal.output_name return null;
    info := external_type_owner(generation, alias);
    if !info || !info.external_integer return null;

    size, alignment, valid := emitted_type_geometry(emitted);
    if !valid || size != use.source_size || alignment != use.source_alignment return null;
    source := source_type_witness_for_declaration(generation, nominal.declaration);
    if source.kind != .Enum || !cx_type_form_matches_emitted(generation, source, emitted) return null;
    // Linux x64 and AArch64 pass a full 32-bit int unchanged in either
    // direction. Do not extend that equivalence to promoted narrow values.
    backing := emitted_c_unalias(nominal.underlying);
    if ((backing.data.number_flags & .SIGNED) != 0) != use.source_is_signed
        && !(generation.parse.linux_cpp_value_abi && size == 4) return null;
    return info;
}

cx_type_can_be_opaque_pointee :: (
    generation: *Generator_State,
    source: CXType,
) -> bool {
    if !generation.success || source.kind == .Invalid return false;
    if source.kind == .Typedef {
        cursor := clang_getTypeDeclaration(source);
        if is_null_cursor(cursor) return false;
        return cx_type_can_be_opaque_pointee(
            generation, clang_getTypedefDeclUnderlyingType(cursor),
        );
    }
    if source.kind == .Elaborated {
        named := clang_Type_getNamedType(source);
        if named.kind == .Elaborated return false;
        return cx_type_can_be_opaque_pointee(generation, named);
    }
    if source.kind == .Attributed || source.kind == .BTFTagAttributed {
        modified := clang_Type_getModifiedType(source);
        if modified.kind == source.kind || modified.kind == .Invalid return false;
        return cx_type_can_be_opaque_pointee(generation, modified);
    }
    if source.kind == .Unexposed {
        canonical := clang_getCanonicalType(source);
        if canonical.kind == .Unexposed return false;
        return cx_type_can_be_opaque_pointee(generation, canonical);
    }

    if source.kind == .Record || source.kind == .Atomic || source.kind == .Float
        || source.kind == .Double || source.kind == .LongDouble || source.kind == .Float128
        || source.kind == .Half || source.kind == .Float16 || source.kind == .ShortAccum
        || source.kind == .Accum || source.kind == .LongAccum || source.kind == .UShortAccum
        || source.kind == .UAccum || source.kind == .ULongAccum || source.kind == .BFloat16
        || source.kind == .Ibm128 || source.kind == .Complex || source.kind == .Vector
        || source.kind == .ExtVector || source.kind == .Int128 || source.kind == .UInt128
    {
        return true;
    }
    return false;
}

cx_type_form_matches_emitted :: (
    generation: *Generator_State,
    source: CXType,
    emitted: *Emitted_C_Type,
    opaque_pointee := false,
) -> bool {
    if !generation.success || source.kind == .Invalid || !emitted
        || emitted.is_const != (clang_isConstQualifiedType(source) != 0)
    {
        return false;
    }

    if source.kind == .Elaborated
    {
        named := clang_Type_getNamedType(source);
        if named.kind == .Elaborated return false;
        inner := emitted.*;
        inner.is_const = clang_isConstQualifiedType(named) != 0;
        return cx_type_form_matches_emitted(generation, named, *inner, opaque_pointee);
    }
    if source.kind == .Attributed || source.kind == .BTFTagAttributed {
        modified := clang_Type_getModifiedType(source);
        if modified.kind == .Invalid || modified.kind == source.kind return false;
        return cx_type_form_matches_emitted(generation, modified, emitted, opaque_pointee);
    }
    if source.kind == .Unexposed {
        canonical := clang_getCanonicalType(source);
        if canonical.kind == .Unexposed return false;
        return cx_type_form_matches_emitted(generation, canonical, emitted, opaque_pointee);
    }

    if source.kind == .Typedef {
        cursor := clang_getTypeDeclaration(source);
        if is_null_cursor(cursor) return false;
        owner := cx_type_declaration_owner(generation, cursor, false);
        if !generation.success return false;
        if typedef_use(generation, cursor) == .CANONICAL {
            return cx_type_form_matches_emitted(
                generation, clang_getCanonicalType(source), emitted, opaque_pointee,
            );
        }
        if owner && (owner.kind == .STRUCT || owner.kind == .ENUM) {
            underlying := clang_getTypedefDeclUnderlyingType(cursor);
            inner := emitted.*;
            inner.is_const = clang_isConstQualifiedType(underlying) != 0;
            return cx_type_form_matches_emitted(
                generation, underlying, *inner, opaque_pointee,
            );
        }
        if opaque_pointee && emitted.kind == .UNSUPPORTED
            return cx_type_can_be_opaque_pointee(generation, source);
        if !generation.success || !owner || owner.kind != .TYPEDEF
            || emitted.kind != .NOMINAL
        {
            return false;
        }
        nominal := emitted.data.nominal;
        if nominal.kind != .TYPEDEF || nominal.declaration != owner || !nominal.underlying
            || !cx_type_layout_matches_emitted_if_known(generation, source, emitted)
        {
            return false;
        }
        if owner.type && owner.type.type_of_enum {
            canonical := clang_getCanonicalType(source);
            if canonical.kind != .Enum {
                _, is_integer_source := c_integer_type_from_cx(generation, canonical);
                if !generation.success || !is_integer_source return false;
                replacement := nominal.underlying;
                if replacement.kind != .NOMINAL
                    || replacement.data.nominal.kind != .ENUM
                    || replacement.data.nominal.declaration
                        != cast(*Declaration) owner.type.type_of_enum
                {
                    return false;
                }
                backing := replacement.data.nominal.underlying.*;
                backing.is_const = clang_isConstQualifiedType(canonical) != 0;
                return cx_type_form_matches_emitted(
                    generation, canonical, *backing, opaque_pointee,
                );
            }
        }
        return cx_type_form_matches_emitted(
            generation,
            clang_getTypedefDeclUnderlyingType(cursor),
            nominal.underlying,
            opaque_pointee,
        );
    }
    if source.kind == .Record {
        if opaque_pointee && emitted.kind == .UNSUPPORTED return true;
        cursor := clang_getTypeDeclaration(source);
        owner := cx_type_declaration_owner(generation, cursor, true);
        if !generation.success || !owner || owner.kind != .STRUCT
            || emitted.kind != .NOMINAL
        {
            return false;
        }
        nominal := emitted.data.nominal;
        return nominal.kind == .STRUCT && nominal.declaration == owner
            && (!nominal.record || nominal.record.record == cast(*Struct) owner)
            && cx_type_layout_matches_emitted_if_known(generation, source, emitted);
    }
    if source.kind == .Enum {
        cursor := clang_getTypeDeclaration(source);
        owner := cx_type_declaration_owner(generation, cursor, false);
        if !generation.success || !owner || owner.kind != .ENUM
            || emitted.kind != .NOMINAL
        {
            return false;
        }
        nominal := emitted.data.nominal;
        if nominal.kind != .ENUM || nominal.declaration != owner || !nominal.underlying
            || !cx_type_layout_matches_emitted_if_known(generation, source, emitted)
        {
            return false;
        }
        return cx_type_form_matches_emitted(
            generation,
            clang_getEnumDeclIntegerType(cursor),
            nominal.underlying,
        );
    }
    if source.kind == .Void return emitted.kind == .VOID && emitted.size == 0;
    if source.kind == .Bool {
        return emitted.kind == .BOOLEAN
            && cx_type_layout_matches_emitted_if_known(generation, source, emitted);
    }
    if source.kind == .Float || source.kind == .Double {
        is_float := source.kind == .Float;
        profile := generation.c_float_profile;
        exact_format := ifx is_float then profile.binary32 else profile.binary64;
        width := ifx is_float then profile.float_size else profile.double_size;
        flags := ifx is_float
            then Number_Flags._32BIT | .SIGNED | .FLOAT
            else Number_Flags._64BIT | .SIGNED | .FLOAT;
        if exact_format && clang_Type_getSizeOf(source) == width
            && emitted.kind == .NUMBER && emitted.data.number_flags == flags
        {
            return cx_type_layout_matches_emitted_if_known(generation, source, emitted);
        }
        return opaque_pointee && emitted.kind == .UNSUPPORTED
            && cx_type_can_be_opaque_pointee(generation, source);
    }
    if source.kind == .NullPtr {
        return clang_Type_getSizeOf(source) > 0 && clang_Type_getAlignOf(source) > 0
            && emitted.kind == .POINTER && emitted.data.pointer_to
            && cx_type_layout_matches_emitted_if_known(generation, source, emitted);
    }
    if source.kind == .Pointer || source.kind == .LValueReference
        || source.kind == .RValueReference
    {
        if (source.kind == .Pointer
            && (clang_Type_getSizeOf(source) <= 0
                || clang_Type_getAlignOf(source) <= 0))
            || emitted.kind != .POINTER || !emitted.data.pointer_to
            || !cx_type_layout_matches_emitted_if_known(generation, source, emitted)
        {
            return false;
        }
        pointee := clang_getPointeeType(source);
        if emitted.data.pointer_to.kind == .UNSUPPORTED {
            return cx_type_can_be_opaque_pointee(generation, pointee);
        }
        return cx_type_form_matches_emitted(
            generation, pointee, emitted.data.pointer_to, true,
        );
    }
    if source.kind == .ConstantArray || source.kind == .IncompleteArray
        || source.kind == .VariableArray || source.kind == .DependentSizedArray
    {
        if emitted.kind != .ARRAY || !emitted.data.array.element return false;
        count := ifx source.kind == .ConstantArray then clang_getArraySize(source) else 0;
        return count >= 0 && emitted.data.array.count == count
            && cx_type_form_matches_emitted(
                generation,
                clang_getArrayElementType(source),
                emitted.data.array.element,
            )
            && cx_type_layout_matches_emitted_if_known(generation, source, emitted);
    }
    if source.kind == .FunctionProto {
        if emitted.kind != .FUNCTION return false;
        function := emitted.data.function;
        if (clang_isFunctionTypeVariadic(source) != 0) != ((function.flags & .VARIADIC) != 0)
            return false;
        count := clang_getNumArgTypes(source);
        if count < 0 return false;
        if function.arguments.count != count
            || !cx_type_form_matches_emitted(
                generation, clang_getResultType(source), function.return_type,
            )
        {
            return false;
        }
        // Callable ingress admits only the target-equivalent C conventions;
        // a FUNCTION form is created only after that check succeeds.
        for index: 0..cast(s64) count - 1 {
            if !cx_type_form_matches_emitted(
                generation,
                clang_getArgType(source, cast(u32) index),
                function.arguments[index].type,
            )
            {
                return false;
            }
        }
        return true;
    }
    if source.kind == .FunctionNoProto || source.kind == .BlockPointer
    {
        return false;
    }
    if source.kind == .Atomic
        return opaque_pointee && emitted.kind == .UNSUPPORTED
            && cx_type_can_be_opaque_pointee(generation, source);

    integer, valid := c_integer_type_from_cx(generation, source);
    if !generation.success || !valid {
        return opaque_pointee && emitted.kind == .UNSUPPORTED
            && cx_type_can_be_opaque_pointee(generation, source);
    }
    expected_flags, flags_valid := cx_integer_emitted_flags(integer);
    return flags_valid && emitted.kind == .NUMBER
        && emitted.data.number_flags == expected_flags
        && cx_type_layout_matches_emitted_if_known(generation, source, emitted);
}

initialize_emitted_c_type_builder :: (
    builder: *Emitted_C_Type_Builder,
    generation: *Generator_State,
    record_plans: *Address_Map = null,
) -> bool {
    if !builder || !generation.success return false;
    builder.* = .{generation = generation, record_plans = record_plans};
    builder.by_source.allocator = generation.allocator;
    builder.active.allocator = generation.allocator;
    return true;
}

dispose_emitted_c_type_builder :: (builder: *Emitted_C_Type_Builder) {
    if !builder return;
    dispose_address_map(*builder.by_source);
    array_free(builder.active);
    builder.* = .{};
}

emitted_c_type_from_graph :: (
    builder: *Emitted_C_Type_Builder,
    source: *CType,
) -> *Emitted_C_Type {
    if !builder || !builder.generation.success return null;
    generation := builder.generation;
    if !source {
        report_error(generation, "Bindings_Generator: a physical type has no source CType.");
        return null;
    }
    for builder.active {
        if it == source {
            report_error(generation, "Bindings_Generator: the source CType graph contains a cycle.");
            return null;
        }
    }
    existing := map_find(*builder.by_source, cast(*void) source);
    if existing return cast(*Emitted_C_Type) existing;

    result := New(Emitted_C_Type, allocator = generation.allocator);
    if !result {
        report_error(generation, "Bindings_Generator: could not allocate an emitted C type.");
        return null;
    }
    result.source_identity = source;
    result.size = source.size;
    result.alignment = source.alignment;
    result.is_const = source.is_const;
    array_add(*generation.emitted_types, result);
    if !map_set(*builder.by_source, cast(*void) source, result) {
        report_error(generation, "Bindings_Generator: could not track emitted C type construction.");
        return null;
    }

    array_add(*builder.active, source);
    defer builder.active.count -= 1;

    if generation.generator && source == generation.generator.type_def_jai_string {
        result.kind = .JAI_STRING;
        return result;
    }
    if source.unsupported_spelling {
        is_function, is_function_pointer := emitted_c_unsupported_callable_shape(builder, source);
        if !generation.success return null;
        nominal_owner: *Declaration;
        if source.type_of_typedef
            nominal_owner = cast(*Declaration) source.type_of_typedef;
        else if source.type_of_struct
            nominal_owner = cast(*Declaration) source.type_of_struct;
        else if source.type_of_enum
            nominal_owner = cast(*Declaration) source.type_of_enum;
        result.kind = .UNSUPPORTED;
        result.data.unsupported = .{
            spelling = copy_operation_string(generation, source.unsupported_spelling),
            nominal_owner = nominal_owner,
            is_function = is_function,
            is_function_pointer = is_function_pointer,
        };
        return ifx generation.success then result else null;
    }
    if source.type_of_typedef {
        declaration := cast(*Declaration) source.type_of_typedef;
        if !declaration.type {
            report_error(generation, "Bindings_Generator: a typedef type has no underlying CType.");
            return null;
        }
        nominal: Emitted_C_Nominal_Type;
        nominal.kind = .TYPEDEF;
        nominal.declaration = declaration;
        nominal.output_name = copy_operation_string(generation, declaration.output_name);
        nominal.underlying = emitted_c_type_from_graph(builder, declaration.type);
        if !generation.success || !nominal.underlying return null;
        result.kind = .NOMINAL;
        result.data.nominal = nominal;
        return result;
    }
    if source.type_of_struct {
        declaration := cast(*Declaration) source.type_of_struct;
        nominal: Emitted_C_Nominal_Type;
        nominal.kind = .STRUCT;
        nominal.declaration = declaration;
        nominal.output_name = copy_operation_string(generation, declaration.output_name);
        if builder.record_plans {
            prepared := map_find(builder.record_plans, cast(*void) declaration);
            nominal.record = cast(*Prepared_C_Record) prepared;
        }
        if !generation.success return null;
        result.kind = .NOMINAL;
        result.data.nominal = nominal;
        return result;
    }
    if source.type_of_enum {
        declaration := cast(*Declaration) source.type_of_enum;
        if !source.type_of_enum.type {
            report_error(generation, "Bindings_Generator: an enum type has no backing CType.");
            return null;
        }
        nominal: Emitted_C_Nominal_Type;
        nominal.kind = .ENUM;
        nominal.declaration = declaration;
        nominal.output_name = copy_operation_string(generation, declaration.output_name);
        nominal.underlying = emitted_c_type_from_graph(builder, source.type_of_enum.type);
        if !generation.success || !nominal.underlying return null;
        // A visitor can construct an enum reference with only its size. Infer
        // unset alignment from its backing type; still check explicit geometry.
        if result.alignment == -1 result.alignment = nominal.underlying.alignment;
        result.kind = .NOMINAL;
        result.data.nominal = nominal;
        return result;
    }
    if source.pointer_to {
        result.kind = .POINTER;
        result.data.pointer_to = emitted_c_type_from_graph(builder, source.pointer_to);
        if !generation.success || !result.data.pointer_to return null;
        return result;
    }
    if source.array_element_type {
        if source.array_num_elements < 0 {
            result.kind = .UNSUPPORTED;
            return result;
        }
        array: Emitted_C_Array_Type;
        array.element = emitted_c_type_from_graph(builder, source.array_element_type);
        array.count = source.array_num_elements;
        if !generation.success || !array.element return null;
        result.kind = .ARRAY;
        result.data.array = array;
        return result;
    }
    if source.type_of_function {
        function_type := source.type_of_function;
        function: Emitted_C_Function_Type;
        function.flags = function_type.flags;
        function.return_type = emitted_c_type_from_graph(builder, function_type.return_type);
        function.arguments.allocator = generation.allocator;
        if !generation.success || !function.return_type return null;
        for function_type.arguments {
            if !it || !it.type {
                report_error(generation, "Bindings_Generator: a function argument has no source CType.");
                return null;
            }
            argument: Emitted_C_Function_Argument;
            argument.source = it;
            argument.name = copy_operation_string(generation, it.name);
            argument.output_name = copy_operation_string(generation, it.output_name);
            argument.type = emitted_c_type_from_graph(builder, it.type);
            if !generation.success || !argument.type return null;
            array_add(*function.arguments, argument);
        }
        result.kind = .FUNCTION;
        result.data.function = function;
        return result;
    }
    if source.number_flags {
        result.kind = .NUMBER;
        result.data.number_flags = source.number_flags;
        return result;
    }
    if source.size == 1 && source.alignment == 1 {
        result.kind = .BOOLEAN;
        return result;
    }
    if source.size == 0 {
        result.kind = .VOID;
        return result;
    }
    result.kind = .UNSUPPORTED;
    return result;
}

initialize_prepared_c_record :: (
    generation: *Generator_State,
    record: *Prepared_C_Record,
) -> bool {
    if !generation.success || !record return false;
    record.rows.allocator = generation.allocator;
    record.packed_inner_rows.allocator = generation.allocator;
    record.bitfields.allocator = generation.allocator;
    record.bitfield_spans.allocator = generation.allocator;
    return true;
}

c_align_up :: (value: s64, alignment: s64) -> s64, bool {
    if value < 0 || alignment <= 0 return 0, false;
    remainder := value % alignment;
    if !remainder return value, true;
    padding := alignment - remainder;
    if value > S64_MAX - padding return 0, false;
    return value + padding, true;
}

c_record_field_alignment :: (
    plan: *Prepared_C_Record,
    offset: s64,
    intrinsic: s64,
) -> s64, bool {
    if !plan || offset < 0 || intrinsic <= 0
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
        || offset > plan.size
        || (intrinsic & (intrinsic - 1)) != 0
    {
        return 0, false;
    }
    address_alignment := plan.alignment;
    while address_alignment > 1 && offset % address_alignment != 0
        address_alignment /= 2;
    return min(intrinsic, address_alignment), true;
}

c_record_private_name :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    stem: string,
) -> string {
    if !generation.success || !plan || !plan.record return "";
    suffix: s64;
    while true {
        candidate := format_operation_string(generation, "%_%", stem, suffix);
        if !generation.success return "";
        used := false;
        for plan.record.declarations
            if it.name == candidate || it.output_name == candidate used = true;
        for plan.rows if it.name == candidate || it.output_name == candidate used = true;
        for plan.packed_inner_rows
            if it.name == candidate || it.output_name == candidate used = true;
        if !used return candidate;
        if suffix == S64_MAX return "";
        suffix += 1;
    }
    return "";
}

emitted_u8_layout_type :: (generation: *Generator_State) -> *Emitted_C_Type {
    if !generation.success return null;
    source := generation.generator.type_def_u8;
    if !source || source.number_flags != ._8BIT || source.size != 1 || source.alignment != 1 {
        report_error(generation, "Bindings_Generator: the canonical byte type has invalid layout.");
        return null;
    }
    for generation.emitted_types {
        if it.source_identity == source && it.kind == .NUMBER && it.size == 1
            && it.alignment == 1 && it.data.number_flags == ._8BIT
        {
            return it;
        }
    }
    result := New(Emitted_C_Type, allocator = generation.allocator);
    if !result {
        report_error(generation, "Bindings_Generator: could not allocate an emitted byte type.");
        return null;
    }
    result.kind = .NUMBER;
    result.source_identity = source;
    result.size = 1;
    result.alignment = 1;
    result.data.number_flags = ._8BIT;
    array_add(*generation.emitted_types, result);
    return result;
}

c_record_add_row :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    row: C_Physical_Row,
) -> s64 {
    if !initialize_prepared_c_record(generation, plan) return -1;
    array_add(*plan.rows, row);
    return plan.rows.count - 1;
}

c_record_alignment_for_offset :: (
    cursor: s64,
    target_offset: s64,
    limit: s64,
) -> s64, bool {
    if cursor < 0 || target_offset < cursor || limit <= 0 return 0, false;
    candidate: s64 = 1;
    maximum := max(limit, target_offset);
    while candidate <= maximum {
        aligned, valid := c_align_up(cursor, candidate);
        if valid && aligned == target_offset return candidate, true;
        if candidate > S64_MAX / 2 break;
        candidate *= 2;
    }
    return 0, false;
}

c_record_add_alignment_row :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    cursor: *s64,
    target_offset: s64,
    row_alignment: s64,
) -> bool {
    if !generation.success || !plan || !plan.record || !cursor
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
        || target_offset < cursor.* || target_offset > plan.size
        || row_alignment <= 0 || (row_alignment & (row_alignment - 1)) != 0
        || target_offset % row_alignment != 0
    {
        return false;
    }
    aligned, valid := c_align_up(cursor.*, row_alignment);
    if !valid return false;
    if aligned == target_offset return true;
    chosen, alignment_valid := c_record_alignment_for_offset(
        cursor.*, target_offset, max(plan.alignment, target_offset),
    );
    if !alignment_valid return false;
    // An empty aligned member moves the next natural field to the source offset
    // without adding bytes to the record payload.
    row: C_Physical_Row;
    row.name = c_record_private_name(generation, plan, "__bindings_generator_align");
    row.type = emitted_u8_layout_type(generation);
    row.offset = target_offset;
    row.size = 0;
    row.alignment = chosen;
    row.role = .ALIGNMENT_ONLY;
    row.is_private = true;
    if !row.name || !row.type || c_record_add_row(generation, plan, row) < 0 return false;
    cursor.* = target_offset;
    if plan.source_backed && struct_type_prints_inline(plan.record)
        plan.requires_body_owner = true;
    return true;
}

c_record_add_padding_row :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    cursor: *s64,
    target_offset: s64,
) -> bool {
    if !generation.success || !plan || !plan.record || !cursor
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
        || cursor.* < 0 || target_offset <= cursor.* || target_offset > plan.size
    {
        return false;
    }
    row: C_Physical_Row;
    row.name = c_record_private_name(generation, plan, "__bindings_generator_padding");
    row.type = emitted_u8_layout_type(generation);
    row.offset = cursor.*;
    row.size = target_offset - cursor.*;
    row.alignment = 1;
    row.role = .PADDING_BYTES;
    row.is_private = true;
    if !row.name || !row.type || c_record_add_row(generation, plan, row) < 0 return false;
    cursor.* = target_offset;
    if plan.source_backed && struct_type_prints_inline(plan.record)
        plan.requires_body_owner = true;
    return true;
}

c_record_add_alignment_or_padding :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    cursor: *s64,
    target_offset: s64,
    row_alignment: s64,
) -> bool {
    if !plan || !cursor || row_alignment <= 0
        || (row_alignment & (row_alignment - 1)) != 0
        || target_offset < cursor.* || target_offset > plan.size
        || target_offset % row_alignment != 0
    {
        return false;
    }
    // A gap before the first member is not evidence of padding. It may
    // contain a base subobject, a vptr, or a field removed by a visitor.
    if !plan.rows.count && target_offset > 0 return false;
    if c_record_add_alignment_row(generation, plan, cursor, target_offset, row_alignment)
        return true;
    if !generation.success return false;
    return c_record_add_padding_row(generation, plan, cursor, target_offset);
}

c_record_add_inner_alignment_row :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    cursor: *s64,
    target_offset: s64,
    limit: s64,
) -> bool {
    if !generation.success || !plan || !plan.record || !cursor
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
        || target_offset < cursor.* || target_offset > plan.size
    {
        return false;
    }
    if target_offset == cursor.* return true;
    chosen, valid := c_record_alignment_for_offset(cursor.*, target_offset, limit);
    if !valid return false;
    row: C_Physical_Row;
    row.name = c_record_private_name(generation, plan, "__bindings_generator_inner_align");
    row.type = emitted_u8_layout_type(generation);
    row.offset = target_offset;
    row.size = 0;
    row.alignment = chosen;
    row.role = .ALIGNMENT_ONLY;
    row.is_private = true;
    if !row.name || !row.type || !initialize_prepared_c_record(generation, plan) return false;
    array_add(*plan.packed_inner_rows, row);
    cursor.* = target_offset;
    return true;
}

c_record_add_aggregate_alignment_row :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    offset: s64,
) -> bool {
    if !generation.success || !plan || !plan.record
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
        || offset < 0 || offset > plan.size || offset % plan.alignment != 0
    {
        return false;
    }
    row: C_Physical_Row;
    row.name = ifx plan_has_member_name(plan, "_")
        then c_record_private_name(generation, plan, "__bindings_generator_alignment")
        else copy_operation_string(generation, "_");
    row.type = emitted_u8_layout_type(generation);
    row.offset = offset;
    row.size = 0;
    row.alignment = plan.alignment;
    row.role = .ALIGNMENT_ONLY;
    row.is_private = true;
    if !row.name || !row.type || c_record_add_row(generation, plan, row) < 0 return false;
    return true;
}

prepare_packed_inner_rows :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
) -> bool {
    if !generation.success || !plan || !plan.record || plan.is_union
        || !initialize_prepared_c_record(generation, plan)
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
    {
        return false;
    }
    plan.packed_inner_name = c_record_private_name(
        generation, plan, "__bindings_generator_inner",
    );
    plan.packed_data_name = c_record_private_name(
        generation, plan, "__bindings_generator_data",
    );
    plan.packed_view_name = ifx plan_has_member_name(plan, "view")
        then c_record_private_name(generation, plan, "view")
        else copy_operation_string(generation, "view");
    if !plan.packed_inner_name || !plan.packed_data_name || !plan.packed_view_name
        || !generation.success
    {
        return false;
    }

    // Packed members lose natural alignment; these empty rows preserve source gaps.
    limit := plan.alignment;
    for plan.rows {
        if it.role != .ALIGNMENT_ONLY {
            if it.alignment <= 0 || (it.alignment & (it.alignment - 1)) != 0
                || it.offset < 0 || it.size < 0
            {
                return false;
            }
            limit = max(limit, it.alignment);
        }
    }
    cursor: s64;
    for plan.rows {
        source_row := it;
        if source_row.role == .ALIGNMENT_ONLY continue;
        if source_row.offset < cursor
            || !c_record_add_inner_alignment_row(
                generation, plan, *cursor, source_row.offset, limit,
            )
        {
            return false;
        }
        row := source_row;
        row.alignment = 1;
        array_add(*plan.packed_inner_rows, row);
        if source_row.size > S64_MAX - source_row.offset return false;
        cursor = source_row.offset + source_row.size;
    }
    if cursor > plan.size return false;
    if cursor < plan.size
        && !c_record_add_inner_alignment_row(generation, plan, *cursor, plan.size, limit)
    {
        return false;
    }
    return cursor == plan.size;
}

plan_has_member_name :: (plan: *Prepared_C_Record, name: string) -> bool {
    if !plan || !plan.record return false;
    for plan.record.declarations if it.name == name || it.output_name == name return true;
    for plan.rows if it.name == name || it.output_name == name return true;
    for plan.packed_inner_rows if it.name == name || it.output_name == name return true;
    return false;
}

emitted_c_type_is_integer :: (type: *Emitted_C_Type) -> bool {
    if !type return false;
    if type.kind == .BOOLEAN return true;
    if type.kind == .NUMBER return !(type.data.number_flags & .FLOAT);
    if type.kind != .NOMINAL return false;
    nominal := type.data.nominal;
    if nominal.kind == .TYPEDEF || nominal.kind == .ENUM
        return emitted_c_type_is_integer(nominal.underlying);
    return false;
}

c_record_find_bitfield_byte_row :: (
    plan: *Prepared_C_Record,
    byte: s64,
) -> s64 {
    for plan.rows {
        row := it;
        if row.role != .BITFIELD_BYTE || byte < row.offset continue;
        if byte - row.offset < row.size return it_index;
    }
    return -1;
}

c_record_add_bitfield_span :: (
    plan: *Prepared_C_Record,
    row_index: s64,
    byte_index: s64,
    byte: s64,
    start_byte: s64,
    end_byte: s64,
    source_offset: s64,
    width: s64,
    bits_per_byte: s64,
) {
    first_bit := ifx byte == start_byte then source_offset % bits_per_byte else 0;
    last_bit := ifx byte == end_byte
        then (source_offset + width - 1) % bits_per_byte + 1
        else bits_per_byte;
    span: C_Bitfield_Span;
    span.row_index = row_index;
    span.byte_index = byte_index;
    span.field_bit_start = cast(s32) (byte * bits_per_byte + first_bit - source_offset);
    span.byte_bit_start = cast(s32) first_bit;
    span.bit_count = cast(s32) (last_bit - first_bit);
    array_add(*plan.bitfield_spans, span);
}

cx_type_has_no_jai_value_spelling :: (kind: CXTypeKind) -> bool {
    // These C value families have no Jai scalar, complex, or vector spelling.
    // _Atomic also requires access semantics an ordinary Jai value
    // cannot preserve.
    return kind == .LongDouble || kind == .Float128 || kind == .Half
        || kind == .Float16 || kind == .ShortAccum || kind == .Accum
        || kind == .LongAccum || kind == .UShortAccum || kind == .UAccum
        || kind == .ULongAccum || kind == .BFloat16 || kind == .Ibm128
        || kind == .Complex || kind == .Vector || kind == .ExtVector
        || kind == .Atomic
        || kind == .Int128 || kind == .UInt128;
}

cx_type_unspellable_source_leaf :: (
    generation: *Generator_State,
    source: CXType,
    use_label: string,
) -> CXType, bool {
    if !generation.success || source.kind == .Invalid return .{}, false;
    current := source;
    while current.kind != .Invalid {
        if cx_type_has_no_jai_value_spelling(current.kind) return current, true;
        if current.kind == .Typedef {
            cursor := clang_getTypeDeclaration(current);
            if is_null_cursor(cursor) return .{}, false;
            current = clang_getTypedefDeclUnderlyingType(cursor);
        } else if current.kind == .Elaborated {
            named := clang_Type_getNamedType(current);
            if named.kind == .Elaborated return .{}, false;
            current = named;
        } else if current.kind == .Attributed || current.kind == .BTFTagAttributed {
            modified := clang_Type_getModifiedType(current);
            if modified.kind == .Invalid || modified.kind == current.kind return .{}, false;
            current = modified;
        } else if current.kind == .Unexposed {
            canonical := clang_getCanonicalType(current);
            if canonical.kind == .Unexposed return .{}, false;
            current = canonical;
        } else if current.kind == .ConstantArray || current.kind == .IncompleteArray
            || current.kind == .VariableArray || current.kind == .DependentSizedArray
        {
            current = clang_getArrayElementType(current);
        } else if (use_label == "result" || use_label == "C result"
            || use_label == "Jai wrapper value")
            && (current.kind == .Pointer || current.kind == .LValueReference
                || current.kind == .RValueReference)
        {
            pointee := clang_getPointeeType(current);
            if pointee.kind != .FunctionProto && pointee.kind != .FunctionNoProto
                return .{}, false;
            current = clang_getResultType(pointee);
        } else if (current.kind == .FunctionProto || current.kind == .FunctionNoProto)
            && (use_label == "result" || use_label == "C result"
                || use_label == "Jai wrapper value")
        {
            current = clang_getResultType(current);
        } else {
            return .{}, false;
        }
    }
    return .{}, false;
}

cx_type_array_element_source :: (
    generation: *Generator_State,
    source: CXType,
) -> CXType, bool {
    if !generation.success || source.kind == .Invalid return .{}, false;
    current := source;
    while true {
        if current.kind == .Typedef {
            cursor := clang_getTypeDeclaration(current);
            if is_null_cursor(cursor) return .{}, false;
            current = clang_getTypedefDeclUnderlyingType(cursor);
        } else if current.kind == .Elaborated {
            named := clang_Type_getNamedType(current);
            if named.kind == .Elaborated return .{}, false;
            current = named;
        } else if current.kind == .Attributed || current.kind == .BTFTagAttributed {
            modified := clang_Type_getModifiedType(current);
            if modified.kind == .Invalid || modified.kind == current.kind return .{}, false;
            current = modified;
        } else if current.kind == .Unexposed {
            canonical := clang_getCanonicalType(current);
            if canonical.kind == .Unexposed return .{}, false;
            current = canonical;
        } else {
            break;
        }
        if current.kind == .Invalid return .{}, false;
    }
    if current.kind != .ConstantArray && current.kind != .IncompleteArray
        && current.kind != .VariableArray && current.kind != .DependentSizedArray
    {
        return .{}, false;
    }
    return clang_getArrayElementType(current), true;
}

prepare_c_record_bitfield :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    type_builder: *Emitted_C_Type_Builder,
    member: *Declaration,
    member_info: *Declaration_Info,
    cursor: *s64,
) -> bool {
    if !generation.success || !plan || !member || !member_info || !cursor
        || member_info.bit_width < 0
    {
        return false;
    }
    bits_per_byte := cast(s64) generation.c_integer_profile.char_bits;
    width := cast(s64) member_info.bit_width;
    source_offset := member_info.offset_in_bits;
    if bits_per_byte != 8 || source_offset < 0
        || member_info.source_size <= 0 || member_info.source_alignment <= 0
        || (member_info.source_alignment & (member_info.source_alignment - 1)) != 0
    {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    if width == 0 {
        if plan.is_union return true;
        if source_offset % bits_per_byte != 0 {
            mark_record_layout_invalid(plan, member);
            return true;
        }
        target := source_offset / bits_per_byte;
        alignment := ifx plan.is_packed then 1 else 0;
        if !plan.is_packed {
            alignment, valid := c_record_field_alignment(
                plan, target, member_info.source_alignment,
            );
            if !valid {
                mark_record_layout_invalid(plan, member);
                return true;
            }
        }
        if target < cursor.*
            || !c_record_add_alignment_or_padding(generation, plan, cursor, target, alignment)
        {
            mark_record_layout_invalid(plan, member);
            return generation.success;
        }
        cursor.* = target;
        return generation.success;
    }
    if width > 64 || source_offset > S64_MAX - width
        || member_info.source_size > S64_MAX / bits_per_byte
        || width > member_info.source_size * bits_per_byte
    {
        mark_record_layout_invalid(plan, member);
        return true;
    }

    emitted := emitted_c_type_from_graph(type_builder, member.type);
    if !generation.success return false;
    if !emitted {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    emitted_size, emitted_alignment, geometry_valid := emitted_type_geometry(emitted);
    exact_type := geometry_valid
        && emitted_size == member_info.source_size
        && emitted_alignment == member_info.source_alignment
        && cx_type_form_matches_emitted(generation, member_info.source_type, emitted)
        && emitted_c_type_is_integer(emitted);
    if !exact_type {
        plan.representation = .LAYOUT_STORAGE;
        if !plan.failure_member plan.failure_member = member;
    }

    start_byte := source_offset / bits_per_byte;
    end_byte := (source_offset + width - 1) / bits_per_byte;
    access_span_start := plan.bitfield_spans.count;
    has_access := exact_type && member.name;
    if plan.is_union {
        row: C_Physical_Row;
        row.source = member;
        row.name = c_record_private_name(generation, plan, "__bindings_generator_bits");
        row.type = emitted_u8_layout_type(generation);
        row.offset = 0;
        row.size = max(member_info.source_size, end_byte + 1);
        row.alignment = 1;
        if !plan.is_packed {
            row.alignment, valid := c_record_field_alignment(
                plan, 0, member_info.source_alignment,
            );
            if !valid {
                mark_record_layout_invalid(plan, member);
                return true;
            }
        }
        row.role = .BITFIELD_BYTE;
        row.is_private = true;
        row_index := c_record_add_row(generation, plan, row);
        if !row.name || !row.type || row_index < 0 {
            mark_record_layout_invalid(plan, member);
            return generation.success;
        }
        if has_access {
            byte := start_byte;
            while byte <= end_byte {
                c_record_add_bitfield_span(
                    plan, row_index, byte, byte,
                    start_byte, end_byte, source_offset, width, bits_per_byte,
                );
                byte += 1;
            }
        }
    } else {
        byte := start_byte;
        while byte <= end_byte {
            row_index := c_record_find_bitfield_byte_row(plan, byte);
            if row_index < 0 {
                if byte < cursor.* {
                    mark_record_layout_invalid(plan, member);
                    return true;
                }
                row_alignment: s64 = 1;
                if byte == start_byte && !plan.is_packed {
                    row_alignment, valid := c_record_field_alignment(
                        plan, byte, member_info.source_alignment,
                    );
                    if !valid {
                        mark_record_layout_invalid(plan, member);
                        return true;
                    }
                }
                if byte > cursor.*
                    && !c_record_add_alignment_or_padding(
                        generation, plan, cursor, byte, row_alignment,
                    )
                {
                    mark_record_layout_invalid(plan, member);
                    return true;
                }
                row: C_Physical_Row;
                row.source = member;
                row.name = c_record_private_name(
                    generation, plan, "__bindings_generator_bit_byte",
                );
                row.type = emitted_u8_layout_type(generation);
                row.offset = byte;
                row.size = 1;
                row.alignment = row_alignment;
                row.role = .BITFIELD_BYTE;
                row.is_private = true;
                row_index = c_record_add_row(generation, plan, row);
                if !row.name || !row.type || row_index < 0 {
                    mark_record_layout_invalid(plan, member);
                    return generation.success;
                }
                cursor.* = byte + 1;
            }
            if has_access {
                c_record_add_bitfield_span(
                    plan, row_index, 0, byte, start_byte, end_byte,
                    source_offset, width, bits_per_byte,
                );
            }
            byte += 1;
        }
    }

    if has_access {
        access: C_Bitfield_Access;
        access.source = member;
        access.name = copy_operation_string(generation, member.name);
        access.output_name = copy_operation_string(generation, member.output_name);
        access.is_private = (member.decl_flags & .OMIT_FROM_OUTPUT) != 0
            || !member.output_name;
        access.type = emitted;
        access.width = cast(s32) width;
        access.is_signed = member_info.source_is_signed;
        access.span_start = access_span_start;
        access.span_count = plan.bitfield_spans.count - access_span_start;
        if !generation.success return false;
        array_add(*plan.bitfields, access);
        if !access.is_private && plan.source_backed
            && struct_type_prints_inline(plan.record)
        {
            plan.requires_body_owner = true;
        }
    }
    return generation.success;
}

prepare_c_record_flexible_tail :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    type_builder: *Emitted_C_Type_Builder,
    member: *Declaration,
    member_info: *Declaration_Info,
    cursor: *s64,
) -> bool {
    if !generation.success || !plan || !member || !member_info || !cursor
        || !record_member_is_flexible_tail(generation, member.type)
    {
        return false;
    }
    bits_per_byte := cast(s64) generation.c_integer_profile.char_bits;
    if plan.is_union || bits_per_byte != 8 || member_info.offset_in_bits < 0
        || member_info.offset_in_bits % bits_per_byte != 0
    {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    emitted := emitted_c_type_from_graph(type_builder, member.type);
    if !generation.success return false;
    if !emitted {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    element_source, found := cx_type_array_element_source(
        generation, member_info.source_type,
    );
    if !found {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    element_size := clang_Type_getSizeOf(element_source);
    element_alignment := clang_Type_getAlignOf(element_source);
    if element_size <= 0 || element_alignment <= 0
        || (element_alignment & (element_alignment - 1)) != 0
        || (member_info.source_alignment > 0
            && member_info.source_alignment != element_alignment)
    {
        mark_record_layout_invalid(plan, member);
        return true;
    }
    source_offset := member_info.offset_in_bits / bits_per_byte;
    row_alignment: s64 = 1;
    alignment_valid := true;
    if !plan.is_packed {
        row_alignment, alignment_valid = c_record_field_alignment(
            plan, source_offset, element_alignment,
        );
        if !alignment_valid {
            mark_record_layout_invalid(plan, member);
            return true;
        }
    }
    if source_offset < cursor.*
        || !c_record_add_alignment_or_padding(
            generation, plan, cursor, source_offset, row_alignment,
        )
    {
        mark_record_layout_invalid(plan, member);
        return true;
    }

    row: C_Physical_Row;
    row.source = member;
    row.output_name = copy_operation_string(generation, member.output_name);
    row.is_private = (member.decl_flags & .OMIT_FROM_OUTPUT) != 0 || !member.output_name;
    row.name = ifx row.is_private
        then c_record_private_name(generation, plan, "__bindings_generator_flexible_tail")
        else row.output_name;
    row.type = emitted;
    row.offset = source_offset;
    row.size = 0;
    row.alignment = row_alignment;
    row.role = .FLEXIBLE_TAIL;
    if !generation.success || !row.name || !row.type return false;
    array_add(*plan.rows, row);
    cursor.* = source_offset;
    plan.representation = .LAYOUT_STORAGE;
    if !plan.failure_member plan.failure_member = member;
    if plan.source_backed && struct_type_prints_inline(plan.record)
        plan.requires_body_owner = true;
    return true;
}

validate_prepared_c_record_accessors :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
) -> bool {
    if !generation.success || !plan return false;
    flexible_tail_index: s64 = -1;
    flexible_tail_count: s64;
    for plan.rows {
        if it.role != .FLEXIBLE_TAIL continue;
        flexible_tail_index = it_index;
        flexible_tail_count += 1;
    }
    if flexible_tail_count > 1 || plan.has_flexible_tail != (flexible_tail_count == 1) {
        mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
        return true;
    }
    if flexible_tail_index >= 0 && flexible_tail_index + 1 < plan.rows.count {
        for index: flexible_tail_index + 1..plan.rows.count - 1 {
            if plan.rows[index].role != .ALIGNMENT_ONLY {
                mark_record_layout_invalid(plan, plan.rows[index].source);
                return true;
            }
        }
    }
    for plan.bitfields {
        access := it;
        if !access.source || !access.type || !emitted_c_type_is_integer(access.type)
            || access.width <= 0 || access.width > 64
            || access.span_count <= 0
            || access.span_count > plan.bitfield_spans.count
            || access.span_start < 0
            || access.span_start > plan.bitfield_spans.count - access.span_count
        {
            mark_record_layout_invalid(
                plan, ifx access.source then access.source else cast(*Declaration) plan.record,
            );
            return true;
        }
        next_field_bit: s64;
        for index: access.span_start..access.span_start + access.span_count - 1 {
            span := plan.bitfield_spans[index];
            if span.row_index < 0 || span.row_index >= plan.rows.count
                || span.bit_count <= 0 || span.bit_count > 8
                || span.byte_bit_start < 0 || span.byte_bit_start + span.bit_count > 8
                || span.field_bit_start != next_field_bit
                || span.field_bit_start + span.bit_count > access.width
            {
                mark_record_layout_invalid(plan, access.source);
                return true;
            }
            row := plan.rows[span.row_index];
            if row.role != .BITFIELD_BYTE || !row.is_private || row.size <= 0
                || (plan.is_union
                    && (span.byte_index < 0 || span.byte_index >= row.size))
                || (!plan.is_union && span.byte_index != 0)
            {
                mark_record_layout_invalid(plan, access.source);
                return true;
            }
            next_field_bit += span.bit_count;
        }
        if next_field_bit != access.width {
            mark_record_layout_invalid(plan, access.source);
            return true;
        }
    }
    return generation.success;
}

complete_prepared_c_record :: (
    generation: *Generator_State,
    plan: *Prepared_C_Record,
    cursor: s64,
) -> bool {
    if !generation.success || !plan || !plan.record return false;
    // VALUE rows already have verified type geometry. Use their effective
    // field alignment: Jai #align can reduce as well as raise the natural one.
    if plan.is_union {
        maximum_size: s64;
        maximum_alignment: s64 = 1;
        for plan.rows {
            row := it;
            if row.role == .ALIGNMENT_ONLY continue;
            if row.size < 0 || row.alignment <= 0
                || (row.alignment & (row.alignment - 1)) != 0
            {
                mark_record_layout_invalid(plan, row.source);
                return true;
            }
            maximum_size = max(maximum_size, row.size);
            maximum_alignment = max(maximum_alignment, row.alignment);
        }
        if maximum_alignment > plan.alignment {
            mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
            return true;
        }
        expected_size, valid := c_align_up(maximum_size, plan.alignment);
        if !valid || expected_size != plan.size {
            mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
            return true;
        }
        if maximum_alignment < plan.alignment
            && !c_record_add_aggregate_alignment_row(generation, plan, 0)
        {
            mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
            return generation.success;
        }
        if !validate_prepared_c_record_accessors(generation, plan) return false;
        if !plan.layout_valid return generation.success;
        plan.layout_valid = generation.success;
        return generation.success;
    }

    maximum_alignment: s64 = 1;
    for plan.rows {
        row := it;
        if row.size < 0 || row.alignment <= 0
            || (row.alignment & (row.alignment - 1)) != 0
        {
            mark_record_layout_invalid(plan, row.source);
            return true;
        }
        maximum_alignment = max(maximum_alignment, row.alignment);
    }
    if maximum_alignment > plan.alignment {
        physical_alignment_exceeds_record := false;
        for plan.rows {
            if it.role != .ALIGNMENT_ONLY && it.alignment > plan.alignment
                physical_alignment_exceeds_record = true;
        }
        if physical_alignment_exceeds_record {
            mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
            return true;
        }
        plan.uses_packed_inner = true;
        maximum_alignment = plan.alignment;
    }
    expected_size, valid := c_align_up(cursor, plan.alignment);
    if !valid || expected_size != plan.size {
        mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
        return true;
    }
    if (cursor < expected_size || maximum_alignment < plan.alignment)
        && !c_record_add_aggregate_alignment_row(generation, plan, expected_size)
    {
        mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
        return generation.success;
    }
    if plan.uses_packed_inner {
        if plan.source_backed && struct_type_prints_inline(plan.record)
            plan.requires_body_owner = true;
        if !prepare_packed_inner_rows(generation, plan) {
            mark_record_layout_invalid(plan, cast(*Declaration) plan.record);
            return generation.success;
        }
    }
    if !validate_prepared_c_record_accessors(generation, plan) return false;
    if !plan.layout_valid return generation.success;
    plan.layout_valid = generation.success;
    return generation.success;
}

Prepared_C_Record_Builder :: struct {
    generation: *Generator_State;
    by_record: Address_Map;
    records_in_order: [..] *Prepared_C_Record;
    active_types: [..] *CType;
}

initialize_prepared_c_record_builder :: (
    builder: *Prepared_C_Record_Builder,
    generation: *Generator_State,
) -> bool {
    if !builder || !generation.success return false;
    builder.* = .{generation = generation};
    builder.by_record.allocator = generation.allocator;
    builder.records_in_order.allocator = generation.allocator;
    builder.active_types.allocator = generation.allocator;
    return true;
}

dispose_prepared_c_record_builder :: (builder: *Prepared_C_Record_Builder) {
    if !builder return;
    dispose_address_map(*builder.by_record);
    array_free(builder.records_in_order);
    array_free(builder.active_types);
    builder.* = .{};
}

record_has_physical_member :: (member: *Declaration) -> bool {
    if !member || member.kind == .FUNCTION || member.kind == .ENUM
        || member.kind == .TYPEDEF || member.kind == .NAMESPACE
    {
        return false;
    }
    if member.kind == .DECLARATION && member.foreign_name return false;
    return member.kind == .DECLARATION || member.kind == .STRUCT;
}

mark_record_layout_invalid :: (plan: *Prepared_C_Record, member: *Declaration) {
    if !plan return;
    plan.layout_valid = false;
    if !plan.failure_member plan.failure_member = member;
}

record_member_is_flexible_tail :: (
    generation: *Generator_State,
    type: *CType,
) -> bool {
    slow := type;
    fast := type;
    while fast && fast.type_of_typedef {
        fast = fast.type_of_typedef.type;
        if !fast || !fast.type_of_typedef break;
        fast = fast.type_of_typedef.type;
        if slow && slow.type_of_typedef slow = slow.type_of_typedef.type;
        if fast && fast == slow {
            report_error(generation, "Bindings_Generator: a record field has a cyclic typedef path.");
            return false;
        }
    }
    current := type;
    while current && current.type_of_typedef current = current.type_of_typedef.type;
    return current && current.array_element_type && current.array_num_elements == 0;
}

prepare_c_value_type_dependencies :: (
    builder: *Prepared_C_Record_Builder,
    type: *CType,
) -> bool {
    if !builder || !builder.generation.success || !type return false;
    generation := builder.generation;
    for builder.active_types {
        if it == type {
            report_error(generation, "Bindings_Generator: a by-value CType dependency contains a cycle.");
            return false;
        }
    }
    array_add(*builder.active_types, type);
    defer builder.active_types.count -= 1;

    if type.type_of_typedef
        return prepare_c_value_type_dependencies(builder, type.type_of_typedef.type);
    if type.pointer_to {
        target := type.pointer_to;
        pointer_path: [..] *CType;
        pointer_path.allocator = generation.allocator;
        defer array_free(pointer_path);
        while target {
            for pointer_path if it == target {
                report_error(generation, "Bindings_Generator: a callable CType dependency contains a cycle.");
                return false;
            }
            array_add(*pointer_path, target);
            if target.type_of_typedef {
                target = target.type_of_typedef.type;
            } else if target.pointer_to {
                target = target.pointer_to;
            } else if target.type_of_function {
                return prepare_c_value_type_dependencies(builder, target);
            } else {
                return true;
            }
        }
        return true;
    }
    if type.array_element_type
        return prepare_c_value_type_dependencies(builder, type.array_element_type);
    if type.type_of_struct {
        nested := prepare_c_record(builder, type.type_of_struct);
        return nested && generation.success;
    }
    if type.type_of_function {
        if type.type_of_function.return_type
            && !prepare_c_value_type_dependencies(
                builder, type.type_of_function.return_type,
            )
        {
            return false;
        }
        for type.type_of_function.arguments {
            if !it || !it.type
                || !prepare_c_value_type_dependencies(builder, it.type)
            {
                return false;
            }
        }
    }
    return true;
}

prepare_c_record :: (
    builder: *Prepared_C_Record_Builder,
    record: *Struct,
) -> *Prepared_C_Record {
    if !builder || !builder.generation.success || !record || !record.type return null;
    generation := builder.generation;
    existing := map_find(*builder.by_record, cast(*void) record);
    if existing {
        plan := cast(*Prepared_C_Record) existing;
        if plan.preparing {
            report_error(generation, "Bindings_Generator: a C record contains itself by value.");
            return null;
        }
        return plan;
    }

    declaration := cast(*Declaration) record;
    // A visitor can attach an inline body to a typedef without inserting
    // a separate global declaration. Such bodies have no source facts.
    info := register_declaration(generation, declaration);
    if !generation.success || !info return null;
    plan := New(Prepared_C_Record, allocator = generation.allocator);
    if !plan {
        report_error(generation, "Bindings_Generator: could not allocate a physical C record plan.");
        return null;
    }
    array_add(*generation.prepared_records, plan);
    if !initialize_prepared_c_record(generation, plan) return null;
    plan.record = record;
    plan.source_backed = info.has_source_layout;
    plan.output_name = copy_operation_string(generation, record.output_name);
    plan.size = ifx plan.source_backed then info.source_size else record.type.size;
    plan.alignment = ifx plan.source_backed then info.source_alignment else record.type.alignment;
    source_flags := ifx info.has_source_record_flags then info.source_record_flags else record.flags;
    plan.is_union = (source_flags & .IS_UNION) != 0;
    plan.is_packed = (source_flags & .IS_PACKED) != 0;
    plan.representation = .VALUE_ABI;
    plan.preparing = true;
    plan.requires_body_owner = plan.source_backed && struct_type_prints_inline(record)
        && (plan.is_packed || record.parents.count || record.virtual_functions.count
            || record.type.unsupported_spelling);
    if plan.source_backed && record.flags != source_flags
        && struct_type_prints_inline(record)
    {
        plan.requires_body_owner = true;
    }
    if record.parents.count || record.virtual_functions.count || record.type.unsupported_spelling
        plan.representation = .LAYOUT_STORAGE;
    if !generation.success {
        plan.preparing = false;
        return null;
    }
    if !map_set(*builder.by_record, cast(*void) record, plan) {
        report_error(generation, "Bindings_Generator: could not track physical C record preparation.");
        return null;
    }
    array_add(*builder.records_in_order, plan);
    defer plan.preparing = false;

    if !generation.success || !record.type
        || !emitted_layout_has_valid_extents(plan.size, plan.alignment, true)
    {
        mark_record_layout_invalid(plan, declaration);
        return plan;
    }
    if record.decl_flags & .IS_FORWARD_DECLARATION {
        mark_record_layout_invalid(plan, declaration);
        return plan;
    }
    if plan.source_backed
        && (record.type.size != plan.size || record.type.alignment != plan.alignment)
    {
        mark_record_layout_invalid(plan, declaration);
        return plan;
    }

    for record.declarations {
        member := it;
        if !record_has_physical_member(member) continue;
        if !member.type {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        member_info := info_of(generation, member);
        if plan.source_backed
            && (!member_info || !member_info.has_source_type || member_info.offset_in_bits < 0)
        {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        if plan.source_backed && plan.is_union && member_info.offset_in_bits > 0 {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        flexible_tail := plan.source_backed
            && record_member_is_flexible_tail(generation, member.type);
        if flexible_tail plan.has_flexible_tail = true;
        if !generation.success return null;
        reference_field := member_info && member_info.has_source_type
            && cx_type_is_reference(member_info.source_type);
        if plan.source_backed && !member_info.has_source_layout
            && !flexible_tail && !reference_field
        {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        if !prepare_c_value_type_dependencies(builder, member.type) {
            if !generation.success return null;
            mark_record_layout_invalid(plan, member);
            return plan;
        }
    }

    type_builder: Emitted_C_Type_Builder;
    if !initialize_emitted_c_type_builder(
        *type_builder, generation, *builder.by_record,
    ) return null;
    defer dispose_emitted_c_type_builder(*type_builder);
    bits_per_byte := cast(s64) generation.c_integer_profile.char_bits;
    if bits_per_byte != 8 {
        mark_record_layout_invalid(plan, declaration);
        return plan;
    }

    cursor: s64;
    for record.declarations {
        member := it;
        if !record_has_physical_member(member) continue;
        member_info := info_of(generation, member);
        if plan.source_backed && member_info.bit_width >= 0 {
            if !prepare_c_record_bitfield(
                generation, plan, *type_builder, member, member_info, *cursor,
            )
            {
                mark_record_layout_invalid(plan, member);
                return ifx generation.success then plan else null;
            }
            if !generation.success return null;
            if !plan.layout_valid return plan;
            continue;
        }
        if plan.source_backed && record_member_is_flexible_tail(generation, member.type) {
            if !prepare_c_record_flexible_tail(
                generation, plan, *type_builder, member, member_info, *cursor,
            )
            {
                mark_record_layout_invalid(plan, member);
                return ifx generation.success then plan else null;
            }
            if !generation.success return null;
            if !plan.layout_valid return plan;
            continue;
        }
        source_offset: s64 = -1;
        source_size := member.type.size;
        source_alignment := member.type.alignment;
        if member_info {
            if plan.source_backed && member_info.offset_in_bits >= 0 {
                if member_info.offset_in_bits % bits_per_byte != 0 {
                    mark_record_layout_invalid(plan, member);
                    return plan;
                }
                source_offset = member_info.offset_in_bits / bits_per_byte;
            }
            // Clang's reference geometry may describe its referent or be
            // absent; the source field still occupies a target-profile pointer.
            reference_field := member_info.has_source_type
                && cx_type_is_reference(member_info.source_type);
            if reference_field {
                valid: bool;
                source_size, source_alignment, valid =
                    target_pointer_storage_geometry(generation);
                if !valid {
                    mark_record_layout_invalid(plan, member);
                    return plan;
                }
            } else if member_info.has_source_layout {
                source_size = member_info.source_size;
                source_alignment = member_info.source_alignment;
            }
        }

        emitted := emitted_c_type_from_graph(*type_builder, member.type);
        if !generation.success return null;
        if !emitted {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        emitted_size, emitted_alignment, geometry_valid := emitted_type_geometry(emitted);
        // A field visitor may replace an integer (including a named typedef)
        // with an enum. Compare the backing scalar against the original C
        // integer, without relaxing nominal matching for C enum fields.
        field_source := ifx member_info then member_info.source_type else CXType.{};
        field_form := emitted;
        if member_info && member_info.has_source_type && member_info.source_type_graph != member.type
            && emitted.kind == .NOMINAL && emitted.data.nominal.kind == .ENUM
        {
            canonical := clang_getCanonicalType(field_source);
            _, integer_source := c_primitive_integer_type(canonical, source_size);
            if integer_source && canonical.kind != .Bool {
                field_source = canonical;
                field_form = emitted.data.nominal.underlying;
            }
        }
        source_form_matches := !member_info || !member_info.has_source_type
            || cx_type_form_matches_emitted(
                generation, field_source, field_form,
                opaque_pointee = true,
            );
        if !source_form_matches && integer_enum_substitution(generation, member, emitted)
            source_form_matches = true;
        opaque_pointer_storage := false;
        if !source_form_matches && member_info && member_info.has_source_type
            opaque_pointer_storage = cx_type_opaque_pointer_storage_matches(
                generation, member_info.source_type, emitted,
            );
        exact_value := geometry_valid && source_form_matches
            && emitted_size == source_size && emitted_alignment == source_alignment;
        // A system integer typedef can have stricter alignment than its
        // canonical scalar. In a field (not a standalone typedef), #align
        // can reproduce that extra constraint at the exact source offset.
        if !exact_value && source_form_matches && geometry_valid && emitted.kind == .NUMBER
            && member_info && member_info.has_source_type && member_info.source_type_graph == member.type
            && !(emitted.data.number_flags & .FLOAT) && emitted_size == source_size
            && source_alignment > emitted_alignment && !plan.is_packed
            && plan.alignment >= source_alignment && source_offset >= 0
            && source_offset % source_alignment == 0
        {
            canonical := clang_getCanonicalType(field_source);
            exact_value = clang_Type_getAlignOf(canonical) == emitted_alignment
                && cx_type_form_matches_emitted(generation, canonical, emitted);
        }
        if !exact_value {
            if source_size <= 0 || source_alignment <= 0
                || (source_alignment & (source_alignment - 1)) != 0
            {
                mark_record_layout_invalid(plan, member);
                return plan;
            }
            plan.representation = .LAYOUT_STORAGE;
            if !plan.failure_member plan.failure_member = member;
            if plan.source_backed && struct_type_prints_inline(record)
                plan.requires_body_owner = true;
        }

        row: C_Physical_Row;
        row.source = member;
        row.output_name = copy_operation_string(generation, member.output_name);
        row.is_private = (member.decl_flags & .OMIT_FROM_OUTPUT) != 0 || !member.output_name;
        row.name = ifx row.is_private
            then c_record_private_name(generation, plan, "__bindings_generator_hidden")
            else row.output_name;
        row.size = ifx exact_value then emitted_size else source_size;
        row.role = ifx exact_value then .VALUE else .OPAQUE_STORAGE;
        row.type = ifx exact_value || opaque_pointer_storage
            then emitted else emitted_u8_layout_type(generation);
        if plan.is_packed {
            row.alignment = 1;
        } else if source_offset >= 0 {
            row.alignment, valid := c_record_field_alignment(plan, source_offset, source_alignment);
            if !valid {
                mark_record_layout_invalid(plan, member);
                return plan;
            }
        } else {
            row.alignment = ifx exact_value then emitted_alignment else source_alignment;
        }
        if exact_value && row.alignment != emitted_alignment && plan.source_backed
            && struct_type_prints_inline(record)
        {
            plan.requires_body_owner = true;
        }
        if !generation.success || !row.name || !row.type return null;

        if plan.is_union {
            row.offset = 0;
            array_add(*plan.rows, row);
            continue;
        }
        desired_offset := source_offset;
        if desired_offset < 0 {
            valid: bool;
            desired_offset, valid = c_align_up(cursor, row.alignment);
            if !valid {
                mark_record_layout_invalid(plan, member);
                return plan;
            }
        }
        if desired_offset < cursor
            || !c_record_add_alignment_or_padding(
                generation, plan, *cursor, desired_offset, row.alignment,
            )
        {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        row.offset = desired_offset;
        if row.size > S64_MAX - desired_offset {
            mark_record_layout_invalid(plan, member);
            return plan;
        }
        array_add(*plan.rows, row);
        cursor = desired_offset + row.size;
    }

    // A complete C++ empty object occupies real storage. Its bytes are not
    // payload: e.g. x86-64 can omit the argument entirely. Use Clang's extent
    // and let the normal alignment and enclosing-field offset checks stand.
    if plan.source_backed && info.source_empty_cpp_record && !plan.rows.count
        && record.type == info.source_type_graph && plan.representation == .VALUE_ABI
    {
        plan.representation = .TYPED_STORAGE;
        if !c_record_add_padding_row(generation, plan, *cursor, plan.size) {
            mark_record_layout_invalid(plan, declaration);
            return ifx generation.success then plan else null;
        }
    }
    if !complete_prepared_c_record(generation, plan, cursor) return null;
    return ifx generation.success then plan else null;
}
