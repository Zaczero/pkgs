#module_parameters(VERBOSE := false);
#scope_export;

// Shallow-copy matching stored fields. Each image supplies its own offsets;
// code, allocator data and borrowed storage retain their original lifetime.
remap_context :: () -> #Context {
    result: #Context;
    target := cast(*Type_Info_Struct) type_info(#Context);
    source := context.context_info;
    if target == null return result;
    result.context_info = target;
    if source == null return result;
    caller := context.stack_trace;
    if caller != null caller = caller.next;
    for field: target.members {
        if !stored(field) || field.name == "context_info" continue;
        match: *Type_Info_Struct_Member;
        for *candidate: source.members {
            if !stored(candidate.*) || candidate.name != field.name continue;
            if match != null { match = null; break; }
            match = candidate;
        }
        copied := match != null && compatible(match.type, field.type, null);
        if copied {
            src := cast(*u8) *context + match.offset_in_bytes;
            dst := cast(*u8) *result + field.offset_in_bytes;
            for i: 0..field.type.runtime_size-1 dst[i] = src[i];
        }
        #if VERBOSE {
            Basic :: #import "Basic";
            Basic.print("Remap_Context: % %\n", ifx copied then "copied" else "defaulted", field.name);
        }
    }
    result.context_info = target;
    result.stack_trace = caller;
    return result;
}

Remap_Context :: () #expand {
    local := remap_context();
    `push_context,defer_pop local;
}

#scope_file;
stored :: (member: Type_Info_Struct_Member) -> bool {
    return (member.flags & (.CONSTANT | .IMPORTED | .OVERLAY)) == 0;
}

Pair :: struct { a: *Type_Info; b: *Type_Info; parent: *Pair; }

compatible :: (a: *Type_Info, b: *Type_Info, parent: *Pair) -> bool {
    if a == null || b == null return false;
    if a == b return true;
    if a.type != b.type || a.runtime_size != b.runtime_size return false;
    it := parent;
    while it != null {
        if it.a == a && it.b == b return true;
        it = it.parent;
    }
    link: Pair = .{a,b,parent};
    if a.type == {
        case .INTEGER; return (cast(*Type_Info_Integer)a).signed == (cast(*Type_Info_Integer)b).signed;
        case .FLOAT, .BOOL, .STRING, .VOID, .TYPE, .ANY; return true;
        case .POINTER; return compatible((cast(*Type_Info_Pointer)a).pointer_to, (cast(*Type_Info_Pointer)b).pointer_to, *link);
        case .ARRAY;
            x := cast(*Type_Info_Array)a; y := cast(*Type_Info_Array)b;
            return x.array_type == y.array_type && x.array_count == y.array_count && compatible(x.element_type,y.element_type,*link);
        case .VARIANT;
            x := cast(*Type_Info_Variant)a; y := cast(*Type_Info_Variant)b;
            return x.name == y.name && x.variant_flags == y.variant_flags && compatible(x.variant_of,y.variant_of,*link);
        case .ENUM;
            // The public values view omits the high bits of wide enumerators.
            if a.runtime_size > size_of(s64) return false;
            x := cast(*Type_Info_Enum)a; y := cast(*Type_Info_Enum)b;
            if x.name != y.name || x.enum_type_flags != y.enum_type_flags || x.names.count != y.names.count || x.values.count != y.values.count return false;
            for n: 0..x.names.count-1 if x.names[n] != y.names[n] || x.values[n] != y.values[n] return false;
            return compatible(x.internal_type,y.internal_type,*link);
        case .PROCEDURE;
            x := cast(*Type_Info_Procedure)a; y := cast(*Type_Info_Procedure)b;
            if x.procedure_flags != y.procedure_flags || x.argument_types.count != y.argument_types.count || x.return_types.count != y.return_types.count return false;
            // The public descriptor has no variadic bit. Across images a
            // final view cannot prove whether the caller packs its arguments.
            if x.argument_types.count > 0 {
                last := x.argument_types[x.argument_types.count-1];
                if last.type == .ARRAY && (cast(*Type_Info_Array)last).array_type == .VIEW return false;
            }
            for n: 0..x.argument_types.count-1 if !compatible(x.argument_types[n], y.argument_types[n], *link) return false;
            for n: 0..x.return_types.count-1 if !compatible(x.return_types[n], y.return_types[n], *link) return false;
            return true;
        case .STRUCT;
            x := cast(*Type_Info_Struct)a; y := cast(*Type_Info_Struct)b;
            if x.name != y.name || x.alignment != y.alignment || x.textual_flags != y.textual_flags || x.nontextual_flags != y.nontextual_flags || x.members.count != y.members.count return false;
            if !same_parameters(x.parameters, y.parameters, x.constant_storage, y.constant_storage, *link) return false;
            if !same_parameters(x.specified_parameters, y.specified_parameters, x.constant_storage, y.constant_storage, *link) return false;
            if x.tagged_union_bindings.count != y.tagged_union_bindings.count return false;
            for binding, i: x.tagged_union_bindings {
                other := y.tagged_union_bindings[i];
                if binding.constant_value != other.constant_value || binding.member_index != other.member_index return false;
            }
            for field, i: x.members {
                other := y.members[i];
                if field.name != other.name || field.flags != other.flags || field.offset_in_bytes != other.offset_in_bytes return false;
                if !(field.flags & .CONSTANT) && !compatible(field.type, other.type, *link) return false;
            }
            return true;
    }
    return false;
}

// Compare supplied generic values by representation, never by image-local
// address. Unsupported value kinds conservatively leave the field defaulted.
same_parameters :: (a: []Type_Info_Struct_Member, b: []Type_Info_Struct_Member,
    left: []u8, right: []u8, link: *Pair) -> bool {
    if a.count != b.count return false;
    for x, i: a {
        y := b[i];
        if x.name != y.name || x.flags != y.flags || !compatible(x.type,y.type,link) return false;
        l := x.offset_into_constant_storage; r := y.offset_into_constant_storage;
        n := x.type.runtime_size;
        if l < 0 || r < 0 || n < 0 || l > left.count-n || r > right.count-n return false;
        lp := left.data+l; rp := right.data+r;
        if x.type.type == .TYPE {
            if !compatible((cast(**Type_Info)lp).*,(cast(**Type_Info)rp).*,link) return false;
        } else if x.type.type == .STRING {
            if (cast(*string)lp).* != (cast(*string)rp).* return false;
        } else if x.type.type == .INTEGER || x.type.type == .FLOAT || x.type.type == .ENUM || x.type.type == .BOOL {
            for k: 0..n-1 if lp[k]!=rp[k] return false;
        } else return false;
    }
    return true;
}
