// Custody of text allocated for the public declaration graph. The text belongs
// to the caller's allocator; this index only owns the private extent records.

#scope_module

Graph_String_Custody :: struct {
    allocation: string;
    left, right: *Graph_String_Custody;
    height := 1;
}

// A visitor can replace a string with a slice of an earlier graph allocation.
// Find its predecessor by address, without reading the view's untrusted bytes.
find_graph_string_custody :: (
    generation: *Generator_State,
    value: string,
) -> *Graph_String_Custody, bool {
    if !generation.success return null, false;
    if value.count < 0 {
        report_error(generation, "Bindings_Generator: graph text has a negative string length.");
        return null, false;
    }
    if !value.data {
        if value.count > 0 {
            report_error(generation, "Bindings_Generator: graph text has a nonzero length and no data.");
            return null, false;
        }
        return null, true;
    }
    address := cast(u64) value.data;
    candidate: *Graph_String_Custody;
    node := generation.graph_text_custody;
    while node {
        base := cast(u64) node.allocation.data;
        if address < base {
            node = node.left;
        } else {
            candidate = node;
            if address == base break;
            node = node.right;
        }
    }
    if !candidate return null, true;
    offset := address - cast(u64) candidate.allocation.data;
    length := cast(u64) candidate.allocation.count;
    if offset > length || (offset == length && value.count > 0) return null, true;
    if cast(u64) value.count > length - offset {
        report_error(generation, "Bindings_Generator: graph text view extends beyond its owned string allocation.");
        return null, false;
    }
    return candidate, true;
}

// The caller passes a fresh, nonempty allocation, not an arbitrary view.
// Distinct allocator-owned extents do not overlap. Only text exposed to a
// later visitor needs to be indexed, not terminal output replacements.
retain_new_graph_string :: (generation: *Generator_State, value: string) -> bool {
    if !value.data return true;
    node := New(Graph_String_Custody, allocator = generation.allocator);
    if !node {
        report_error(generation, "Bindings_Generator: could not retain callback text custody.");
        return false;
    }
    node.allocation = value;
    generation.graph_text_custody = insert_graph_string(generation.graph_text_custody, node);
    return true;
}

custody_height :: (node: *Graph_String_Custody) -> s64 {
    return ifx node then node.height else 0;
}

update_custody_height :: (node: *Graph_String_Custody) {
    left := custody_height(node.left);
    right := custody_height(node.right);
    node.height = 1 + (ifx left > right then left else right);
}

rotate_graph_strings_left :: (root: *Graph_String_Custody) -> *Graph_String_Custody {
    next := root.right;
    root.right = next.left;
    next.left = root;
    update_custody_height(root);
    update_custody_height(next);
    return next;
}

rotate_graph_strings_right :: (root: *Graph_String_Custody) -> *Graph_String_Custody {
    next := root.left;
    root.left = next.right;
    next.right = root;
    update_custody_height(root);
    update_custody_height(next);
    return next;
}

insert_graph_string :: (root: *Graph_String_Custody, added: *Graph_String_Custody) -> *Graph_String_Custody {
    if !root return added;
    if cast(u64) added.allocation.data < cast(u64) root.allocation.data {
        root.left = insert_graph_string(root.left, added);
        if custody_height(root.left) > custody_height(root.right) + 1 {
            if custody_height(root.left.right) > custody_height(root.left.left)
                root.left = rotate_graph_strings_left(root.left);
            return rotate_graph_strings_right(root);
        }
    } else {
        root.right = insert_graph_string(root.right, added);
        if custody_height(root.right) > custody_height(root.left) + 1 {
            if custody_height(root.right.left) > custody_height(root.right.right)
                root.right = rotate_graph_strings_right(root.right);
            return rotate_graph_strings_left(root);
        }
    }
    update_custody_height(root);
    return root;
}

release_graph_string_index :: (node: *Graph_String_Custody, allocator: Allocator) {
    if !node return;
    release_graph_string_index(node.left, allocator);
    release_graph_string_index(node.right, allocator);
    free(node, allocator);
}

// Incremental acquisition requires both a complete observation and a
// current path to the changed declaration. An observed type or expression
// edge may have been replaced during an earlier callback.
Callback_Text_Observation :: struct {
    scope: u64;
    direct_path: bool;
    roots: Address_Map;
}

end_callback_text_observation :: (observation: *Callback_Text_Observation) {
    if !observation.scope return;
    basic_end_observation(observation.scope);
    observation.scope = 0;
    if observation.roots.count dispose_address_map(*observation.roots);
}

// A complete poll proves observe_members has seen no changes to the root
// array or its elements. Index them only on the first cross-declaration
// edit in this scope. Never dereference a tag: it can name a detached node.
observed_callback_root :: (
    generation: *Generator_State,
    observation: *Callback_Text_Observation,
    tag: u64,
) -> *Declaration {
    roots := *observation.roots;
    if !roots.count {
        roots.allocator = generation.allocator;
        for generation.generator.global_scope.members {
            if it && !map_set(roots, it, it) return null;
        }
    }
    root := map_find(roots, cast(*void) tag);
    return cast(*Declaration) root;
}

freeze_visitor_text :: (
    generation: *Generator_State,
    observation: *Callback_Text_Observation,
    current: *Declaration,
) -> bool {
    // A replacement allocator or debugger hook can itself edit a saved
    // node during acquisition. Preserve the full traversal and allocation
    // order when refreshing a branch would invoke user code.
    if MEMORY_DEBUGGER_ENABLED || generation.allocator.proc != default_allocator_proc
        || generation.allocator.data != null return freeze_callback_literal_text(generation);

    if observation.scope {
        tag, complete := basic_poll_observation(observation.scope);
        if complete && !tag return true;
        if complete && tag > TYPE_MARKER {
            changed := ifx observation.direct_path && tag == cast(u64) current
                then current else observed_callback_root(generation, observation, tag);
            if changed return freeze_callback_literal_text(generation, scope = observation.scope, branch = changed);
        }
        end_callback_text_observation(observation);
    }
    // Any membership change, unproven path, native handoff or uncertain
    // lifetime requires walking from the *current* roots. A nested
    // visitor may still be iterating a previously captured array.
    observation.direct_path = false;
    observation.scope = basic_begin_observation();
    return freeze_callback_literal_text(generation, scope = observation.scope);
}

// Separate the node roles even for overlapping views of the same address.
// A marker change cannot be repaired by refreshing a declaration's fields.
DECLARATION_MARKER :: 1;
EXPRESSION_MARKER :: 2;
TYPE_MARKER :: 3;

observe_elements :: (scope: u64, data: *$T, count: s64) {
    if count > 0 basic_observe_range(scope, data, cast(u64) count * size_of(T), 0);
}

observe_members :: (scope: u64, members: *[..] *Declaration) {
    basic_observe_range(scope, members, size_of([..] *Declaration), 0);
    observe_elements(scope, members.data, members.count);
}

observe_declaration :: (scope: u64, declaration: *Declaration) {
    // Tag text and outgoing edges together. The visitor follows the type
    // edge of a FUNCTION to its arguments, so it is structural in that case.
    // Flag changes by themselves do not affect text or reachability.
    tag := cast(u64) declaration;
    basic_observe_range(scope, *declaration.name,
        cast(u64) *declaration.type - cast(u64) *declaration.name, tag);
    basic_observe_range(scope, *declaration.type, size_of(*CType),
        ifx declaration.kind == .FUNCTION then 0 else tag);
    basic_observe_range(scope, *declaration.expression,
        cast(u64) *declaration.decl_flags - cast(u64) *declaration.expression, tag);
    basic_observe_range(scope, *declaration.private_jai_type_alias, size_of(string), tag);
}
