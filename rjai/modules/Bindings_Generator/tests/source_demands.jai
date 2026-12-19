#import "Basic";
#load "module.jai";

main :: () {
    loaded, error := load_libclang();
    assert(loaded, "%", error);
    check_source_namespaces(false);
    check_source_namespaces(true);
    generation: Generator_State;
    generation.success = true;
    generation.allocator = context.allocator;
    generation.parse.source_types.allocator = context.allocator;
    generation.parse.source_types.by_qualified_name.allocator = context.allocator;
    defer dispose_name_map(*generation.parse.source_types.by_qualified_name);
    bindings: Current_Bindings;
    seen: Address_Map;
    seen.allocator = context.allocator;
    defer dispose_address_map(*seen);
    demands: [..] *Source_Type_Row;
    demands.allocator = context.allocator;
    defer array_free(demands);
    source: Source_Type_Row;
    source.name = "Demanded";
    source.qualified_name = source.name;
    source.usr = "source:demanded";
    source.kind = .TypedefDecl;
    defer array_free(generation.parse.source_types.rows);
    array_add(*generation.parse.source_types.rows, source);
    row := *generation.parse.source_types.rows[0];
    assert(index_source_type_row(*generation, *generation.parse.source_types, row));
    assert(find_source_demand(*generation, *bindings, source.name, *demands, *seen));
    assert(generation.success && demands.count == 1 && seen.count == 1);
    assert(demands[0] == row);
    assert(find_source_demand(*generation, *bindings, source.name, *demands, *seen));
    assert(generation.success && demands.count == 1 && seen.count == 1);
    assert(find_source_demand(*generation, *bindings, "Absent", *demands, *seen));
    assert(demands.count == 1 && seen.count == 1);
    input_by_name: Name_Map;
    assert(c_input_is_typename(*generation, *input_by_name, *generation.parse.source_types, source.name));
    assert(!c_input_is_typename(*generation, *input_by_name, *generation.parse.source_types, "Absent"));

    // The dependency stack pops the last declaration first. Neither a
    // pointee nor an optional macro can discharge a later storage use.
    generator: Generator;
    generation.generator = *generator;
    defer array_free(generator.global_scope.members);
    generation.parse.by_usr.allocator = context.allocator;
    defer dispose_name_map(*generation.parse.by_usr);
    owner: Typedef;
    owner.kind = .TYPEDEF;
    assert(map_set(*generation.parse.by_usr, source.usr, *owner));
    named: CType;
    named.type_of_typedef = *owner;
    pointer: CType;
    pointer.pointer_to = *named;
    storage: Declaration;
    storage.kind = .DECLARATION;
    storage.type = *named;
    weak: Declaration;
    weak.kind = .DECLARATION;
    weak.type = *pointer;
    check_owner_demand(*generation, false, *weak);
    check_owner_demand(*generation, true, *storage, *weak);

    // Both paths reach the element as OBJECT_STORAGE, with different
    // requiredness. The optional use alone must leave the owner unplaced.
    array: CType;
    array.array_element_type = *named;
    array.array_num_elements = 1;
    weak.kind = .MACRO_DEFINITION;
    weak.type = *array;
    check_owner_demand(*generation, false, *weak);
    check_owner_demand(*generation, true, *storage, *weak);

    // A pointer to a callable alias follows the owner, unlike an object
    // pointer. Closing the alias chain into a cycle must still terminate.
    weak.kind = .DECLARATION;
    weak.type = *pointer;
    signature: Function_Type;
    callable: CType;
    callable.type_of_function = *signature;
    owner.type = *callable;
    check_owner_demand(*generation, true, *weak);
    owner.type = *pointer;
    check_owner_demand(*generation, false, *weak);

    // A signature is walked at selection, not through the global function.
    // An edited parent can independently make an expression an output edge.
    function: Function;
    function.kind = .FUNCTION;
    function.type = *callable;
    signature.return_type = *named;
    check_owner_demand(*generation, false, *function.base);
    parent: Enum;
    parent.kind = .ENUM;
    target: Type_Cast;
    target.kind = .TYPE_CAST;
    target.type_name = source.name;
    function.parent = *parent.base;
    function.expression = cast(*Expression) *target;
    check_owner_demand(*generation, true, *function.base);
    scalar: CType;
    storage.type = *scalar;
    storage.parent = *parent.base;
    storage.expression = function.expression;
    check_owner_demand(*generation, true, *storage);
    print("source demands deduplicated\n");
}

check_owner_demand :: (generation: *Generator_State, required: bool, declarations: ..*Declaration) {
    bindings: Current_Bindings;
    demands: [..] *Source_Type_Row;
    defer array_free(demands);
    members := *generation.generator.global_scope.members;
    members.count = 0;
    for declarations array_add(members, it);
    assert(collect_graph_type_dependencies(generation, *bindings, .[], *demands));
    if required {
        assert(demands.count == 1 && demands[0] == *generation.parse.source_types.rows[0]);
    } else assert(demands.count == 0);
}

check_source_namespaces :: (cxx: bool) {
    generation: Generator_State;
    generation.success = true;
    generation.parse.cxx_input = cxx;
    index: Source_Type_Index;
    index.by_qualified_name.allocator = context.allocator;
    index.by_tag_qualified_name.allocator = context.allocator;
    defer release_source_type_index(*index);
    tag := Source_Type_Row.{qualified_name = "Item", usr = "tag:item", kind = .StructDecl};
    redeclaration := tag;
    alias := Source_Type_Row.{qualified_name = "Item", usr = "typedef:item", kind = .TypedefDecl};
    assert(index_source_type_row(*generation, *index, *tag));
    assert(index_source_type_row(*generation, *index, *redeclaration));
    ordinary := source_type_lookup(*generation, *index, "Item");
    if cxx assert(ordinary.source_owner == *tag);
    else assert(ordinary.status == .ABSENT);

    assert(index_source_type_row(*generation, *index, *alias));
    ordinary = source_type_lookup(*generation, *index, "Item");
    if cxx assert(ordinary.status == .AMBIGUOUS);
    else assert(ordinary.source_owner == *alias);
    assert(source_type_lookup_tag(*generation, *index, "Item").source_owner == *tag);

    other := tag;
    other.usr = "other:item";
    assert(index_source_type_row(*generation, *index, *other));
    assert(index_source_type_row(*generation, *index, *redeclaration));
    assert(source_type_lookup_tag(*generation, *index, "Item").status == .AMBIGUOUS);
    assert(source_type_lookup_tag(*generation, *index, "Missing").status == .ABSENT);
    if !cxx assert(source_type_lookup(*generation, *index, "Item").source_owner == *alias);
}
