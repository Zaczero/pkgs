#import "Basic";
#load "module.jai";

main :: () {
    check_balanced_extents();
    generation: Generator_State;
    generation.success = true;
    bytes: [16] u8;
    first: Graph_String_Custody;
    first.allocation = .{8, bytes.data};
    generation.graph_text_custody = insert_graph_string(generation.graph_text_custody, *first);
    adjacent: string = .{8, bytes.data + 8};
    owner, valid := find_graph_string_custody(*generation, adjacent);
    assert(valid && owner == null && generation.success);
    empty_end: string = .{0, bytes.data + 8};
    empty_owner, empty_valid := find_graph_string_custody(*generation, empty_end);
    assert(empty_valid && empty_owner == *first);
    interior: string = .{4, bytes.data + 3};
    interior_owner, interior_valid := find_graph_string_custody(*generation, interior);
    assert(interior_valid && interior_owner == *first);
    oversized: string = .{6, bytes.data + 3};
    _, oversized_valid := find_graph_string_custody(*generation, oversized);
    assert(!oversized_valid && !generation.success);
    print("graph string ranges exclude adjacent starts and reject overrun\n");
}

check_balanced_extents :: () {
    generation: Generator_State;
    bytes: [64] u8;
    extents: [8] Graph_String_Custody;
    // Out-of-order insertion exercises both single and double rotations.
    for i: int.[0, 3, 1, 5, 6, 2, 4, 7] {
        extent := *extents[i];
        extent.allocation = .{8, bytes.data + i * 8};
        generation.graph_text_custody = insert_graph_string(generation.graph_text_custody, extent);
    }
    assert(generation.graph_text_custody.height <= 4);
    for * extents {
        start, start_valid := find_graph_string_custody(*generation, it.allocation);
        assert(start_valid && start == it);
        interior, interior_valid := find_graph_string_custody(*generation, .{3, it.allocation.data + 5});
        assert(interior_valid && interior == it);
    }
}
