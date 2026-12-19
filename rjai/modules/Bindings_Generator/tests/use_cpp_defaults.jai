#import "Basic";
Math :: #import "Math";
Four :: Math.Vector4;
#load "generated.jai";

// Four supplies the original ordered floats and an associated procedure.
// This must exercise the generated field check with a non-layout row.
#run {
    found := false;
    for type_info(Four).members {
        if it.name == "table_hash_key" && (it.flags & .CONSTANT) != 0 {
            found = it.type != null && it.type.type == .PROCEDURE;
        }
    }
    assert(found);
}

calls: s32;
make_point :: () -> Point {
    calls += 1;
    return .{1, 2};
}

main :: () {
    #assert size_of(Marker) == 1 && align_of(Marker) == 1;
    #assert size_of(AlignedMarker) == 8 && align_of(AlignedMarker) == 8;
    #assert size_of(Frame) == 32 && align_of(Frame) == 8;
    frame: Frame;
    frame.lead = 3;
    frame.tail = 20;
    assert(AlignedMarker.address(*frame.slots[0]) == *frame.slots[0]);
    assert(check_frame(*frame, *frame.marker, *frame.slots[1], .{7}) == 1 && frame.tail == 30);
    tail: MarkerTail;
    items: *Marker = get_items_data(*tail);
    assert(cast(u64) items - cast(u64) *tail == 4);
    assert(edited() == 1);
    assert(by_four() == 1);
    assert(by_value() == 1);
    assert(by_reference(7, make_point()) == 1 && calls == 1);
    assert(by_reference() == 1);
    p: Point = .{1, 2};
    q: Four = .{3, 4, 5, 6};
    assert(by_reference(7, *p, *q, 8) == 1);
    assert(by_reference(7, p, q, 8) == 1);
    assert(by_reference("A") == 65);
    assert(by_reference(p = *p, q = *q) == 1);
    assert(same_object(*p, *p) == 1);
    assert(same_object(*p) == 0);
    assert(by_reference(9) == 0);
    first: Payload = .{5};
    next: Payload = .{9};
    key: Key = 0xfedcba9876543210;
    handle := make_handle(*first, key);
    assert(handle.payload == *first && handle.key == key + 1);
    changed := update_handle(handle, *next);
    assert(changed.payload == *next && changed.key == key + 4);
    assert(handle.payload == *first && handle.key == key + 1);
    assert(read_tag(first) == 7 && read_tag(next) == 9);
    print("C++ default ABI OK\n");
}
