Entry :: struct { key: s32; value: s32; }
find :: (entries: [] Entry, key: s32) -> *s32 #no_context {
    for * entries if it.key == key { return *it.value; }
    return null;
}
probe :: () -> s32 #no_context {
    entries := Entry.[.{1, 10}, .{2, 20}];
    value := find(entries, 2);
    value.* += 22;
    if entries[0].value != 10 return -1;
    return entries[1].value;
}
observed :: #run probe();
#assert observed == 42;
main :: () -> s32 #no_context { return probe() - 42; }
