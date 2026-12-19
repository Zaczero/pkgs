combine :: no_inline (value: int, index: int) -> int {
    return value * 10 + index;
}

main :: () -> s32 {
    cursor := 99;
    total := 0;
    for cursor: 1..4 {
        total += combine(cursor, 0);
        if cursor == 1 cursor = 3;
        total += combine(cursor, 0);
        values := int.[20, 30, 40];
        for < cursor, slot_index: values {
            total += combine(cursor, slot_index);
            slot_index -= 1;
            total += combine(cursor, slot_index);
        }
        total += combine(cursor, 0);
    }
    for 5..5
        total += combine(it, 0);
    total += cursor;
    if total != 2743 return 1;
    names := string.["sun", "moon"];
    for word, idx: names {
        marker := combine(word.count, idx);
        if marker != word.count * 10 + idx return 2;
    }
    return 0;
}
