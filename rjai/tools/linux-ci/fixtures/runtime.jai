#import "Basic";
#import "Math";

sum :: (values: [] s64) -> s64 {
    result: s64;
    for values result += it;
    return result;
}

main :: () {
    s := "A\0BC";
    assert(s.count == 4 && s.data[1] == 0 && s.data[3] == 67);
    data: [..] s64;
    defer array_free(data);
    for 0..65535 array_add(*data, it * 3);
    assert(data.count == 65536 && data[17] == 51 && data[65535] == 196605);
    prefix: [] s64 = .{count = 4, data = data.data};
    assert(sum(prefix) == 18 && sqrt(cast(float64) data[3]) == 3.0);
    print("runtime memory64 ok\n");
}
