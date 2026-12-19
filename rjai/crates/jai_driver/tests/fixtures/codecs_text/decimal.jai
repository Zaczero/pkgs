#import "Basic";
#import "String";
S :: #import "String";
check :: (input: string, bits: u64) -> bool {
    n, ok := S.string_to_float64_strict(input);
    return ok && (cast(*u64) *n).* == bits;
}
probe :: () -> s32 {
    if !check("1.7976931348623157e308", 0x7fefffffffffffff) return 1;
    if !check("4.9406564584124654e-324", 1) || !check("-1e-999999", 0x8000000000000000) return 2;
    if !check("1.00000000000000011102230246251565404236316680908203125", 0x3ff0000000000000) return 3;
    if !check("1.00000000000000033306690738754696212708950042724609375", 0x3ff0000000000002) return 4;
    buf: [810]u8; buf[0] = 49;
    for i: 1..309 buf[i] = 48;
    for c,i: "e-309" buf[310+i] = c;
    if !check(.{315,buf.data}, 0x3ff0000000000000) return 5;
    tie :: "1.00000000000000011102230246251565404236316680908203125";
    for c,i: tie buf[i] = c;
    for i: tie.count..808 buf[i] = 48;
    buf[809] = 49;
    if !check(.{810,buf.data}, 0x3ff0000000000001) return 6;
    _, ok := S.string_to_float64_strict("1.7976931348623159e308"); if ok return 7;
    s := " 1.25e+"; n, parsed := S.parse_float(*s);
    if !parsed || n != 1.25 || s != "e+" return 8;
    _, ok = S.string_to_float64_strict(" 1.25"); if ok return 9;
    _, ok = S.string_to_float64_strict("1.25!"); if ok return 10;
    // Ignoring the suffix does not select a different parser or width.
    two, two_ok := string_to_float("1.25");
    #assert type_of(two) == float32;
    if !two_ok || two != 1.25 return 11;
    three, three_ok, rest := string_to_float("1.25!");
    if !three_ok || three != two || rest != "!" return 12;
    return 0;
}
CHECK :: #run probe(); #assert CHECK == 0;
main :: () -> s32 { return probe(); }
