#import "Basic";

peer :: #library "libpeer.a";
check_promotions :: (key: s32, tail: ..Any) -> s32 #foreign peer;
check_typed :: (key: s32, tail: ..*u8) -> s32 #foreign peer "check_promotions";
Checker :: #type (key: s32, tail: ..*u8) -> s32 #c_call;

Resolver :: #type (name: *u8) -> *void #c_call;
get_address :: (name: *u8) -> *void #foreign peer "resolve";
get_resolver :: () -> #type (name: *u8) -> *void #c_call #foreign peer "retrieve";
choose :: () -> #type (name: *u8) -> *void #c_call { return get_address; }
choose_typed :: ($f: Resolver) -> Resolver { return #procedure_of_call(f(name = null)); }
check_resolver :: (fn: Resolver) -> s32 #foreign peer;

Quad :: struct { x, y, z, w: float32; }
transform :: (p: Quad) -> Quad #foreign peer;
check_callback :: (fn: #type (p: Quad) -> Quad #c_call) -> s32 #foreign peer;

reverse :: (p: Quad) -> Quad #c_call {
    return .{p.w, p.z, p.y, p.x};
}

check_calls :: (probe: Checker) {
    key: s32 = 41;
    s: s8 = -29;
    u: u8 = 233;
    wide_s: s16 = -30001;
    wide_u: u16 = 60001;
    yes: bool = true;
    fraction: float32 = 2.25;
    text: *u8 = "x";
    assert(check_promotions(key, s, u, wide_s, wide_u, yes, fraction, text) == 1);
    assert(check_typed(key, s, u, wide_s, wide_u, yes, fraction, text) == 1);
    assert(probe(key, s, u, wide_s, wide_u, yes, fraction, text) == 1);
}

main :: () {
    check_calls(check_promotions);

    r := transform(.{1, 2, 4, 8});
    assert(r.x == 9 && r.y == 6 && r.z == 5 && r.w == 4);
    assert(check_callback(reverse) == 1);
    assert(check_resolver(choose()) == 1);
    assert(check_resolver(choose_typed(get_address)) == 1);
    assert(check_resolver(get_resolver()) == 1);
    assert(check_resolver(get_address) == 1);
    assert(check_resolver(#procedure_of_call get_address(null)) == 1);
    print("C ABI ok\n");
}
