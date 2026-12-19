#import "Basic";
#load "generated.jai";

calls: int;
observe :: (data: *u8) -> *u8 #no_context {
    calls += 1;
    return data;
}

main :: () {
    bytes: [4] u8 = .[65, 0, 66, 67];
    text: string;
    text.data = bytes.data;
    text.count = 3;
    marker: s8 = 42;
    assert(byte_range(text, *marker) == 1);
    assert(calls == 1);
    print("String range ABI OK\n");
}
