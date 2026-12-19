// A native pointer into a builder's inline bytes exposes the whole allocation
// at compile time, losing the Jai procedure identity of its captured allocator.
// Pass only byte storage to the synchronous stream or descriptor writer.
#scope_file
#import "Basic";

#scope_module
write_builder_block_compile_time :: (
    output: $Sink, data: *u8, count: s64, write_bytes: #type (Sink, *void, s64) -> bool,
) -> bool {
    if count < 0 return false;
    chunk: [16384] u8 = ---;
    offset: s64;
    while offset < count {
        step := count - offset;
        if step > chunk.count step = chunk.count;
        memcpy(chunk.data, data + offset, step);
        if !write_bytes(output, chunk.data, step) return false;
        offset += step;
    }
    return true;
}
