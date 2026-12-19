// Requires a Metal device. Exit 77 means unavailable, not a successful dispatch.
#import "Basic";
#import "Objective_C";
#import "Metal";

#assert size_of(MTLSize) == 24;
#assert size_of(NSRange) == 16;

report :: (error: *NSError) -> bool {
    if !error return false;
    description := NSError.localizedDescription(error);
    if !description return false;
    text := NSString.UTF8String(description);
    if !text || !text[0] return false;
    print("Metal: %\n", to_string(text));
    return true;
}

main :: () -> s32 {
    pool := objc_new(NSAutoreleasePool);
    if !pool return 1;
    defer NSAutoreleasePool.drain(pool);
    device := MTLCreateSystemDefaultDevice();
    if !device {
        print("Metal unavailable: no default device\n");
        return 77;
    }
    defer objc_release(device);
    queue := MTLDevice.newCommandQueue(device);
    if !queue return 2;
    defer objc_release(queue);
    options := objc_new(MTLCompileOptions);
    if !options return 3;
    defer objc_release(options);

    bad := NSString.getTempString("kernel void broken( {");
    if !bad return 4;
    error: *NSError = null;
    unexpected := MTLDevice.newLibraryWithSource_options_error(device, bad, options, *error);
    if unexpected {
        objc_release(unexpected);
        return 5;
    }
    print("Expected compiler diagnostic:\n");
    if !report(error) return 6;

    source := #string MSL
#include <metal_stdlib>
using namespace metal;
kernel void add_index(device uint *words [[buffer(0)]], uint i [[thread_position_in_grid]]) {
    words[i] += i + 1u;
}
MSL;
    text := NSString.getTempString(source);
    if !text return 7;
    error = null;
    library := MTLDevice.newLibraryWithSource_options_error(device, text, options, *error);
    if !library { report(error); return 8; }
    defer objc_release(library);
    name := NSString.getTempString("add_index");
    if !name return 9;
    kernel := MTLLibrary.newFunctionWithName(library, name);
    if !kernel return 10;
    defer objc_release(kernel);
    error = null;
    pipeline := MTLDevice.newComputePipelineStateWithFunction_error(device, kernel, *error);
    if !pipeline { report(error); return 11; }
    defer objc_release(pipeline);

    buffer := MTLDevice.newBufferWithLength_options(device, 16, .MTLResourceStorageModeShared);
    if !buffer return 12;
    defer objc_release(buffer);
    words := cast(*u32) MTLBuffer.contents(buffer);
    if !words return 13;
    for 0..3 words[it] = 100;
    commands := MTLCommandQueue.commandBuffer(queue);
    if !commands return 14;
    blit := MTLCommandBuffer.blitCommandEncoder(commands);
    if !blit return 15;
    MTLBlitCommandEncoder.fillBuffer_range_value(blit, buffer, NSRange.{4, 8}, 1);
    MTLCommandEncoder.endEncoding(cast(*MTLCommandEncoder) blit);
    encoder := MTLCommandBuffer.computeCommandEncoder(commands);
    if !encoder return 16;
    MTLComputeCommandEncoder.setComputePipelineState(encoder, pipeline);
    MTLComputeCommandEncoder.setBuffer_offset_atIndex(encoder, buffer, 0, 0);
    group := MTLSizeMake(2, 1, 1);
    if MTLDevice.supportsFamily(device, .MTLGPUFamilyMac2) != NO {
        MTLComputeCommandEncoder.dispatchThreads_threadsPerThreadgroup(encoder, MTLSizeMake(4, 1, 1), group);
    } else {
        MTLComputeCommandEncoder.dispatchThreadgroups_threadsPerThreadgroup(encoder, MTLSizeMake(2, 1, 1), group);
    }
    MTLCommandEncoder.endEncoding(cast(*MTLCommandEncoder) encoder);
    MTLCommandBuffer.commit(commands);
    MTLCommandBuffer.waitUntilCompleted(commands);
    if MTLCommandBuffer.status(commands) != .MTLCommandBufferStatusCompleted {
        report(MTLCommandBuffer.error(commands));
        return 17;
    }
    expected: [4] u32 = .[101, 0x01010103, 0x01010104, 104];
    for expected {
        if words[it_index] != it {
            print("word %: expected %, got %\n", it_index, it, words[it_index]);
            return 18;
        }
    }
    print("Metal blit and compute readback passed\n");
    return 0;
}
