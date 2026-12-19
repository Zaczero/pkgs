// macOS 11+. Compile against the selected SDK without needing a device:
// xcrun --sdk macosx clang -mmacosx-version-min=11.0 -fobjc-arc -Wall -Werror sdk.m -framework Foundation -framework Metal -framework CoreGraphics -framework QuartzCore -o sdk
// ./sdk exercises the property control first, then the GPU (77 if absent).
#import <Metal/Metal.h>
#import <QuartzCore/CAMetalLayer.h>
#include <stdio.h>

_Static_assert(MTLGPUFamilyMac2 == 2002, "GPU family");
_Static_assert(sizeof(NSRange) == 16 && sizeof(MTLSize) == 24, "aggregate layout");
_Static_assert(MTLResourceStorageModeShared == 0 && MTLResourceStorageModeManaged == 16 &&
               MTLResourceStorageModePrivate == 32, "storage options");
_Static_assert(MTLCommandBufferStatusCompleted == 4 && MTLCommandBufferStatusError == 5, "status");
_Static_assert(MTLPixelFormatBGRA8Unorm == 80 && MTLPixelFormatBGRA8Unorm_sRGB == 81 &&
               MTLPixelFormatRGBA16Float == 115, "layer formats");

int main(void) {
    @autoreleasepool {
        MTLCompileOptions *options = [MTLCompileOptions new];
        options.preserveInvariance = NO;
        if (!options || options.preserveInvariance) return 1;
        options.preserveInvariance = YES;
        if (!options.preserveInvariance) return 2;
        CAMetalLayer *layer = [CAMetalLayer layer];
        layer.framebufferOnly = NO;
        layer.pixelFormat = MTLPixelFormatRGBA16Float;
        if (!layer || layer.framebufferOnly || layer.pixelFormat != MTLPixelFormatRGBA16Float) return 3;
        layer.drawableSize = CGSizeMake(640, 360);
        CGSize pixels = layer.drawableSize;
        if (pixels.width != 640 || pixels.height != 360) return 11;
        puts("SDK properties passed");
        id<MTLDevice> device = MTLCreateSystemDefaultDevice();
        if (!device) { puts("Metal unavailable: no default device"); return 77; }
        NSError *error = nil;
        if ([device newLibraryWithSource:@"kernel void broken( {" options:nil error:&error] ||
            !error.localizedDescription.length) return 4;
        NSLog(@"Expected compiler diagnostic: %@", error);
        error = nil;
        NSString *source = @"#include <metal_stdlib>\nusing namespace metal;\n"
            @"kernel void add_index(device uint *words [[buffer(0)]], uint i [[thread_position_in_grid]])"
            @"{ words[i] += i + 1u; }";
        id<MTLLibrary> library = [device newLibraryWithSource:source options:nil error:&error];
        if (!library) { NSLog(@"%@", error); return 5; }
        id<MTLFunction> kernel = [library newFunctionWithName:@"add_index"];
        if (!kernel) return 6;
        id<MTLComputePipelineState> pipeline = [device newComputePipelineStateWithFunction:kernel error:&error];
        if (!pipeline) { NSLog(@"%@", error); return 7; }
        id<MTLBuffer> buffer = [device newBufferWithLength:16 options:MTLResourceStorageModeShared];
        uint32_t *words = buffer.contents;
        if (!words) return 8;
        for (int i = 0; i < 4; ++i) words[i] = 100;
        id<MTLCommandQueue> queue = [device newCommandQueue];
        id<MTLCommandBuffer> commands = [queue commandBuffer];
        id<MTLBlitCommandEncoder> blit = [commands blitCommandEncoder];
        [blit fillBuffer:buffer range:NSMakeRange(4, 8) value:1];
        [blit endEncoding];
        id<MTLComputeCommandEncoder> encoder = [commands computeCommandEncoder];
        [encoder setComputePipelineState:pipeline];
        [encoder setBuffer:buffer offset:0 atIndex:0];
        if ([device supportsFamily:MTLGPUFamilyMac2]) {
            [encoder dispatchThreads:MTLSizeMake(4, 1, 1) threadsPerThreadgroup:MTLSizeMake(2, 1, 1)];
        } else {
            [encoder dispatchThreadgroups:MTLSizeMake(2, 1, 1) threadsPerThreadgroup:MTLSizeMake(2, 1, 1)];
        }
        [encoder endEncoding];
        [commands commit];
        [commands waitUntilCompleted];
        if (commands.status != MTLCommandBufferStatusCompleted) { NSLog(@"%@", commands.error); return 9; }
        if (words[0] != 101 || words[1] != 0x01010103 || words[2] != 0x01010104 || words[3] != 104) return 10;
        puts("SDK blit and compute readback passed");
        return 0;
    }
}
