// macOS Metal compute, buffer blits and Core Animation presentation.
#import "Objective_C/Foundation";

// Use an autorelease pool on each calling thread. Create/new results are
// owned (+1): balance each with objc_release. Other object results, including
// NSError out parameters, command buffers and encoders, are borrowed (+0).
// Check the returned object for nil before consulting an error out parameter.
MTLCreateSystemDefaultDevice :: () -> *MTLDevice #foreign metal_framework;

// Optional eager class lookup. No global class cache or required init order.
init_metal :: () -> bool {
    return objc_getClass("MTLCompileOptions") != null && objc_getClass("CAMetalLayer") != null;
}

MTLSize :: struct { width, height, depth: u64; }
MTLSizeMake :: (width: u64, height: u64, depth: u64) -> MTLSize {
    return .{width, height, depth};
}

MTLResourceOptions :: enum_flags u64 {
    MTLResourceStorageModeShared :: 0;
    MTLResourceCPUCacheModeWriteCombined :: 1;
    MTLResourceStorageModeManaged :: 16;
    MTLResourceStorageModePrivate :: 32;
}

MTLCommandBufferStatus :: enum u64 {
    MTLCommandBufferStatusNotEnqueued :: 0;
    MTLCommandBufferStatusEnqueued :: 1;
    MTLCommandBufferStatusCommitted :: 2;
    MTLCommandBufferStatusScheduled :: 3;
    MTLCommandBufferStatusCompleted :: 4;
    MTLCommandBufferStatusError :: 5;
}

MTLGPUFamily :: enum s64 { MTLGPUFamilyMac2 :: 2002; }
MTLDevice :: struct {
    supportsFamily :: (self: *MTLDevice, family: MTLGPUFamily) -> BOOL {
        return supports_family(self, sel_registerName("supportsFamily:"), family);
    }
    newCommandQueue :: (self: *MTLDevice) -> *MTLCommandQueue {
        return cast(*MTLCommandQueue) object_result(self, sel_registerName("newCommandQueue"));
    }
    newLibraryWithSource_options_error :: (self: *MTLDevice, source: *NSString, options: *MTLCompileOptions, error: **NSError) -> *MTLLibrary {
        return compile_library(self, sel_registerName("newLibraryWithSource:options:error:"), source, options, error);
    }
    newComputePipelineStateWithFunction_error :: (self: *MTLDevice, function: *MTLFunction, error: **NSError) -> *MTLComputePipelineState {
        return compile_pipeline(self, sel_registerName("newComputePipelineStateWithFunction:error:"), function, error);
    }
    newBufferWithLength_options :: (self: *MTLDevice, length: u64, options: MTLResourceOptions) -> *MTLBuffer {
        return allocate_buffer(self, sel_registerName("newBufferWithLength:options:"), length, options);
    }
}

MTLCompileOptions :: struct {
    preserveInvariance :: (self: *MTLCompileOptions) -> BOOL {
        return read_bool(self, sel_registerName("preserveInvariance"));
    }
    setPreserveInvariance :: (self: *MTLCompileOptions, enabled: BOOL) {
        write_bool(self, sel_registerName("setPreserveInvariance:"), enabled);
    }
}

MTLLibrary :: struct {
    newFunctionWithName :: (self: *MTLLibrary, name: *NSString) -> *MTLFunction {
        return lookup_function(self, sel_registerName("newFunctionWithName:"), name);
    }
}
MTLFunction :: struct {}
MTLComputePipelineState :: struct {}
MTLBuffer :: struct {
    // Borrowed CPU mapping. With shared storage wait for GPU writes to
    // complete before reading. Private storage has no CPU mapping.
    contents :: (self: *MTLBuffer) -> *void {
        return object_result(self, sel_registerName("contents"));
    }
}

MTLCommandQueue :: struct {
    commandBuffer :: (self: *MTLCommandQueue) -> *MTLCommandBuffer {
        return cast(*MTLCommandBuffer) object_result(self, sel_registerName("commandBuffer"));
    }
}
MTLCommandBuffer :: struct {
    computeCommandEncoder :: (self: *MTLCommandBuffer) -> *MTLComputeCommandEncoder {
        return cast(*MTLComputeCommandEncoder) object_result(self, sel_registerName("computeCommandEncoder"));
    }
    blitCommandEncoder :: (self: *MTLCommandBuffer) -> *MTLBlitCommandEncoder {
        return cast(*MTLBlitCommandEncoder) object_result(self, sel_registerName("blitCommandEncoder"));
    }
    presentDrawable :: (self: *MTLCommandBuffer, drawable: *CAMetalDrawable) {
        write_object(self, sel_registerName("presentDrawable:"), drawable);
    }
    commit :: (self: *MTLCommandBuffer) {
        action(self, sel_registerName("commit"));
    }
    waitUntilCompleted :: (self: *MTLCommandBuffer) {
        action(self, sel_registerName("waitUntilCompleted"));
    }
    status :: (self: *MTLCommandBuffer) -> MTLCommandBufferStatus {
        return cast(MTLCommandBufferStatus) read_unsigned(self, sel_registerName("status"));
    }
    error :: (self: *MTLCommandBuffer) -> *NSError {
        return cast(*NSError) object_result(self, sel_registerName("error"));
    }
}

MTLCommandEncoder :: struct {
    endEncoding :: (self: *MTLCommandEncoder) {
        action(self, sel_registerName("endEncoding"));
    }
}
MTLBlitCommandEncoder :: struct {
    // Byte range within the buffer; value is repeated for each byte.
    fillBuffer_range_value :: (self: *MTLBlitCommandEncoder, buffer: *MTLBuffer, range: NSRange, value: u8) {
        fill(self, sel_registerName("fillBuffer:range:value:"), buffer, range, value);
    }
}
MTLComputeCommandEncoder :: struct {
    setComputePipelineState :: (self: *MTLComputeCommandEncoder, pipeline: *MTLComputePipelineState) {
        write_object(self, sel_registerName("setComputePipelineState:"), pipeline);
    }
    setBuffer_offset_atIndex :: (self: *MTLComputeCommandEncoder, buffer: *MTLBuffer, offset: u64, index: u64) {
        bind_buffer(self, sel_registerName("setBuffer:offset:atIndex:"), buffer, offset, index);
    }
    // Requires a GPU supporting nonuniform threadgroups.
    dispatchThreads_threadsPerThreadgroup :: (self: *MTLComputeCommandEncoder, grid: MTLSize, group: MTLSize) {
        dispatch(self, sel_registerName("dispatchThreads:threadsPerThreadgroup:"), grid, group);
    }
    dispatchThreadgroups_threadsPerThreadgroup :: (self: *MTLComputeCommandEncoder, groups: MTLSize, group: MTLSize) {
        dispatch(self, sel_registerName("dispatchThreadgroups:threadsPerThreadgroup:"), groups, group);
    }
}

MTLPixelFormat :: enum u64 {
    MTLPixelFormatBGRA8Unorm :: 80;
    MTLPixelFormatBGRA8Unorm_sRGB :: 81;
    MTLPixelFormatRGBA16Float :: 115;
}
CAMetalLayer :: struct {
    layer :: () -> *CAMetalLayer {
        return cast(*CAMetalLayer) object_result(objc_getClass("CAMetalLayer"), sel_registerName("layer"));
    }
    device :: (self: *CAMetalLayer) -> *MTLDevice {
        return cast(*MTLDevice) object_result(self, sel_registerName("device"));
    }
    setDevice :: (self: *CAMetalLayer, device: *MTLDevice) {
        write_object(self, sel_registerName("setDevice:"), device);
    }
    pixelFormat :: (self: *CAMetalLayer) -> MTLPixelFormat {
        return cast(MTLPixelFormat) read_unsigned(self, sel_registerName("pixelFormat"));
    }
    setPixelFormat :: (self: *CAMetalLayer, format: MTLPixelFormat) {
        write_unsigned(self, sel_registerName("setPixelFormat:"), cast(u64) format);
    }
    framebufferOnly :: (self: *CAMetalLayer) -> BOOL {
        return read_bool(self, sel_registerName("framebufferOnly"));
    }
    setFramebufferOnly :: (self: *CAMetalLayer, enabled: BOOL) {
        write_bool(self, sel_registerName("setFramebufferOnly:"), enabled);
    }
    // Texture dimensions in pixels, not AppKit points.
    drawableSize :: (self: *CAMetalLayer) -> CGSize {
        return read_size(self, sel_registerName("drawableSize"));
    }
    setDrawableSize :: (self: *CAMetalLayer, pixels: CGSize) #no_context {
        write_size(self, sel_registerName("setDrawableSize:"), pixels);
    }
    nextDrawable :: (self: *CAMetalLayer) -> *CAMetalDrawable {
        return cast(*CAMetalDrawable) object_result(self, sel_registerName("nextDrawable"));
    }
}
CAMetalDrawable :: struct {
    texture :: (self: *CAMetalDrawable) -> *MTLTexture {
        return cast(*MTLTexture) object_result(self, sel_registerName("texture"));
    }
}
MTLTexture :: struct {}

#scope_file;
#import "Objective_C";
metal_framework :: #library,system,link_always "Metal.framework";
graphics_framework :: #library,system,link_always "CoreGraphics.framework";
quartz_framework :: #library,system,link_always "QuartzCore.framework";

// Fixed prototypes are essential for by-value NSRange and MTLSize arguments.
object_result :: (receiver: id, command: Selector) -> id #foreign objc "objc_msgSend";
write_object :: (receiver: id, command: Selector, value: id) #foreign objc "objc_msgSend";
// Two doubles return in registers even on Intel; no stret here.
read_size :: (receiver: id, command: Selector) -> CGSize #foreign objc "objc_msgSend";
write_size :: (receiver: id, command: Selector, pixels: CGSize) #foreign objc "objc_msgSend";
read_unsigned :: (receiver: id, command: Selector) -> u64 #foreign objc "objc_msgSend";
write_unsigned :: (receiver: id, command: Selector, value: u64) #foreign objc "objc_msgSend";
read_bool :: (receiver: id, command: Selector) -> BOOL #foreign objc "objc_msgSend";
write_bool :: (receiver: id, command: Selector, value: BOOL) #foreign objc "objc_msgSend";
action :: (receiver: id, command: Selector) #foreign objc "objc_msgSend";
compile_library :: (receiver: id, command: Selector, source: *NSString, options: *MTLCompileOptions, error: **NSError) -> *MTLLibrary #foreign objc "objc_msgSend";
compile_pipeline :: (receiver: id, command: Selector, function: *MTLFunction, error: **NSError) -> *MTLComputePipelineState #foreign objc "objc_msgSend";
allocate_buffer :: (receiver: id, command: Selector, length: u64, options: MTLResourceOptions) -> *MTLBuffer #foreign objc "objc_msgSend";
lookup_function :: (receiver: id, command: Selector, name: *NSString) -> *MTLFunction #foreign objc "objc_msgSend";
fill :: (receiver: id, command: Selector, buffer: *MTLBuffer, range: NSRange, value: u8) #foreign objc "objc_msgSend";
bind_buffer :: (receiver: id, command: Selector, buffer: *MTLBuffer, offset: u64, index: u64) #foreign objc "objc_msgSend";
dispatch :: (receiver: id, command: Selector, dimensions: MTLSize, group: MTLSize) #foreign objc "objc_msgSend";
supports_family :: (receiver: id, command: Selector, family: MTLGPUFamily) -> BOOL #foreign objc "objc_msgSend";
