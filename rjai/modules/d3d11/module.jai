// Windows Direct3D 11 texture transfers and compute. Successful interface
// outputs own one reference each; release them with Windows.IUnknown_Release.
#scope_file;
#import "Windows";
#import "dxgi";
d3d11_lib :: #system_library "d3d11";
#scope_export;

D3D11_SDK_VERSION :: 7;
D3D_DRIVER_TYPE :: enum u32 {
    UNKNOWN :: 0; HARDWARE :: 1; REFERENCE :: 2;
    NULL_DRIVER :: 3; SOFTWARE :: 4; WARP :: 5;
}
// Keep the level type local to the API family when importing d3d12 too.
D3D11_FEATURE_LEVEL :: enum u32 {
    LEVEL_9_1 :: 0x9100; LEVEL_9_2 :: 0x9200; LEVEL_9_3 :: 0x9300;
    LEVEL_10_0 :: 0xa000; LEVEL_10_1 :: 0xa100;
    LEVEL_11_0 :: 0xb000; LEVEL_11_1 :: 0xb100;
    LEVEL_12_0 :: 0xc000; LEVEL_12_1 :: 0xc100; LEVEL_12_2 :: 0xc200;
}
D3D11_CREATE_DEVICE_FLAG :: enum_flags u32 {
    NONE :: 0; SINGLETHREADED :: 1; DEBUG :: 2; BGRA_SUPPORT :: 0x20;
}
D3D11_USAGE :: enum u32 { DEFAULT :: 0; IMMUTABLE :: 1; DYNAMIC :: 2; STAGING :: 3; }
D3D11_BIND_FLAG :: enum_flags u32 {
    NONE :: 0; SHADER_RESOURCE :: 8; RENDER_TARGET :: 0x20;
    DEPTH_STENCIL :: 0x40; UNORDERED_ACCESS :: 0x80;
}
D3D11_CPU_ACCESS_FLAG :: enum_flags u32 { NONE :: 0; WRITE :: 0x10000; READ :: 0x20000; }
D3D11_MAP :: enum u32 {
    READ :: 1; WRITE :: 2; READ_WRITE :: 3; WRITE_DISCARD :: 4; WRITE_NO_OVERWRITE :: 5;
}
D3D11_MAP_FLAG :: enum_flags u32 { NONE :: 0; DO_NOT_WAIT :: 0x100000; }

D3D11_TEXTURE2D_DESC :: struct {
    Width, Height, MipLevels, ArraySize: u32;
    Format: DXGI_FORMAT;
    SampleDesc: DXGI_SAMPLE_DESC;
    Usage: D3D11_USAGE;
    BindFlags: D3D11_BIND_FLAG;
    CPUAccessFlags: D3D11_CPU_ACCESS_FLAG;
    MiscFlags: u32;
}
D3D11_SUBRESOURCE_DATA :: struct {
    pSysMem: *void;
    SysMemPitch, SysMemSlicePitch: u32;
}
D3D11_MAPPED_SUBRESOURCE :: struct {
    pData: *void;
    RowPitch, DepthPitch: u32;
}

ID3D11Device        :: struct { using #as Base: IUnknown; }
ID3D11DeviceChild   :: struct { using #as Base: IUnknown; }
ID3D11Resource      :: struct { using #as Base: ID3D11DeviceChild; }
ID3D11Texture2D     :: struct { using #as Base: ID3D11Resource; }
ID3D11DeviceContext :: struct { using #as Base: ID3D11DeviceChild; }

ID3D11ComputeShader       :: struct { using #as Base: ID3D11DeviceChild; }
ID3D11UnorderedAccessView :: struct { using #as Base: ID3D11DeviceChild; }

D3D11CreateDevice :: (adapter: *IDXGIAdapter, driver: D3D_DRIVER_TYPE, software: HMODULE,
    flags: D3D11_CREATE_DEVICE_FLAG, levels: *D3D11_FEATURE_LEVEL, level_count: u32,
    sdk_version: u32, device: **ID3D11Device, selected: *D3D11_FEATURE_LEVEL,
    immediate: **ID3D11DeviceContext) -> HRESULT #foreign d3d11_lib;

// SDK COM table prefixes only. Skipped slots are not callable through these types.
ID3D11Device_VTable :: struct {
    Base: IUnknown_VTable;
    buffer_and_texture1d: [2]*void;
    CreateTexture2D: #type (self: *ID3D11Device, desc: *D3D11_TEXTURE2D_DESC,
        initial: *D3D11_SUBRESOURCE_DATA, texture: **ID3D11Texture2D) -> HRESULT #c_call;
    texture3d_and_shader_resource_view: [2]*void;
    CreateUnorderedAccessView: #type (self: *ID3D11Device, resource: *ID3D11Resource,
        desc: *void, view: **ID3D11UnorderedAccessView) -> HRESULT #c_call;
    render_target_view_through_domain_shader: [9]*void;
    CreateComputeShader: #type (self: *ID3D11Device, bytecode: *void, length: u64,
        linkage: *void, shader: **ID3D11ComputeShader) -> HRESULT #c_call;
}
ID3D11DeviceContext_VTable :: struct {
    Base: IUnknown_VTable;
    child_and_draw: [11]*void;
    Map: #type (self: *ID3D11DeviceContext, resource: *ID3D11Resource, index: u32,
        mode: D3D11_MAP, flags: D3D11_MAP_FLAG, mapped: *D3D11_MAPPED_SUBRESOURCE) -> HRESULT #c_call;
    Unmap: #type (self: *ID3D11DeviceContext, resource: *ID3D11Resource, index: u32) #c_call;
    ia_set_input_layout_through_draw_instanced_indirect: [25]*void;
    Dispatch: #type (self: *ID3D11DeviceContext, x: u32, y: u32, z: u32) #c_call;
    dispatch_indirect_through_copy_region: [5]*void;
    CopyResource: #type (self: *ID3D11DeviceContext, dst: *ID3D11Resource, src: *ID3D11Resource) #c_call;
    update_subresource_through_cs_set_shader_resources: [20]*void;
    CSSetUnorderedAccessViews: #type (self: *ID3D11DeviceContext, start: u32, count: u32,
        views: **ID3D11UnorderedAccessView, initial_counts: *u32) #c_call;
    CSSetShader: #type (self: *ID3D11DeviceContext, shader: *ID3D11ComputeShader,
        instances: **void, count: u32) #c_call;
}

// If supplied, initial points to one entry per mip of each array slice.
// SysMemPitch counts bytes including padding. Data is borrowed for this call.
ID3D11Device_CreateTexture2D :: (self: *ID3D11Device, desc: *D3D11_TEXTURE2D_DESC,
        initial: *D3D11_SUBRESOURCE_DATA, texture: **ID3D11Texture2D) -> HRESULT {
    table := cast(*ID3D11Device_VTable) self.lpVtbl;
    return table.CreateTexture2D(self, desc, initial, texture);
}

// Enqueues a copy between distinct unmapped resources of matching shape,
// compatible formats and identical sample descriptions. Does not wait.
ID3D11DeviceContext_CopyResource :: (self: *ID3D11DeviceContext, dst: *ID3D11Resource, src: *ID3D11Resource) {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    table.CopyResource(self, dst, src);
}

// On success, use the returned byte pitches and Unmap the same subresource
// exactly once. The mapped pointer is borrowed until Unmap.
ID3D11DeviceContext_Map :: (self: *ID3D11DeviceContext, resource: *ID3D11Resource, index: u32,
        mode: D3D11_MAP, flags: D3D11_MAP_FLAG, mapped: *D3D11_MAPPED_SUBRESOURCE) -> HRESULT {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    return table.Map(self, resource, index, mode, flags, mapped);
}
ID3D11DeviceContext_Unmap :: (self: *ID3D11DeviceContext, resource: *ID3D11Resource, index: u32) {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    table.Unmap(self, resource, index);
}

// Pass null for a full typed texture view, or a D3D11_UNORDERED_ACCESS_VIEW_DESC.
ID3D11Device_CreateUnorderedAccessView :: (self: *ID3D11Device, resource: *ID3D11Resource,
        desc: *void, view: **ID3D11UnorderedAccessView) -> HRESULT {
    table := cast(*ID3D11Device_VTable) self.lpVtbl;
    return table.CreateUnorderedAccessView(self, resource, desc, view);
}

// Bytecode is borrowed for length bytes during creation. Optional ID3D11ClassLinkage.
ID3D11Device_CreateComputeShader :: (self: *ID3D11Device, bytecode: *void, length: u64,
        linkage: *void, shader: **ID3D11ComputeShader) -> HRESULT {
    table := cast(*ID3D11Device_VTable) self.lpVtbl;
    return table.CreateComputeShader(self, bytecode, length, linkage, shader);
}

// The context retains bound interfaces until replaced. Pass null and zero for
// the ID3D11ClassInstance array when not using dynamic linkage.
ID3D11DeviceContext_CSSetShader :: (self: *ID3D11DeviceContext, shader: *ID3D11ComputeShader,
        instances: **void, count: u32) {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    table.CSSetShader(self, shader, instances, count);
}

// Arrays cover count slots. Null entries unbind views. Initial counts are
// optional and apply only to append/counter views.
ID3D11DeviceContext_CSSetUnorderedAccessViews :: (self: *ID3D11DeviceContext, start: u32,
        count: u32, views: **ID3D11UnorderedAccessView, initial_counts: *u32) {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    table.CSSetUnorderedAccessViews(self, start, count, views, initial_counts);
}

// Dimensions are thread group counts, not individual thread counts.
ID3D11DeviceContext_Dispatch :: (self: *ID3D11DeviceContext, x: u32, y: u32, z: u32) {
    table := cast(*ID3D11DeviceContext_VTable) self.lpVtbl;
    table.Dispatch(self, x, y, z);
}
