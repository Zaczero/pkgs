// Windows Direct3D 12: command submission and buffer transfer.
// Successful COM outputs transfer one reference. Keep submitted resources,
// allocator and queue alive until fence completion. Map does not synchronize.
#module_parameters()(INCLUDE_DEBUG_BINDINGS := false);
#scope_file
#import "Windows";
#import "dxgi";
d3d12_lib :: #system_library "d3d12";
#scope_export

D3D_FEATURE_LEVEL :: enum u32 {
    LEVEL_11_0 :: 0xb000;
    LEVEL_11_1 :: 0xb100;
    LEVEL_12_0 :: 0xc000;
    LEVEL_12_1 :: 0xc100;
    LEVEL_12_2 :: 0xc200;
}
D3D12CreateDevice :: (adapter: *IUnknown, minimum: D3D_FEATURE_LEVEL, iid: *GUID, device: **void) -> HRESULT #foreign d3d12_lib;

D3D12_COMMAND_LIST_TYPE :: enum s32 { DIRECT :: 0; BUNDLE :: 1; COMPUTE :: 2; COPY :: 3; }
D3D12_COMMAND_QUEUE_FLAGS :: enum_flags u32 { NONE :: 0; DISABLE_GPU_TIMEOUT :: 1; }
D3D12_COMMAND_QUEUE_DESC :: struct {
    Type: D3D12_COMMAND_LIST_TYPE;
    Priority: s32;
    Flags: D3D12_COMMAND_QUEUE_FLAGS;
    NodeMask: u32;
}
D3D12_FENCE_FLAGS :: enum_flags u32 { NONE :: 0; SHARED :: 1; SHARED_CROSS_ADAPTER :: 2; NON_MONITORED :: 4; }
D3D12_HEAP_TYPE :: enum u32 { DEFAULT :: 1; UPLOAD :: 2; READBACK :: 3; CUSTOM :: 4; }
D3D12_CPU_PAGE_PROPERTY :: enum u32 { UNKNOWN :: 0; NOT_AVAILABLE :: 1; WRITE_COMBINE :: 2; WRITE_BACK :: 3; }
D3D12_MEMORY_POOL :: enum u32 { UNKNOWN :: 0; L0 :: 1; L1 :: 2; }
D3D12_HEAP_PROPERTIES :: struct {
    Type: D3D12_HEAP_TYPE;
    CPUPageProperty: D3D12_CPU_PAGE_PROPERTY;
    MemoryPoolPreference: D3D12_MEMORY_POOL;
    CreationNodeMask, VisibleNodeMask: u32;
}
D3D12_HEAP_FLAGS :: enum_flags u32 { NONE :: 0; SHARED :: 1; ALLOW_ONLY_BUFFERS :: 0xc0; }
D3D12_RESOURCE_DIMENSION :: enum u32 { UNKNOWN :: 0; BUFFER :: 1; TEXTURE1D :: 2; TEXTURE2D :: 3; TEXTURE3D :: 4; }
D3D12_TEXTURE_LAYOUT :: enum u32 { UNKNOWN :: 0; ROW_MAJOR :: 1; }
D3D12_RESOURCE_FLAGS :: enum_flags u32 { NONE :: 0; ALLOW_UNORDERED_ACCESS :: 4; DENY_SHADER_RESOURCE :: 8; }
D3D12_RESOURCE_STATES :: enum_flags u32 {
    COMMON :: 0;
    COPY_DEST :: 0x400;
    COPY_SOURCE :: 0x800;
    GENERIC_READ :: 0xac3;
}
D3D12_RESOURCE_DESC :: struct {
    Dimension: D3D12_RESOURCE_DIMENSION;
    Alignment, Width: u64;
    Height: u32;
    DepthOrArraySize, MipLevels: u16;
    Format: DXGI_FORMAT;
    SampleDesc: DXGI_SAMPLE_DESC;
    Layout: D3D12_TEXTURE_LAYOUT;
    Flags: D3D12_RESOURCE_FLAGS;
}
D3D12_RANGE :: struct { Begin, End: u64; }
D3D12_DEPTH_STENCIL_VALUE :: struct { Depth: float32; Stencil: u8; }
D3D12_CLEAR_VALUE :: struct {
    Format: DXGI_FORMAT;
    Color: [4] float32;
    #overlay(Color) DepthStencil: D3D12_DEPTH_STENCIL_VALUE = ---;
}

// Only the prefix through the last bound method is described. Gaps
// represent inherited or omitted slots, never callable placeholders.
ID3D12PipelineState :: struct { using #as Base: IUnknown; }
ID3D12CommandList :: struct { using #as Base: IUnknown; }
ID3D12CommandList_UUID :: "7116d91c-e7e4-47ce-b8c6-ec8168f437e5";

ID3D12Device_UUID :: "189819f1-1db6-4b57-be54-1821339b85f7";
ID3D12Device :: struct { using #as Base: IUnknown; }
ID3D12Device_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_7: [5] *void;
    CreateCommandQueue: #type (self: *ID3D12Device, desc: *D3D12_COMMAND_QUEUE_DESC, iid: *GUID, result: **void) -> HRESULT #c_call;
    CreateCommandAllocator: #type (self: *ID3D12Device, kind: D3D12_COMMAND_LIST_TYPE, iid: *GUID, result: **void) -> HRESULT #c_call;
    slots_10_to_11: [2] *void;
    CreateCommandList: #type (self: *ID3D12Device, node: u32, kind: D3D12_COMMAND_LIST_TYPE, allocator: *ID3D12CommandAllocator, initial: *ID3D12PipelineState, iid: *GUID, result: **void) -> HRESULT #c_call;
    slots_13_to_26: [14] *void;
    CreateCommittedResource: #type (self: *ID3D12Device, heap: *D3D12_HEAP_PROPERTIES, flags: D3D12_HEAP_FLAGS, desc: *D3D12_RESOURCE_DESC, state: D3D12_RESOURCE_STATES, clear: *D3D12_CLEAR_VALUE, iid: *GUID, result: **void) -> HRESULT #c_call;
    slots_28_to_35: [8] *void;
    CreateFence: #type (self: *ID3D12Device, initial: u64, flags: D3D12_FENCE_FLAGS, iid: *GUID, result: **void) -> HRESULT #c_call;
    GetDeviceRemovedReason: #type (self: *ID3D12Device) -> HRESULT #c_call;
}
ID3D12Device_CreateCommandQueue :: (self: *ID3D12Device, desc: *D3D12_COMMAND_QUEUE_DESC, iid: *GUID, result: **void) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.CreateCommandQueue(self, desc, iid, result);
}
ID3D12Device_CreateCommandAllocator :: (self: *ID3D12Device, kind: D3D12_COMMAND_LIST_TYPE, iid: *GUID, result: **void) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.CreateCommandAllocator(self, kind, iid, result);
}
ID3D12Device_CreateCommandList :: (self: *ID3D12Device, node: u32, kind: D3D12_COMMAND_LIST_TYPE, allocator: *ID3D12CommandAllocator, initial: *ID3D12PipelineState, iid: *GUID, result: **void) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.CreateCommandList(self, node, kind, allocator, initial, iid, result);
}
ID3D12Device_CreateCommittedResource :: (self: *ID3D12Device, heap: *D3D12_HEAP_PROPERTIES, flags: D3D12_HEAP_FLAGS, desc: *D3D12_RESOURCE_DESC, state: D3D12_RESOURCE_STATES, clear: *D3D12_CLEAR_VALUE, iid: *GUID, result: **void) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.CreateCommittedResource(self, heap, flags, desc, state, clear, iid, result);
}
ID3D12Device_CreateFence :: (self: *ID3D12Device, initial: u64, flags: D3D12_FENCE_FLAGS, iid: *GUID, result: **void) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.CreateFence(self, initial, flags, iid, result);
}
ID3D12Device_GetDeviceRemovedReason :: (self: *ID3D12Device) -> HRESULT {
    table := cast(*ID3D12Device_VTable) self.lpVtbl;
    return table.GetDeviceRemovedReason(self);
}

ID3D12CommandAllocator_UUID :: "6102dee4-af59-4b09-b999-b44d73f09b24";
ID3D12CommandAllocator :: struct { using #as Base: IUnknown; }
ID3D12CommandAllocator_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_7: [5] *void;
    Reset: #type (self: *ID3D12CommandAllocator) -> HRESULT #c_call;
}
ID3D12CommandAllocator_Reset :: (self: *ID3D12CommandAllocator) -> HRESULT {
    table := cast(*ID3D12CommandAllocator_VTable) self.lpVtbl;
    return table.Reset(self);
}

ID3D12GraphicsCommandList_UUID :: "5b160d0f-ac1b-4185-8ba8-b3ae42a5a455";
ID3D12GraphicsCommandList :: struct { using #as Base: ID3D12CommandList; }
ID3D12GraphicsCommandList_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_8: [6] *void;
    Close: #type (self: *ID3D12GraphicsCommandList) -> HRESULT #c_call;
    Reset: #type (self: *ID3D12GraphicsCommandList, allocator: *ID3D12CommandAllocator, initial: *ID3D12PipelineState) -> HRESULT #c_call;
    slots_11_to_14: [4] *void;
    CopyBufferRegion: #type (self: *ID3D12GraphicsCommandList, dst: *ID3D12Resource, dst_offset: u64, src: *ID3D12Resource, src_offset: u64, bytes: u64) #c_call;
}
ID3D12GraphicsCommandList_Close :: (self: *ID3D12GraphicsCommandList) -> HRESULT {
    table := cast(*ID3D12GraphicsCommandList_VTable) self.lpVtbl;
    return table.Close(self);
}
ID3D12GraphicsCommandList_Reset :: (self: *ID3D12GraphicsCommandList, allocator: *ID3D12CommandAllocator, initial: *ID3D12PipelineState) -> HRESULT {
    table := cast(*ID3D12GraphicsCommandList_VTable) self.lpVtbl;
    return table.Reset(self, allocator, initial);
}
ID3D12GraphicsCommandList_CopyBufferRegion :: (self: *ID3D12GraphicsCommandList, dst: *ID3D12Resource, dst_offset: u64, src: *ID3D12Resource, src_offset: u64, bytes: u64) {
    table := cast(*ID3D12GraphicsCommandList_VTable) self.lpVtbl;
    table.CopyBufferRegion(self, dst, dst_offset, src, src_offset, bytes);
}

ID3D12Resource_UUID :: "696442be-a72e-4059-bc79-5b5c98040fad";
ID3D12Resource :: struct { using #as Base: IUnknown; }
ID3D12Resource_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_7: [5] *void;
    Map: #type (self: *ID3D12Resource, subresource: u32, reads: *D3D12_RANGE, data: **void) -> HRESULT #c_call;
    Unmap: #type (self: *ID3D12Resource, subresource: u32, writes: *D3D12_RANGE) #c_call;
}
ID3D12Resource_Map :: (self: *ID3D12Resource, subresource: u32, reads: *D3D12_RANGE, data: **void) -> HRESULT {
    table := cast(*ID3D12Resource_VTable) self.lpVtbl;
    return table.Map(self, subresource, reads, data);
}
ID3D12Resource_Unmap :: (self: *ID3D12Resource, subresource: u32, writes: *D3D12_RANGE) {
    table := cast(*ID3D12Resource_VTable) self.lpVtbl;
    table.Unmap(self, subresource, writes);
}

ID3D12CommandQueue_UUID :: "0ec870a6-5d7e-4c22-8cfc-5baae07616ed";
ID3D12CommandQueue :: struct { using #as Base: IUnknown; }
ID3D12CommandQueue_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_9: [7] *void;
    ExecuteCommandLists: #type (self: *ID3D12CommandQueue, count: u32, lists: **ID3D12CommandList) #c_call;
    slots_11_to_13: [3] *void;
    Signal: #type (self: *ID3D12CommandQueue, fence: *ID3D12Fence, value: u64) -> HRESULT #c_call;
    Wait: #type (self: *ID3D12CommandQueue, fence: *ID3D12Fence, value: u64) -> HRESULT #c_call;
}
ID3D12CommandQueue_ExecuteCommandLists :: (self: *ID3D12CommandQueue, count: u32, lists: **ID3D12CommandList) {
    table := cast(*ID3D12CommandQueue_VTable) self.lpVtbl;
    table.ExecuteCommandLists(self, count, lists);
}
ID3D12CommandQueue_Signal :: (self: *ID3D12CommandQueue, fence: *ID3D12Fence, value: u64) -> HRESULT {
    table := cast(*ID3D12CommandQueue_VTable) self.lpVtbl;
    return table.Signal(self, fence, value);
}
ID3D12CommandQueue_Wait :: (self: *ID3D12CommandQueue, fence: *ID3D12Fence, value: u64) -> HRESULT {
    table := cast(*ID3D12CommandQueue_VTable) self.lpVtbl;
    return table.Wait(self, fence, value);
}

// GetCompletedValue returns UINT64_MAX on device removal, not completion.

ID3D12Fence_UUID :: "0a753dcf-c4d8-4b91-adf6-be5a60d95a76";
ID3D12Fence :: struct { using #as Base: IUnknown; }
ID3D12Fence_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_7: [5] *void;
    GetCompletedValue: #type (self: *ID3D12Fence) -> u64 #c_call;
    SetEventOnCompletion: #type (self: *ID3D12Fence, value: u64, event: HANDLE) -> HRESULT #c_call;
    Signal: #type (self: *ID3D12Fence, value: u64) -> HRESULT #c_call;
}
ID3D12Fence_GetCompletedValue :: (self: *ID3D12Fence) -> u64 {
    table := cast(*ID3D12Fence_VTable) self.lpVtbl;
    return table.GetCompletedValue(self);
}
ID3D12Fence_SetEventOnCompletion :: (self: *ID3D12Fence, value: u64, event: HANDLE) -> HRESULT {
    table := cast(*ID3D12Fence_VTable) self.lpVtbl;
    return table.SetEventOnCompletion(self, value, event);
}
ID3D12Fence_Signal :: (self: *ID3D12Fence, value: u64) -> HRESULT {
    table := cast(*ID3D12Fence_VTable) self.lpVtbl;
    return table.Signal(self, value);
}

#if INCLUDE_DEBUG_BINDINGS {
    // Configure the debug layer before creating any devices.
    D3D12GetDebugInterface :: (iid: *GUID, result: **void) -> HRESULT #foreign d3d12_lib;

    ID3D12Debug_UUID :: "344488b7-6846-474b-b989-f027448245e0";
    ID3D12Debug :: struct { using #as Base: IUnknown; }
    ID3D12Debug_VTable :: struct {
        Base: IUnknown_VTable;
        EnableDebugLayer: #type (self: *ID3D12Debug) #c_call;
    }
    ID3D12Debug_EnableDebugLayer :: (self: *ID3D12Debug) {
        table := cast(*ID3D12Debug_VTable) self.lpVtbl;
        table.EnableDebugLayer(self);
    }

    ID3D12Debug1_UUID :: "affaa4ca-63fe-4d8e-b8ad-159000af4304";
    ID3D12Debug1 :: struct { using #as Base: IUnknown; }
    ID3D12Debug1_VTable :: struct {
        Base: IUnknown_VTable;
        EnableDebugLayer: #type (self: *ID3D12Debug1) #c_call;
        SetEnableGPUBasedValidation: #type (self: *ID3D12Debug1, enable: BOOL) #c_call;
        SetEnableSynchronizedCommandQueueValidation: #type (self: *ID3D12Debug1, enable: BOOL) #c_call;
    }
    ID3D12Debug1_EnableDebugLayer :: (self: *ID3D12Debug1) {
        table := cast(*ID3D12Debug1_VTable) self.lpVtbl;
        table.EnableDebugLayer(self);
    }
    ID3D12Debug1_SetEnableGPUBasedValidation :: (self: *ID3D12Debug1, enable: BOOL) {
        table := cast(*ID3D12Debug1_VTable) self.lpVtbl;
        table.SetEnableGPUBasedValidation(self, enable);
    }
    ID3D12Debug1_SetEnableSynchronizedCommandQueueValidation :: (self: *ID3D12Debug1, enable: BOOL) {
        table := cast(*ID3D12Debug1_VTable) self.lpVtbl;
        table.SetEnableSynchronizedCommandQueueValidation(self, enable);
    }
}
