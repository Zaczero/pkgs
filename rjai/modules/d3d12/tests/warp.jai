// No window, physical GPU, or Graphics Tools required. Exit 77 means
// unavailable, never a successful transfer. All other failures exit 1.
#import "Basic";
#import "Windows";
#import "dxgi";
#import "d3d12";

#assert !#exists(ID3D12Debug1);
#assert size_of(D3D12_RESOURCE_DESC) == 56;
#assert size_of(D3D12_HEAP_PROPERTIES) == 20;
#assert size_of(D3D12_COMMAND_QUEUE_DESC) == 16;
#assert size_of(D3D12_CLEAR_VALUE) == 20;
#assert size_of(D3D12_RANGE) == 16;
#assert size_of(ID3D12Device_VTable) == 38 * 8;

clock_lib :: #system_library "kernel32";
GetTickCount64 :: () -> u64 #foreign clock_lib;
Sleep :: (milliseconds: u32) #foreign clock_lib;

failure :: (operation: string, hr: HRESULT) -> s32 {
    print("% HRESULT %\n", operation, hr);
    return 1;
}

make_buffer :: (device: *ID3D12Device, kind: D3D12_HEAP_TYPE, state: D3D12_RESOURCE_STATES, result: **ID3D12Resource) -> HRESULT {
    heap: D3D12_HEAP_PROPERTIES;
    heap.Type = kind;
    heap.CreationNodeMask = 1;
    heap.VisibleNodeMask = 1;
    desc: D3D12_RESOURCE_DESC;
    desc.Dimension = .BUFFER;
    desc.Width = 512;
    desc.Height = 1;
    desc.DepthOrArraySize = 1;
    desc.MipLevels = 1;
    desc.Format = .UNKNOWN;
    desc.SampleDesc.Count = 1;
    desc.Layout = .ROW_MAJOR;
    return ID3D12Device_CreateCommittedResource(device, *heap, .NONE, *desc, state, null, *uid(ID3D12Resource_UUID), xx result);
}

transfer :: () -> s32 {
    factory: *IDXGIFactory4;
    hr := CreateDXGIFactory1(*uid(IDXGIFactory4_UUID), xx *factory);
    if hr < 0 return failure("CreateDXGIFactory1", hr);
    defer IUnknown_Release(factory);
    adapter: *IDXGIAdapter;
    hr = IDXGIFactory4_EnumWarpAdapter(factory, *uid(IDXGIAdapter_UUID), xx *adapter);
    if hr == -2005270526 || hr == -2005270524 {
        print("WARP unavailable: EnumWarpAdapter HRESULT %\n", hr);
        return 77;
    }
    if hr < 0 return failure("EnumWarpAdapter", hr);
    defer IUnknown_Release(adapter);
    device: *ID3D12Device;
    hr = D3D12CreateDevice(adapter, .LEVEL_11_0, *uid(ID3D12Device_UUID), xx *device);
    if hr == -2005270524 {
        print("WARP unavailable: D3D12CreateDevice HRESULT %\n", hr);
        return 77;
    }
    if hr < 0 return failure("D3D12CreateDevice", hr);
    defer IUnknown_Release(device);

    queue: *ID3D12CommandQueue;
    desc: D3D12_COMMAND_QUEUE_DESC;
    desc.Type = .DIRECT;
    hr = ID3D12Device_CreateCommandQueue(device, *desc, *uid(ID3D12CommandQueue_UUID), xx *queue);
    if hr < 0 return failure("CreateCommandQueue", hr);
    defer IUnknown_Release(queue);
    pool: *ID3D12CommandAllocator;
    hr = ID3D12Device_CreateCommandAllocator(device, .DIRECT, *uid(ID3D12CommandAllocator_UUID), xx *pool);
    if hr < 0 return failure("CreateCommandAllocator", hr);
    defer IUnknown_Release(pool);
    list: *ID3D12GraphicsCommandList;
    hr = ID3D12Device_CreateCommandList(device, 0, .DIRECT, pool, null, *uid(ID3D12GraphicsCommandList_UUID), xx *list);
    if hr < 0 return failure("CreateCommandList", hr);
    defer IUnknown_Release(list);
    fence: *ID3D12Fence;
    hr = ID3D12Device_CreateFence(device, 0, .NONE, *uid(ID3D12Fence_UUID), xx *fence);
    if hr < 0 return failure("CreateFence", hr);
    defer IUnknown_Release(fence);
    upload, readback: *ID3D12Resource;
    hr = make_buffer(device, .UPLOAD, .GENERIC_READ, *upload);
    if hr < 0 return failure("create upload", hr);
    defer IUnknown_Release(upload);
    hr = make_buffer(device, .READBACK, .COPY_DEST, *readback);
    if hr < 0 return failure("create readback", hr);
    defer IUnknown_Release(readback);

    SRC :: 16;
    DST :: 64;
    COUNT :: 260;
    empty: D3D12_RANGE;
    reads: D3D12_RANGE = .{DST, DST + COUNT};
    src, dst: *u8;
    hr = ID3D12Resource_Map(upload, 0, *empty, xx *src);
    if hr < 0 return failure("map upload", hr);
    for i: 0..511 src[i] = cast(u8) ((i * 37 + 13) % 251);
    ID3D12Resource_Unmap(upload, 0, null);
    ID3D12GraphicsCommandList_CopyBufferRegion(list, readback, DST, upload, SRC, COUNT);
    hr = ID3D12GraphicsCommandList_Close(list);
    if hr < 0 return failure("Close", hr);
    commands: *ID3D12CommandList = list;
    ID3D12CommandQueue_ExecuteCommandLists(queue, 1, *commands);
    // If submission cannot be drained, terminate this isolated test rather
    // than unwinding and releasing references still borrowed by the queue.
    hr = ID3D12CommandQueue_Signal(queue, fence, 1);
    if hr < 0 {
        print("Signal HRESULT %, GetDeviceRemovedReason %\n", hr, ID3D12Device_GetDeviceRemovedReason(device));
        exit(1);
    }
    start := GetTickCount64();
    while true {
        value := ID3D12Fence_GetCompletedValue(fence);
        if value == 0xffffffffffffffff return failure("device removed", ID3D12Device_GetDeviceRemovedReason(device));
        if value >= 1 break;
        if GetTickCount64() - start >= 10000 {
            print("fence timeout, GetDeviceRemovedReason %\n", ID3D12Device_GetDeviceRemovedReason(device));
            exit(1);
        }
        Sleep(1);
    }
    hr = ID3D12Resource_Map(readback, 0, *reads, xx *dst);
    if hr < 0 return failure("map readback", hr);
    defer ID3D12Resource_Unmap(readback, 0, *empty);
    for i: 0..COUNT-1 {
        expected := cast(u8) (((SRC + i) * 37 + 13) % 251);
        if dst[DST + i] != expected {
            print("readback mismatch at %: expected %, got %\n", i, expected, dst[DST + i]);
            return 1;
        }
    }
    hr = ID3D12Device_GetDeviceRemovedReason(device);
    if hr < 0 return failure("GetDeviceRemovedReason", hr);
    return 0;
}

main :: () {
    status := transfer();
    if status != 0 exit(status);
    print("D3D12 WARP buffer transfer OK\n");
}
