// Run beside tile.hlsl. No adapter hardware, HWND or debug layer required.
#import "Basic";
#import "Windows";
#import "dxgi";
#import "d3d11";
#import "d3d_compiler";

failure :: (operation: string, hr: HRESULT) -> s32 {
    print("% HRESULT %\n", operation, hr);
    return 1;
}

compute :: () -> s32 {
    code, messages, hr := D3DCompileFromFile("tile.hlsl", .[], null, "stamp", "cs_5_0", 0, 0);
    defer if code IUnknown_Release(code);
    defer if messages IUnknown_Release(messages);
    if messages {
        print("%\n", to_string(ID3D10Blob_GetBufferPointer(messages), cast(int) ID3D10Blob_GetBufferSize(messages)));
    }
    if hr != 0 || !code return failure("D3DCompileFromFile", hr);

    device: *ID3D11Device;
    immediate: *ID3D11DeviceContext;
    level: D3D11_FEATURE_LEVEL = .LEVEL_11_0;
    hr = D3D11CreateDevice(null, .WARP, null, .NONE, *level, 1, D3D11_SDK_VERSION,
                           *device, null, *immediate);
    if hr != 0 return failure("D3D11CreateDevice", hr);
    defer IUnknown_Release(device);
    defer IUnknown_Release(immediate);

    shader: *ID3D11ComputeShader;
    hr = ID3D11Device_CreateComputeShader(device, xx ID3D10Blob_GetBufferPointer(code),
                                         ID3D10Blob_GetBufferSize(code), null, *shader);
    if hr != 0 return failure("CreateComputeShader", hr);
    defer IUnknown_Release(shader);

    desc: D3D11_TEXTURE2D_DESC;
    desc.Width = 8;
    desc.Height = 6;
    desc.MipLevels = 1;
    desc.ArraySize = 1;
    desc.Format = .R32_UINT;
    desc.SampleDesc.Count = 1;
    desc.Usage = .DEFAULT;
    desc.BindFlags = .UNORDERED_ACCESS;
    // Unwritten texels must fail even if WARP reuses an allocation.
    zeros: [48]u32;
    initial: D3D11_SUBRESOURCE_DATA;
    initial.pSysMem = xx *zeros[0];
    initial.SysMemPitch = 32;
    target: *ID3D11Texture2D;
    hr = ID3D11Device_CreateTexture2D(device, *desc, *initial, *target);
    if hr != 0 return failure("target texture", hr);
    defer IUnknown_Release(target);
    view: *ID3D11UnorderedAccessView;
    hr = ID3D11Device_CreateUnorderedAccessView(device, target, null, *view);
    if hr != 0 return failure("CreateUnorderedAccessView", hr);
    defer IUnknown_Release(view);

    desc.Usage = .STAGING;
    desc.BindFlags = .NONE;
    desc.CPUAccessFlags = .READ;
    staging: *ID3D11Texture2D;
    hr = ID3D11Device_CreateTexture2D(device, *desc, null, *staging);
    if hr != 0 return failure("staging texture", hr);
    defer IUnknown_Release(staging);

    ID3D11DeviceContext_CSSetShader(immediate, shader, null, 0);
    ID3D11DeviceContext_CSSetUnorderedAccessViews(immediate, 0, 1, *view, null);
    ID3D11DeviceContext_Dispatch(immediate, 2, 3, 1);
    unbound: *ID3D11UnorderedAccessView;
    ID3D11DeviceContext_CSSetUnorderedAccessViews(immediate, 0, 1, *unbound, null);
    ID3D11DeviceContext_CSSetShader(immediate, null, null, 0);
    ID3D11DeviceContext_CopyResource(immediate, staging, target);

    mapped: D3D11_MAPPED_SUBRESOURCE;
    hr = ID3D11DeviceContext_Map(immediate, staging, 0, .READ, .NONE, *mapped);
    if hr != 0 return failure("Map", hr);
    defer ID3D11DeviceContext_Unmap(immediate, staging, 0);
    if !mapped.pData || mapped.RowPitch < 32 return 2;
    bytes := cast(*u8) mapped.pData;
    for y: 0..5 {
        row := cast(*u32) (bytes + y * cast(int) mapped.RowPitch);
        for x: 0..7 {
            if cast(int) row[x] != 0x13570001 + y * 256 + x {
                print("Unexpected texel (%, %): %\n", x, y, row[x]);
                return 3;
            }
        }
    }
    return 0;
}

main :: () {
    status := compute();
    if status != 0 exit(status);
    print("D3D11 WARP compute: 48 texels OK\n");
}
