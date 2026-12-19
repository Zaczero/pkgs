// Headless Windows WARP transfer. No debug layer or hardware fallback.
#import "Basic";
#import "Windows";
#import "dxgi";
#import "d3d11";

#assert size_of(D3D11_TEXTURE2D_DESC) == 44;
#assert size_of(D3D11_SUBRESOURCE_DATA) == 16;
#assert size_of(D3D11_MAPPED_SUBRESOURCE) == 16;
#assert size_of(ID3D11Device_VTable) == 19 * 8;
#assert size_of(ID3D11DeviceContext_VTable) == 70 * 8;

failure :: (operation: string, hr: HRESULT) -> s32 {
    print("% HRESULT %\n", operation, hr);
    return 1;
}

transfer :: () -> s32 {
    device: *ID3D11Device;
    immediate: *ID3D11DeviceContext;
    selected: D3D11_FEATURE_LEVEL;
    hr := D3D11CreateDevice(null, .WARP, null, .NONE, null, 0, D3D11_SDK_VERSION,
                            *device, *selected, *immediate);
    if hr != 0 return failure("D3D11CreateDevice", hr);
    defer IUnknown_Release(device);
    defer IUnknown_Release(immediate);
    if cast(u32) selected < 0x9100 return 2;

    desc: D3D11_TEXTURE2D_DESC;
    desc.Width = 3;
    desc.Height = 2;
    desc.MipLevels = 1;
    desc.ArraySize = 1;
    desc.Format = .R8G8B8A8_UNORM;
    desc.SampleDesc.Count = 1;
    desc.Usage = .DEFAULT;
    desc.BindFlags = .SHADER_RESOURCE;

    // Validation only: no output reference. Distinguish S_FALSE from failure.
    hr = ID3D11Device_CreateTexture2D(device, *desc, null, null);
    if hr != 1 return failure("validate", hr);
    invalid := desc;
    invalid.Width = 0;
    hr = ID3D11Device_CreateTexture2D(device, *invalid, null, null);
    if hr != -2147024809 return failure("expected E_INVALIDARG", hr);

    // Three RGBA pixels and a padding word per source row. Verify channels
    // independently below, not by comparing buffers with a shared stride.
    pixels: [8]u32 = .[0x04030201, 0x08070605, 0x0c0b0a09, 0xdeadbeef,
                       0x100f0e0d, 0x14131211, 0x18171615, 0xcafef00d];
    initial: D3D11_SUBRESOURCE_DATA;
    initial.pSysMem = xx *pixels[0];
    initial.SysMemPitch = 16;
    source: *ID3D11Texture2D;
    hr = ID3D11Device_CreateTexture2D(device, *desc, *initial, *source);
    if hr != 0 return failure("upload", hr);
    defer IUnknown_Release(source);

    desc.Usage = .STAGING;
    desc.BindFlags = .NONE;
    desc.CPUAccessFlags = .READ;
    staging: *ID3D11Texture2D;
    hr = ID3D11Device_CreateTexture2D(device, *desc, null, *staging);
    if hr != 0 return failure("staging", hr);
    defer IUnknown_Release(staging);
    ID3D11DeviceContext_CopyResource(immediate, staging, source);

    mapped: D3D11_MAPPED_SUBRESOURCE;
    hr = ID3D11DeviceContext_Map(immediate, staging, 0, .READ, .NONE, *mapped);
    if hr != 0 return failure("Map", hr);
    defer ID3D11DeviceContext_Unmap(immediate, staging, 0);
    if mapped.pData == null || mapped.RowPitch < 12 return 3;
    bytes := cast(*u8) mapped.pData;
    for y: 0..1 {
        row := bytes + y * cast(int) mapped.RowPitch;
        for x: 0..11 {
            if cast(int) row[x] != 1 + y * 12 + x {
                print("Mismatch row % byte %: % (pitch %)\n", y, x, row[x], mapped.RowPitch);
                return 4;
            }
        }
    }
    return 0;
}

main :: () {
    status := transfer();
    if status != 0 exit(status);
    print("D3D11 WARP texture transfer OK\n");
}
