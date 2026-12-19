// Interactive Win64 desktop: use the system D3D11 WARP provider to exercise
// the HWND path, independently of any hardware driver or D3D12 bindings.
#import "Windows";
#import "dxgi";
d3d11 :: #system_library "d3d11";
// d3d11.h: device is used only through its IUnknown prefix.
D3D11CreateDevice :: (adapter: *IDXGIAdapter, driver: u32, software: HMODULE, flags: u32,
                      levels: *u32, count: u32, sdk: u32, device: **IUnknown,
                      level: *u32, immediate: **IUnknown) -> HRESULT #foreign d3d11;

main :: () -> s32 {
    probe: *IDXGIFactory2;
    hr := CreateDXGIFactory2(0, *uid(IDXGIFactory2_UUID), xx *probe);
    if hr < 0 return hr;
    if !probe return 1;
    IUnknown_Release(probe);

    name: [7]u16 = .[83, 84, 65, 84, 73, 67, 0]; // STATIC
    window := CreateWindowExW(0, *name[0], null, WS_OVERLAPPEDWINDOW,
                              0, 0, 160, 160, null, null, GetModuleHandleW(null), null);
    if !window {
        error := GetLastError();
        if error != 0 return cast,no_check(s32) error;
        return 2;
    }
    defer DestroyWindow(window);

    device: *IUnknown;
    hr = D3D11CreateDevice(null, 5, null, 0, null, 0, 7, *device, null, null);
    if hr < 0 return hr;
    if !device return 3;
    defer IUnknown_Release(device);
    graphics: *IDXGIDevice;
    hr = IUnknown_QueryInterface(device, *uid(IDXGIDevice_UUID), xx *graphics);
    if hr < 0 return hr;
    if !graphics return 4;
    defer IUnknown_Release(graphics);
    adapter: *IDXGIAdapter;
    hr = IDXGIDevice_GetAdapter(graphics, *adapter);
    if hr < 0 return hr;
    if !adapter return 5;
    defer IUnknown_Release(adapter);
    parent: *IDXGIFactory1;
    hr = IDXGIObject_GetParent(adapter, *uid(IDXGIFactory1_UUID), xx *parent);
    if hr < 0 return hr;
    if !parent return 6;
    defer IUnknown_Release(parent);
    factory: *IDXGIFactory2;
    hr = IUnknown_QueryInterface(parent, *uid(IDXGIFactory2_UUID), xx *factory);
    if hr < 0 return hr;
    if !factory return 7;
    defer IUnknown_Release(factory);

    desc: DXGI_SWAP_CHAIN_DESC1;
    desc.Width = 64;
    desc.Height = 64;
    desc.Format = .R8G8B8A8_UNORM;
    desc.SampleDesc.Count = 1;
    desc.BufferUsage = .RENDER_TARGET_OUTPUT;
    desc.BufferCount = 2;
    desc.Scaling = .NONE;
    desc.SwapEffect = .FLIP_DISCARD;
    desc.AlphaMode = .IGNORE;
    chain: *IDXGISwapChain1;
    hr = IDXGIFactory2_CreateSwapChainForHwnd(factory, device, window, *desc, null, null, *chain);
    if hr < 0 return hr;
    if !chain return 8;
    defer IUnknown_Release(chain);
    actual: HWND;
    hr = IDXGISwapChain1_GetHwnd(chain, *actual);
    if hr < 0 return hr;
    if actual != window return 9;
    surface: *IDXGISurface;
    hr = IDXGISwapChain_GetBuffer(chain, 0, *uid(IDXGISurface_UUID), xx *surface);
    if hr < 0 return hr;
    if !surface return 10;
    IUnknown_Release(surface);
    params: DXGI_PRESENT_PARAMETERS;
    hr = IDXGISwapChain1_Present1(chain, 0, 0, *params);
    if hr < 0 return hr;
    return 0; // A hidden HWND can report DXGI_STATUS_OCCLUDED.
}
