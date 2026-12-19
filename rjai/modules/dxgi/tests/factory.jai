// Win64 runtime. Negative exits preserve the failing HRESULT (in particular,
// E_NOINTERFACE for missing Factory4 or DXGI_ERROR_UNSUPPORTED for no WARP).
#import "Windows";
#import "dxgi";

#assert size_of(GUID) == 16;
#assert size_of(HRESULT) == 4;
#assert size_of(IUnknown_VTable) == 24;
#assert size_of(IDXGIFactory4) == 8;
#assert size_of(IDXGIFactory4_VTable) == 224;
#assert size_of(IDXGISwapChain1_VTable) == 232;
#assert size_of(DXGI_ADAPTER_DESC) == 304;
#assert size_of(DXGI_ADAPTER_DESC1) == 312;
#assert size_of(DXGI_SWAP_CHAIN_DESC) == 72;
#assert size_of(DXGI_SWAP_CHAIN_DESC1) == 48;
#assert size_of(DXGI_SWAP_CHAIN_FULLSCREEN_DESC) == 20;
#assert size_of(DXGI_PRESENT_PARAMETERS) == 32;

main :: () -> s32 {
    id := uid("1BC6EA02-EF36-464F-BF0C-21CA39E5168A");
    if id.Data1 != 0x1bc6ea02 || id.Data2 != 0xef36 || id.Data3 != 0x464f return 1;
    if id.Data4[0] != 0xbf || id.Data4[1] != 12 || id.Data4[7] != 0x8a return 2;

    factory: *IDXGIFactory1;
    hr := CreateDXGIFactory1(*uid(IDXGIFactory1_UUID), xx *factory);
    if hr < 0 return hr;
    if !factory return 3;
    defer IUnknown_Release(factory);
    IUnknown_AddRef(factory);
    IUnknown_Release(factory);

    wrong := cast(*void)factory;
    hr = IUnknown_QueryInterface(factory, *uid(IDXGIAdapter_UUID), *wrong);
    if hr >= 0 {
        if wrong IUnknown_Release(cast(*IUnknown)wrong);
        return 4;
    }
    if hr != E_NOINTERFACE return hr;
    if wrong return 5;

    newer: *IDXGIFactory4;
    hr = IUnknown_QueryInterface(factory, *uid(IDXGIFactory4_UUID), xx *newer);
    if hr < 0 return hr;
    if !newer return 6;
    defer IUnknown_Release(newer);

    adapter: *IDXGIAdapter1;
    hr = IDXGIFactory4_EnumWarpAdapter(newer, *uid(IDXGIAdapter1_UUID), xx *adapter);
    if hr < 0 return hr;
    if !adapter return 7;
    defer IUnknown_Release(adapter);
    desc: DXGI_ADAPTER_DESC1;
    hr = IDXGIAdapter1_GetDesc1(adapter, *desc);
    if hr < 0 return hr;
    if (desc.Flags & cast(u32)DXGI_ADAPTER_FLAG.SOFTWARE) == 0 return 8;
    return 0;
}
