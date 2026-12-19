// Win64 DXGI (dxgi.h through dxgi1_4.h, dxgitype.h, dxgicommon.h,
// dxgiformat.h). Use with Windows; all COM references returned on success
// belong to the caller. Release each via IUnknown_Release. Inputs are
// borrowed for the call. Use a live receiver of at least the named version;
// QueryInterface for a more recent interface rather than downcasting.
#scope_file;
#import "Windows";
dxgi_library :: #system_library "dxgi";
#scope_export;

CreateDXGIFactory :: (iid: *GUID, factory: **void) -> HRESULT #foreign dxgi_library;
CreateDXGIFactory1 :: (iid: *GUID, factory: **void) -> HRESULT #foreign dxgi_library;
CreateDXGIFactory2 :: (flags: u32, iid: *GUID, factory: **void) -> HRESULT #foreign dxgi_library;
DXGI_CREATE_FACTORY_DEBUG : u32 : 1;
DXGI_PRESENT_ALLOW_TEARING : u32 : 0x200;
DXGI_ERROR_NOT_FOUND : HRESULT : -2005270526;
DXGI_ERROR_UNSUPPORTED : HRESULT : -2005270524;

DXGI_USAGE :: enum_flags u32 {
    SHADER_INPUT :: 16;
    RENDER_TARGET_OUTPUT :: 32;
    BACK_BUFFER :: 64;
    SHARED :: 128;
    READ_ONLY :: 256;
    DISCARD_ON_PRESENT :: 512;
    UNORDERED_ACCESS :: 1024;
}

DXGI_FORMAT :: enum u32 {
    UNKNOWN :: 0;
    R32G32B32A32_TYPELESS :: 1;
    R32G32B32A32_FLOAT :: 2;
    R32G32B32A32_UINT :: 3;
    R32G32B32A32_SINT :: 4;
    R32G32B32_TYPELESS :: 5;
    R32G32B32_FLOAT :: 6;
    R32G32B32_UINT :: 7;
    R32G32B32_SINT :: 8;
    R16G16B16A16_TYPELESS :: 9;
    R16G16B16A16_FLOAT :: 10;
    R16G16B16A16_UNORM :: 11;
    R16G16B16A16_UINT :: 12;
    R16G16B16A16_SNORM :: 13;
    R16G16B16A16_SINT :: 14;
    R32G32_TYPELESS :: 15;
    R32G32_FLOAT :: 16;
    R32G32_UINT :: 17;
    R32G32_SINT :: 18;
    R32G8X24_TYPELESS :: 19;
    D32_FLOAT_S8X24_UINT :: 20;
    R32_FLOAT_X8X24_TYPELESS :: 21;
    X32_TYPELESS_G8X24_UINT :: 22;
    R10G10B10A2_TYPELESS :: 23;
    R10G10B10A2_UNORM :: 24;
    R10G10B10A2_UINT :: 25;
    R11G11B10_FLOAT :: 26;
    R8G8B8A8_TYPELESS :: 27;
    R8G8B8A8_UNORM :: 28;
    R8G8B8A8_UNORM_SRGB :: 29;
    R8G8B8A8_UINT :: 30;
    R8G8B8A8_SNORM :: 31;
    R8G8B8A8_SINT :: 32;
    R16G16_TYPELESS :: 33;
    R16G16_FLOAT :: 34;
    R16G16_UNORM :: 35;
    R16G16_UINT :: 36;
    R16G16_SNORM :: 37;
    R16G16_SINT :: 38;
    R32_TYPELESS :: 39;
    D32_FLOAT :: 40;
    R32_FLOAT :: 41;
    R32_UINT :: 42;
    R32_SINT :: 43;
    R24G8_TYPELESS :: 44;
    D24_UNORM_S8_UINT :: 45;
    R24_UNORM_X8_TYPELESS :: 46;
    X24_TYPELESS_G8_UINT :: 47;
    R8G8_TYPELESS :: 48;
    R8G8_UNORM :: 49;
    R8G8_UINT :: 50;
    R8G8_SNORM :: 51;
    R8G8_SINT :: 52;
    R16_TYPELESS :: 53;
    R16_FLOAT :: 54;
    D16_UNORM :: 55;
    R16_UNORM :: 56;
    R16_UINT :: 57;
    R16_SNORM :: 58;
    R16_SINT :: 59;
    R8_TYPELESS :: 60;
    R8_UNORM :: 61;
    R8_UINT :: 62;
    R8_SNORM :: 63;
    R8_SINT :: 64;
    A8_UNORM :: 65;
    R1_UNORM :: 66;
    R9G9B9E5_SHAREDEXP :: 67;
    R8G8_B8G8_UNORM :: 68;
    G8R8_G8B8_UNORM :: 69;
    BC1_TYPELESS :: 70;
    BC1_UNORM :: 71;
    BC1_UNORM_SRGB :: 72;
    BC2_TYPELESS :: 73;
    BC2_UNORM :: 74;
    BC2_UNORM_SRGB :: 75;
    BC3_TYPELESS :: 76;
    BC3_UNORM :: 77;
    BC3_UNORM_SRGB :: 78;
    BC4_TYPELESS :: 79;
    BC4_UNORM :: 80;
    BC4_SNORM :: 81;
    BC5_TYPELESS :: 82;
    BC5_UNORM :: 83;
    BC5_SNORM :: 84;
    B5G6R5_UNORM :: 85;
    B5G5R5A1_UNORM :: 86;
    B8G8R8A8_UNORM :: 87;
    B8G8R8X8_UNORM :: 88;
    R10G10B10_XR_BIAS_A2_UNORM :: 89;
    B8G8R8A8_TYPELESS :: 90;
    B8G8R8A8_UNORM_SRGB :: 91;
    B8G8R8X8_TYPELESS :: 92;
    B8G8R8X8_UNORM_SRGB :: 93;
    BC6H_TYPELESS :: 94;
    BC6H_UF16 :: 95;
    BC6H_SF16 :: 96;
    BC7_TYPELESS :: 97;
    BC7_UNORM :: 98;
    BC7_UNORM_SRGB :: 99;
    AYUV :: 100;
    Y410 :: 101;
    Y416 :: 102;
    NV12 :: 103;
    P010 :: 104;
    P016 :: 105;
    _420_OPAQUE :: 106;
    YUY2 :: 107;
    Y210 :: 108;
    Y216 :: 109;
    NV11 :: 110;
    AI44 :: 111;
    IA44 :: 112;
    P8 :: 113;
    A8P8 :: 114;
    B4G4R4A4_UNORM :: 115;
    P208 :: 130;
    V208 :: 131;
    V408 :: 132;
}

DXGI_COLOR_SPACE_TYPE :: enum u32 {
    RGB_FULL_G22_NONE_P709 :: 0;
    RGB_FULL_G10_NONE_P709 :: 1;
    RGB_STUDIO_G22_NONE_P709 :: 2;
    RGB_STUDIO_G22_NONE_P2020 :: 3;
    RESERVED :: 4;
    YCBCR_FULL_G22_NONE_P709_X601 :: 5;
    YCBCR_STUDIO_G22_LEFT_P601 :: 6;
    YCBCR_FULL_G22_LEFT_P601 :: 7;
    YCBCR_STUDIO_G22_LEFT_P709 :: 8;
    YCBCR_FULL_G22_LEFT_P709 :: 9;
    YCBCR_STUDIO_G22_LEFT_P2020 :: 10;
    YCBCR_FULL_G22_LEFT_P2020 :: 11;
    RGB_FULL_G2084_NONE_P2020 :: 12;
    YCBCR_STUDIO_G2084_LEFT_P2020 :: 13;
    RGB_STUDIO_G2084_NONE_P2020 :: 14;
    YCBCR_STUDIO_G22_TOPLEFT_P2020 :: 15;
    YCBCR_STUDIO_G2084_TOPLEFT_P2020 :: 16;
    RGB_FULL_G22_NONE_P2020 :: 17;
    YCBCR_STUDIO_GHLG_TOPLEFT_P2020 :: 18;
    YCBCR_FULL_GHLG_TOPLEFT_P2020 :: 19;
    RGB_STUDIO_G24_NONE_P709 :: 20;
    RGB_STUDIO_G24_NONE_P2020 :: 21;
    YCBCR_STUDIO_G24_LEFT_P709 :: 22;
    YCBCR_STUDIO_G24_LEFT_P2020 :: 23;
    YCBCR_STUDIO_G24_TOPLEFT_P2020 :: 24;
    CUSTOM :: 4294967295;
}

DXGI_MODE_SCANLINE_ORDER :: enum u32 {
    UNSPECIFIED :: 0;
    PROGRESSIVE :: 1;
    UPPER_FIELD_FIRST :: 2;
    LOWER_FIELD_FIRST :: 3;
}

DXGI_MODE_SCALING :: enum u32 {
    UNSPECIFIED :: 0;
    CENTERED :: 1;
    STRETCHED :: 2;
}

DXGI_SCALING :: enum u32 {
    STRETCH :: 0;
    NONE :: 1;
    ASPECT_RATIO_STRETCH :: 2;
}

DXGI_ALPHA_MODE :: enum u32 {
    UNSPECIFIED :: 0;
    PREMULTIPLIED :: 1;
    STRAIGHT :: 2;
    IGNORE :: 3;
}

DXGI_SWAP_EFFECT :: enum u32 {
    DISCARD :: 0;
    SEQUENTIAL :: 1;
    FLIP_SEQUENTIAL :: 3;
    FLIP_DISCARD :: 4;
}

DXGI_SWAP_CHAIN_FLAG :: enum_flags u32 {
    NONPREROTATED :: 1;
    ALLOW_MODE_SWITCH :: 2;
    GDI_COMPATIBLE :: 4;
    RESTRICTED_CONTENT :: 8;
    RESTRICT_SHARED_RESOURCE_DRIVER :: 16;
    DISPLAY_ONLY :: 32;
    FRAME_LATENCY_WAITABLE_OBJECT :: 64;
    FOREGROUND_LAYER :: 128;
    FULLSCREEN_VIDEO :: 256;
    YUV_VIDEO :: 512;
    HW_PROTECTED :: 1024;
    ALLOW_TEARING :: 2048;
    RESTRICTED_TO_ALL_HOLOGRAPHIC_DISPLAYS :: 4096;
}

DXGI_ADAPTER_FLAG :: enum_flags u32 {
    NONE :: 0;
    REMOTE :: 1;
    SOFTWARE :: 2;
}

DXGI_SAMPLE_DESC :: struct { Count, Quality: u32; }
DXGI_RATIONAL :: struct { Numerator, Denominator: u32; }
DXGI_MODE_DESC :: struct {
    Width, Height: u32;
    RefreshRate: DXGI_RATIONAL;
    Format: DXGI_FORMAT;
    ScanlineOrdering: DXGI_MODE_SCANLINE_ORDER;
    Scaling: DXGI_MODE_SCALING;
}
DXGI_SWAP_CHAIN_DESC :: struct {
    BufferDesc: DXGI_MODE_DESC;
    SampleDesc: DXGI_SAMPLE_DESC;
    BufferUsage: DXGI_USAGE;
    BufferCount: u32;
    OutputWindow: HWND;
    Windowed: BOOL;
    SwapEffect: DXGI_SWAP_EFFECT;
    Flags: u32;
}
DXGI_SWAP_CHAIN_DESC1 :: struct {
    Width, Height: u32;
    Format: DXGI_FORMAT;
    Stereo: BOOL;
    SampleDesc: DXGI_SAMPLE_DESC;
    BufferUsage: DXGI_USAGE;
    BufferCount: u32;
    Scaling: DXGI_SCALING;
    SwapEffect: DXGI_SWAP_EFFECT;
    AlphaMode: DXGI_ALPHA_MODE;
    Flags: u32;
}
DXGI_SWAP_CHAIN_FULLSCREEN_DESC :: struct {
    RefreshRate: DXGI_RATIONAL;
    ScanlineOrdering: DXGI_MODE_SCANLINE_ORDER;
    Scaling: DXGI_MODE_SCALING;
    Windowed: BOOL;
}
DXGI_PRESENT_PARAMETERS :: struct {
    DirtyRectsCount: u32;
    pDirtyRects, pScrollRect: *RECT;
    pScrollOffset: *POINT;
}
DXGI_ADAPTER_DESC :: struct {
    Description: [128]u16;
    VendorId, DeviceId, SubSysId, Revision: u32;
    DedicatedVideoMemory, DedicatedSystemMemory, SharedSystemMemory: u64;
    AdapterLuid: LUID;
}
DXGI_ADAPTER_DESC1 :: struct {
    using Base: DXGI_ADAPTER_DESC;
    Flags: u32;
}

// A COM interface is a single vtable pointer. The embedded prefix allows
// derived pointers as arguments to inherited methods. Opaque ranges cover
// methods outside this binding without making their addresses callable.

IDXGIObject_UUID :: "aec22fb8-76f3-4639-9be0-28eb43a67a2e";
IDXGIObject :: struct { #as Base: IUnknown; }
IDXGIObject_VTable :: struct {
    Base: IUnknown_VTable;
    slots_3_to_5: [3]*void;
    GetParent: #type (self: *IDXGIObject, iid: *GUID, parent: **void) -> HRESULT #c_call;
}
IDXGIObject_GetParent :: (self: *IDXGIObject, iid: *GUID, parent: **void) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIObject_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetParent(self, iid, parent);
}

IDXGIDeviceSubObject_UUID :: "3d3e0379-f9de-4d58-bb6c-18d62992f1a6";
IDXGIDeviceSubObject :: struct { #as Base: IDXGIObject; }
IDXGIDeviceSubObject_VTable :: struct {
    Base: IDXGIObject_VTable;
    GetDevice: #type (self: *IDXGIDeviceSubObject, iid: *GUID, device: **void) -> HRESULT #c_call;
}
IDXGIDeviceSubObject_GetDevice :: (self: *IDXGIDeviceSubObject, iid: *GUID, device: **void) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIDeviceSubObject_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetDevice(self, iid, device);
}

IDXGIDevice_UUID :: "54ec77fa-1377-44e6-8c32-88fd5f44c84c";
IDXGIDevice :: struct { #as Base: IDXGIObject; }
IDXGIDevice_VTable :: struct {
    Base: IDXGIObject_VTable;
    GetAdapter: #type (self: *IDXGIDevice, adapter: **IDXGIAdapter) -> HRESULT #c_call;
    slots_8_to_11: [4]*void;
}
IDXGIDevice_GetAdapter :: (self: *IDXGIDevice, adapter: **IDXGIAdapter) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIDevice_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetAdapter(self, adapter);
}

IDXGIOutput_UUID :: "ae02eedb-c735-4690-8d52-5a8dc20213aa";
IDXGIOutput :: struct { #as Base: IDXGIObject; }
IDXGIOutput_VTable :: struct {
    Base: IDXGIObject_VTable;
    slots_7_to_18: [12]*void;
}

IDXGIAdapter_UUID :: "2411e7e1-12ac-4ccf-bd14-9798e8534dc0";
IDXGIAdapter :: struct { #as Base: IDXGIObject; }
IDXGIAdapter_VTable :: struct {
    Base: IDXGIObject_VTable;
    EnumOutputs: #type (self: *IDXGIAdapter, index: u32, output: **IDXGIOutput) -> HRESULT #c_call;
    GetDesc: #type (self: *IDXGIAdapter, desc: *DXGI_ADAPTER_DESC) -> HRESULT #c_call;
    slots_9_to_9: [1]*void;
}
IDXGIAdapter_EnumOutputs :: (self: *IDXGIAdapter, index: u32, output: **IDXGIOutput) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIAdapter_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.EnumOutputs(self, index, output);
}
IDXGIAdapter_GetDesc :: (self: *IDXGIAdapter, desc: *DXGI_ADAPTER_DESC) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIAdapter_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetDesc(self, desc);
}

IDXGIAdapter1_UUID :: "29038f61-3839-4626-91fd-086879011a05";
IDXGIAdapter1 :: struct { #as Base: IDXGIAdapter; }
IDXGIAdapter1_VTable :: struct {
    Base: IDXGIAdapter_VTable;
    GetDesc1: #type (self: *IDXGIAdapter1, desc: *DXGI_ADAPTER_DESC1) -> HRESULT #c_call;
}
IDXGIAdapter1_GetDesc1 :: (self: *IDXGIAdapter1, desc: *DXGI_ADAPTER_DESC1) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIAdapter1_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetDesc1(self, desc);
}

IDXGIFactory_UUID :: "7b7166ec-21c7-44ae-b21a-c9ae321ae369";
IDXGIFactory :: struct { #as Base: IDXGIObject; }
IDXGIFactory_VTable :: struct {
    Base: IDXGIObject_VTable;
    EnumAdapters: #type (self: *IDXGIFactory, index: u32, adapter: **IDXGIAdapter) -> HRESULT #c_call;
    MakeWindowAssociation: #type (self: *IDXGIFactory, window: HWND, flags: u32) -> HRESULT #c_call;
    slots_9_to_9: [1]*void;
    CreateSwapChain: #type (self: *IDXGIFactory, device: *IUnknown, desc: *DXGI_SWAP_CHAIN_DESC, chain: **IDXGISwapChain) -> HRESULT #c_call;
    slots_11_to_11: [1]*void;
}
IDXGIFactory_EnumAdapters :: (self: *IDXGIFactory, index: u32, adapter: **IDXGIAdapter) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.EnumAdapters(self, index, adapter);
}
IDXGIFactory_MakeWindowAssociation :: (self: *IDXGIFactory, window: HWND, flags: u32) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.MakeWindowAssociation(self, window, flags);
}
IDXGIFactory_CreateSwapChain :: (self: *IDXGIFactory, device: *IUnknown, desc: *DXGI_SWAP_CHAIN_DESC, chain: **IDXGISwapChain) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.CreateSwapChain(self, device, desc, chain);
}

IDXGIFactory1_UUID :: "770aae78-f26f-4dba-a829-253c83d1b387";
IDXGIFactory1 :: struct { #as Base: IDXGIFactory; }
IDXGIFactory1_VTable :: struct {
    Base: IDXGIFactory_VTable;
    EnumAdapters1: #type (self: *IDXGIFactory1, index: u32, adapter: **IDXGIAdapter1) -> HRESULT #c_call;
    slots_13_to_13: [1]*void;
}
IDXGIFactory1_EnumAdapters1 :: (self: *IDXGIFactory1, index: u32, adapter: **IDXGIAdapter1) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory1_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.EnumAdapters1(self, index, adapter);
}

IDXGIFactory2_UUID :: "50c83a1c-e072-4c48-87b0-3630fa36a6d0";
IDXGIFactory2 :: struct { #as Base: IDXGIFactory1; }
IDXGIFactory2_VTable :: struct {
    Base: IDXGIFactory1_VTable;
    slots_14_to_14: [1]*void;
    CreateSwapChainForHwnd: #type (self: *IDXGIFactory2, device: *IUnknown, window: HWND, desc: *DXGI_SWAP_CHAIN_DESC1, fullscreen: *DXGI_SWAP_CHAIN_FULLSCREEN_DESC, restrict_to: *IDXGIOutput, chain: **IDXGISwapChain1) -> HRESULT #c_call;
    slots_16_to_24: [9]*void;
}
IDXGIFactory2_CreateSwapChainForHwnd :: (self: *IDXGIFactory2, device: *IUnknown, window: HWND, desc: *DXGI_SWAP_CHAIN_DESC1, fullscreen: *DXGI_SWAP_CHAIN_FULLSCREEN_DESC, restrict_to: *IDXGIOutput, chain: **IDXGISwapChain1) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory2_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.CreateSwapChainForHwnd(self, device, window, desc, fullscreen, restrict_to, chain);
}

IDXGIFactory3_UUID :: "25483823-cd46-4c7d-86ca-47aa95b837bd";
IDXGIFactory3 :: struct { #as Base: IDXGIFactory2; }
IDXGIFactory3_VTable :: struct {
    Base: IDXGIFactory2_VTable;
    slots_25_to_25: [1]*void;
}

IDXGIFactory4_UUID :: "1bc6ea02-ef36-464f-bf0c-21ca39e5168a";
IDXGIFactory4 :: struct { #as Base: IDXGIFactory3; }
IDXGIFactory4_VTable :: struct {
    Base: IDXGIFactory3_VTable;
    EnumAdapterByLuid: #type (self: *IDXGIFactory4, luid: LUID, iid: *GUID, adapter: **void) -> HRESULT #c_call;
    EnumWarpAdapter: #type (self: *IDXGIFactory4, iid: *GUID, adapter: **void) -> HRESULT #c_call;
}
IDXGIFactory4_EnumAdapterByLuid :: (self: *IDXGIFactory4, luid: LUID, iid: *GUID, adapter: **void) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory4_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.EnumAdapterByLuid(self, luid, iid, adapter);
}
IDXGIFactory4_EnumWarpAdapter :: (self: *IDXGIFactory4, iid: *GUID, adapter: **void) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGIFactory4_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.EnumWarpAdapter(self, iid, adapter);
}

IDXGISwapChain_UUID :: "310d36a0-d2e7-4c0a-aa04-6a9d23b8886a";
IDXGISwapChain :: struct { #as Base: IDXGIDeviceSubObject; }
IDXGISwapChain_VTable :: struct {
    Base: IDXGIDeviceSubObject_VTable;
    Present: #type (self: *IDXGISwapChain, interval: u32, flags: u32) -> HRESULT #c_call;
    GetBuffer: #type (self: *IDXGISwapChain, index: u32, iid: *GUID, surface: **void) -> HRESULT #c_call;
    slots_10_to_11: [2]*void;
    GetDesc: #type (self: *IDXGISwapChain, desc: *DXGI_SWAP_CHAIN_DESC) -> HRESULT #c_call;
    ResizeBuffers: #type (self: *IDXGISwapChain, count: u32, width: u32, height: u32, format: DXGI_FORMAT, flags: u32) -> HRESULT #c_call;
    slots_14_to_17: [4]*void;
}
IDXGISwapChain_Present :: (self: *IDXGISwapChain, interval: u32, flags: u32) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.Present(self, interval, flags);
}
IDXGISwapChain_GetBuffer :: (self: *IDXGISwapChain, index: u32, iid: *GUID, surface: **void) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetBuffer(self, index, iid, surface);
}
IDXGISwapChain_GetDesc :: (self: *IDXGISwapChain, desc: *DXGI_SWAP_CHAIN_DESC) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetDesc(self, desc);
}
IDXGISwapChain_ResizeBuffers :: (self: *IDXGISwapChain, count: u32, width: u32, height: u32, format: DXGI_FORMAT, flags: u32) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.ResizeBuffers(self, count, width, height, format, flags);
}

IDXGISwapChain1_UUID :: "790a45f7-0d42-4876-983a-0a55cfe6f4aa";
IDXGISwapChain1 :: struct { #as Base: IDXGISwapChain; }
IDXGISwapChain1_VTable :: struct {
    Base: IDXGISwapChain_VTable;
    GetDesc1: #type (self: *IDXGISwapChain1, desc: *DXGI_SWAP_CHAIN_DESC1) -> HRESULT #c_call;
    slots_19_to_19: [1]*void;
    GetHwnd: #type (self: *IDXGISwapChain1, window: *HWND) -> HRESULT #c_call;
    slots_21_to_21: [1]*void;
    Present1: #type (self: *IDXGISwapChain1, interval: u32, flags: u32, parameters: *DXGI_PRESENT_PARAMETERS) -> HRESULT #c_call;
    slots_23_to_28: [6]*void;
}
IDXGISwapChain1_GetDesc1 :: (self: *IDXGISwapChain1, desc: *DXGI_SWAP_CHAIN_DESC1) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain1_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetDesc1(self, desc);
}
IDXGISwapChain1_GetHwnd :: (self: *IDXGISwapChain1, window: *HWND) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain1_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.GetHwnd(self, window);
}
IDXGISwapChain1_Present1 :: (self: *IDXGISwapChain1, interval: u32, flags: u32, parameters: *DXGI_PRESENT_PARAMETERS) -> HRESULT {
    if !self return E_POINTER;
    table := cast(*IDXGISwapChain1_VTable) (cast(*IUnknown) self).lpVtbl;
    return table.Present1(self, interval, flags, parameters);
}

IDXGISurface_UUID :: "cafcb56c-6ac3-4889-bf47-9e23bbd260ec";
IDXGISurface :: struct { #as Base: IDXGIDeviceSubObject; }
IDXGISurface_VTable :: struct {
    Base: IDXGIDeviceSubObject_VTable;
    slots_8_to_10: [3]*void;
}
