#include <dxgi1_4.h>
#include <d3d11.h>
#include <d3d12.h>
#include <d3d12sdklayers.h>
#include <d3dcompiler.h>
#include <wrl/client.h>
#include <cstdio>
using Microsoft::WRL::ComPtr;
void bytes(const char *label, const GUID &g) {
    printf("%s", label);
    for (unsigned i = 0; i < sizeof g; i++)
        printf(" %u", unsigned(reinterpret_cast<const unsigned char *>(&g)[i]));
    puts("");
}
#define ID(T) bytes(#T, __uuidof(T))
#define CHECK(label, expr, want)                                                                   \
    do {                                                                                           \
        HRESULT hr = (expr);                                                                       \
        printf(label " %ld\n", hr);                                                                \
        if (hr != (want))                                                                          \
            return 1;                                                                              \
    } while (0)
int main() {
    ID(IUnknown);
    ID(IDXGIFactory4);
    ID(IDXGIAdapter1);
    ID(IDXGISwapChain1);
    ID(ID3D12Device);
    ID(ID3D12CommandQueue);
    ID(ID3D12Debug1);
    ID(ID3D12GraphicsCommandList);
    ID(ID3D12Fence);
    ID(ID3D12Resource);
    ID(ID3D12CommandAllocator);
    ComPtr<ID3D10Blob> code, errors;
    HRESULT miss = D3DCompileFromFile(L"absent.hlsl", nullptr, nullptr, "main", "ps_5_0", 0, 0,
                                      &code, &errors);
    printf("missing %ld\n", miss);
    if (SUCCEEDED(miss) || code)
        return 1;
    ComPtr<ID3D12Debug1> debug;
    HRESULT dbg = D3D12GetDebugInterface(IID_PPV_ARGS(&debug));
    printf("debug %ld\n", dbg);
    if (SUCCEEDED(dbg) != bool(debug.Get()))
        return 1;
    ComPtr<IDXGIFactory4> factory;
    CHECK("factory", CreateDXGIFactory1(IID_PPV_ARGS(&factory)), S_OK);
    ComPtr<IDXGIAdapter1> warp;
    HRESULT adapter = factory->EnumWarpAdapter(IID_PPV_ARGS(&warp));
    printf("warp %ld\n", adapter);
    if (adapter != S_OK || !warp) {
        fputs("SDK could not acquire the required WARP adapter\n", stderr);
        return 1;
    }
    DXGI_ADAPTER_DESC1 desc{};
    CHECK("desc", warp->GetDesc1(&desc), S_OK);
    if (!(desc.Flags & DXGI_ADAPTER_FLAG_SOFTWARE))
        return 1;
    ComPtr<IDXGIAdapter1> again;
    CHECK("luid", factory->EnumAdapterByLuid(desc.AdapterLuid, IID_PPV_ARGS(&again)), S_OK);
    ComPtr<ID3D11Device> eleven;
    D3D_FEATURE_LEVEL level{};
    CHECK("conflict",
          D3D11CreateDevice(warp.Get(), D3D_DRIVER_TYPE_HARDWARE, nullptr, 0, nullptr, 0,
                            D3D11_SDK_VERSION, &eleven, &level, nullptr),
          E_INVALIDARG);
    if (eleven)
        return 1;
    CHECK("eleven",
          D3D11CreateDevice(warp.Get(), D3D_DRIVER_TYPE_UNKNOWN, nullptr, 0, nullptr, 0,
                            D3D11_SDK_VERSION, &eleven, &level, nullptr),
          S_OK);
    printf("level %u\n", unsigned(level));
    if (!eleven || level < D3D_FEATURE_LEVEL_9_1)
        return 1;
    CHECK("support",
          D3D12CreateDevice(warp.Get(), D3D_FEATURE_LEVEL_11_0, __uuidof(ID3D12Device), nullptr),
          S_FALSE);
    ComPtr<ID3D12Device> device;
    CHECK("device", D3D12CreateDevice(warp.Get(), D3D_FEATURE_LEVEL_11_0, IID_PPV_ARGS(&device)),
          S_OK);
    D3D12_COMMAND_QUEUE_DESC q{};
    q.Type = D3D12_COMMAND_LIST_TYPE_COPY;
    ComPtr<ID3D12CommandQueue> queue;
    CHECK("queue", device->CreateCommandQueue(&q, IID_PPV_ARGS(&queue)), S_OK);
    ComPtr<ID3D12Device> wrong;
    CHECK("notdevice", queue->QueryInterface(IID_PPV_ARGS(&wrong)), E_NOINTERFACE);
    if (wrong)
        return 1;
    ComPtr<ID3D12Fence> fence;
    CHECK("fence", device->CreateFence(0x100000002ULL, D3D12_FENCE_FLAG_NONE, IID_PPV_ARGS(&fence)),
          S_OK);
    if (fence->GetCompletedValue() != 0x100000002ULL)
        return 1;
    CHECK("signal", fence->Signal(0x200000003ULL), S_OK);
    if (fence->GetCompletedValue() != 0x200000003ULL)
        return 1;
    puts("complete");
}
