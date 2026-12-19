#include <stddef.h>
#include <stdio.h>
#include <dxgi1_4.h>
#include <d3d11.h>
#include <d3d12.h>
#include <d3d12sdklayers.h>
#include <d3dcompiler.h>
_Static_assert(sizeof(void *) == 8 && sizeof(HRESULT) == 4 && (HRESULT)-1 < 0, "x64");
#define SHOW_FIELD(T, F) printf(#T "." #F " %zu\n", offsetof(T, F))
#define SHOW_SIZE(T) printf(#T " bytes %zu\n", sizeof(T))
#define SHOW_SLOT(T, F) printf(#T "." #F " %zu\n", offsetof(T##Vtbl, F))
// Most Jai vtables expose only the prefix through the last bound method.
#define SHOW_PREFIX(T, F) printf(#T " bytes %zu\n", offsetof(T##Vtbl, F) + sizeof(void *))
int main(void) {
    SHOW_FIELD(GUID, Data4);
    SHOW_SIZE(GUID);
    SHOW_FIELD(DXGI_ADAPTER_DESC1, Flags);
    SHOW_SIZE(DXGI_ADAPTER_DESC1);
    SHOW_FIELD(DXGI_SWAP_CHAIN_DESC, OutputWindow);
    SHOW_SIZE(DXGI_SWAP_CHAIN_DESC);
    SHOW_FIELD(D3D11_TEXTURE2D_DESC, CPUAccessFlags);
    SHOW_SIZE(D3D11_TEXTURE2D_DESC);
    SHOW_FIELD(D3D12_COMMAND_QUEUE_DESC, Priority);
    SHOW_SIZE(D3D12_COMMAND_QUEUE_DESC);
    SHOW_FIELD(D3D12_RESOURCE_DESC, Alignment);
    SHOW_FIELD(D3D12_RESOURCE_DESC, Width);
    SHOW_FIELD(D3D12_RESOURCE_DESC, Format);
    SHOW_FIELD(D3D12_RESOURCE_DESC, SampleDesc);
    SHOW_FIELD(D3D12_RESOURCE_DESC, Flags);
    SHOW_SIZE(D3D12_RESOURCE_DESC);
    SHOW_FIELD(D3D12_CLEAR_VALUE, DepthStencil);
    SHOW_SIZE(D3D12_CLEAR_VALUE);
    SHOW_FIELD(D3D_SHADER_MACRO, Definition);
    SHOW_SIZE(D3D_SHADER_MACRO);
    SHOW_SLOT(IUnknown, Release);
    SHOW_PREFIX(IUnknown, Release);
    SHOW_SLOT(IDXGIFactory4, EnumAdapterByLuid);
    SHOW_SLOT(IDXGIFactory4, EnumWarpAdapter);
    SHOW_PREFIX(IDXGIFactory4, EnumWarpAdapter);
    SHOW_SLOT(IDXGISwapChain1, Present1);
    printf("IDXGISwapChain1 bytes %zu\n", sizeof(IDXGISwapChain1Vtbl));
    SHOW_SLOT(ID3D11Device, CreateTexture2D);
    SHOW_SLOT(ID3D11Device, CreateUnorderedAccessView);
    SHOW_SLOT(ID3D11Device, CreateComputeShader);
    SHOW_PREFIX(ID3D11Device, CreateComputeShader);
    SHOW_SLOT(ID3D11DeviceContext, Map);
    SHOW_SLOT(ID3D11DeviceContext, Unmap);
    SHOW_SLOT(ID3D11DeviceContext, Dispatch);
    SHOW_SLOT(ID3D11DeviceContext, CopyResource);
    SHOW_SLOT(ID3D11DeviceContext, CSSetUnorderedAccessViews);
    SHOW_SLOT(ID3D11DeviceContext, CSSetShader);
    SHOW_PREFIX(ID3D11DeviceContext, CSSetShader);
    SHOW_SLOT(ID3D12Device, CreateCommandQueue);
    SHOW_SLOT(ID3D12Device, CreateCommandList);
    SHOW_SLOT(ID3D12Device, CreateCommittedResource);
    SHOW_SLOT(ID3D12Device, CreateFence);
    SHOW_SLOT(ID3D12Device, GetDeviceRemovedReason);
    SHOW_PREFIX(ID3D12Device, GetDeviceRemovedReason);
    SHOW_SLOT(ID3D12GraphicsCommandList, CopyBufferRegion);
    SHOW_PREFIX(ID3D12GraphicsCommandList, CopyBufferRegion);
    SHOW_SLOT(ID3D12CommandQueue, ExecuteCommandLists);
    SHOW_SLOT(ID3D12CommandQueue, Signal);
    SHOW_SLOT(ID3D12CommandQueue, Wait);
    SHOW_PREFIX(ID3D12CommandQueue, Wait);
    SHOW_SLOT(ID3D12Fence, GetCompletedValue);
    SHOW_SLOT(ID3D12Fence, SetEventOnCompletion);
    SHOW_SLOT(ID3D12Fence, Signal);
    SHOW_PREFIX(ID3D12Fence, Signal);
    SHOW_SLOT(ID3D12Resource, Map);
    SHOW_SLOT(ID3D12Resource, Unmap);
    SHOW_PREFIX(ID3D12Resource, Unmap);
    SHOW_SLOT(ID3D12Debug1, SetEnableSynchronizedCommandQueueValidation);
    SHOW_PREFIX(ID3D12Debug1, SetEnableSynchronizedCommandQueueValidation);
    SHOW_SLOT(ID3D10Blob, GetBufferPointer);
    SHOW_SLOT(ID3D10Blob, GetBufferSize);
    SHOW_PREFIX(ID3D10Blob, GetBufferSize);
    return 0;
}
