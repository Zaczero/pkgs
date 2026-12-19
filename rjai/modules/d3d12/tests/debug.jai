// Separate executable: enabling validation is process-wide. Requires Graphics Tools.
#import "Basic";
#import "Windows";
Configured :: #import "d3d12"()(INCLUDE_DEBUG_BINDINGS = true);
#import "d3d12";

main :: () {
    debug: *Configured.ID3D12Debug1;
    hr := D3D12GetDebugInterface(*uid(ID3D12Debug1_UUID), xx *debug);
    if hr < 0 {
        print("D3D12GetDebugInterface HRESULT %\n", hr);
        if hr == -2005270483 exit(77); // DXGI_ERROR_SDK_COMPONENT_MISSING
        exit(1);
    }
    defer IUnknown_Release(debug);
    ID3D12Debug1_EnableDebugLayer(debug);
    ID3D12Debug1_SetEnableGPUBasedValidation(debug, .TRUE);
    ID3D12Debug1_SetEnableSynchronizedCommandQueueValidation(debug, .TRUE);
    print("D3D12 debug layer enabled\n");
}
