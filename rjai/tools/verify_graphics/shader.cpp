#include <windows.h>
#include <dxcapi.h>
#include <wrl/client.h>
#include <cstdio>
#include <cstddef>
#include <cstring>
using Microsoft::WRL::ComPtr;
static_assert(sizeof(DxcBuffer) == 24 && offsetof(DxcBuffer, Encoding) == 16);
static int compile_shader(DxcCreateInstanceProc make) {
    ComPtr<IDxcCompiler3> compiler;
    HRESULT hr = make(CLSID_DxcCompiler, IID_PPV_ARGS(&compiler));
    if (FAILED(hr)) {
        printf("create %ld\n", hr);
        return 1;
    }
    const char shader[] = "float4 main(): SV_Target { return float4(1,0,0,1); }";
    DxcBuffer buffer{shader, sizeof(shader) - 1, CP_UTF8};
    LPCWSTR argv[] = {L"shader.hlsl", L"-E", L"main", L"-T", L"ps_6_0", L"-encoding", L"utf8"};
    ComPtr<IDxcResult> result;
    hr = compiler->Compile(&buffer, argv, 7, nullptr, IID_PPV_ARGS(&result));
    if (FAILED(hr)) {
        printf("compile %ld\n", hr);
        return 1;
    }
    HRESULT status = E_FAIL;
    hr = result->GetStatus(&status);
    printf("status %ld\n", status);
    if (FAILED(hr) || FAILED(status))
        return 1;
    ComPtr<IDxcBlob> object;
    hr = result->GetResult(&object);
    if (FAILED(hr) || !object || object->GetBufferSize() < 4 ||
        memcmp(object->GetBufferPointer(), "DXBC", 4))
        return 1;
    printf("bytes %zu\n", object->GetBufferSize());
    return 0;
}
int main() {
    HMODULE dll = LoadLibraryExW(L"dxcompiler.dll", nullptr, LOAD_LIBRARY_SEARCH_DEFAULT_DIRS);
    if (!dll) {
        DWORD err = GetLastError();
        printf("status %ld\n", HRESULT_FROM_WIN32(err));
        return 1;
    }
    auto make = reinterpret_cast<DxcCreateInstanceProc>(GetProcAddress(dll, "DxcCreateInstance"));
    int rc = make ? compile_shader(make) : 1;
    FreeLibrary(dll);
    return rc;
}
