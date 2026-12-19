// Run from this directory so the UTF-8 path names the fixture.
#import "Basic";
#import "Windows";
#import "String";
#import "d3d_compiler";

require :: (ok: bool, why: string = "shader check failed") {
    if !ok {
        print("%\n", why);
        exit(1);
    }
}

main :: () {
    path := "色 🟢.hlsl";
    code, warnings, hr := D3DCompileFromFile(path, .[], null, "paint", "ps_5_0", 0, 0);
    defer if code IUnknown_Release(code);
    defer if warnings IUnknown_Release(warnings);
    require(hr >= 0 && code != null, tprint("D3DCompileFromFile: %", hr));
    require(ID3D10Blob_GetBufferSize(code) > 4);
    require(to_string(ID3D10Blob_GetBufferPointer(code), 4) == "DXBC");

    reject := D3D_SHADER_MACRO.{"REJECT", "1"};
    bad, errors, status := D3DCompileFromFile(path, .[reject], null, "paint", "ps_5_0", 0, 0);
    defer if bad IUnknown_Release(bad);
    defer if errors IUnknown_Release(errors);
    require(status < 0 && !bad && errors != null);
    text := to_string(ID3D10Blob_GetBufferPointer(errors), cast(int) ID3D10Blob_GetBufferSize(errors));
    require(contains(text, "rejected_by_fixture"), text);
}
