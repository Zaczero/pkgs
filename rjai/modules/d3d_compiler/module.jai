// Windows SDK d3dcompiler.h: file compilation for shader models through 5.1.
#scope_file
#import "Basic";
#import "Windows";
#import "Windows_Utf8";
compiler_lib :: #system_library "d3dcompiler";
compile_file :: (path: *u16, defines: *D3D_SHADER_MACRO, include_handler: *void,
                 entry: *u8, target: *u8, flags1: u32, flags2: u32,
                 code: **ID3D10Blob, messages: **ID3D10Blob) -> HRESULT #foreign compiler_lib "D3DCompileFromFile";

#scope_export
ID3D10Blob :: struct { using #as Base: IUnknown; }
ID3DBlob :: ID3D10Blob;
ID3D10Blob_VTable :: struct {
    Base: IUnknown_VTable;
    GetBufferPointer: #type (self: *ID3D10Blob) -> *u8 #c_call;
    GetBufferSize: #type (self: *ID3D10Blob) -> u64 #c_call;
}

// Borrowed bytes, valid until the blob's final Release.
ID3D10Blob_GetBufferPointer :: (blob: *ID3D10Blob) -> *u8 {
    table := cast(*ID3D10Blob_VTable) blob.lpVtbl;
    return table.GetBufferPointer(blob);
}
ID3D10Blob_GetBufferSize :: (blob: *ID3D10Blob) -> u64 {
    table := cast(*ID3D10Blob_VTable) blob.lpVtbl;
    return table.GetBufferSize(blob);
}

D3D_SHADER_MACRO :: struct { Name, Definition: *u8; }
D3D_COMPILE_STANDARD_FILE_INCLUDE :: cast(*void) 1;

// UTF-8 path; each macro borrows NUL-terminated SDK strings (omit the
// sentinel). Pass null, D3D_COMPILE_STANDARD_FILE_INCLUDE, or an ID3DInclude
// pointer. Release BOTH non-null results with IUnknown_Release, even on
// failure or warnings. The third result is the signed HRESULT.
D3DCompileFromFile :: (path: string, defines: []D3D_SHADER_MACRO, include_handler: *void,
                       entry: string, target: string, flags1: u32, flags2: u32)
                       -> *ID3D10Blob, *ID3D10Blob, HRESULT {
    invalid :: -2147024809; // E_INVALIDARG
    oom :: -2147024882; // E_OUTOFMEMORY
    for entry if it == 0 return null, null, invalid;
    for target if it == 0 return null, null, invalid;
    entry_z := temp_c_string(entry);
    target_z := temp_c_string(target);
    if !entry_z || !target_z return null, null, oom;
    macros: []D3D_SHADER_MACRO;
    if defines.count > 0 {
        macros = NewArray(defines.count + 1, D3D_SHADER_MACRO, allocator = temp);
        if !macros.data return null, null, oom;
        for defines {
            if !it.Name return null, null, invalid;
            macros[it_index] = it;
        }
    }
    wide, ok := utf8_to_wide(path, allocator = temp);
    if !ok {
        error := GetLastError();
        return null, null, -2147024896 + cast(s32) (error & 0xffff);
    }
    code, messages: *ID3D10Blob;
    status := compile_file(wide, macros.data, include_handler, entry_z, target_z, flags1, flags2, *code, *messages);
    return code, messages, status;
}
