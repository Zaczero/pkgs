// In-memory HLSL to DXIL via the Windows DirectX Shader Compiler.
#scope_file
#import "Basic";
#import "Windows";
#import "Windows_Utf8";

// Only the vtable prefixes used below, in dxcapi.h order.
DxcBuffer :: struct { Ptr: *u8; Size: u64; Encoding: u32; }
DxcCreateInstance_Proc :: #type (clsid: *GUID, iid: *GUID, object: **IUnknown) -> HRESULT #c_call;
IDxcCompiler3_VTable :: struct {
    Base: IUnknown_VTable;
    Compile: #type (self: *IUnknown, source: *DxcBuffer, args: **u16, count: u32,
                    handler: *void, iid: *GUID, result: **IUnknown) -> HRESULT #c_call;
}
IDxcResult_VTable :: struct {
    Base: IUnknown_VTable;
    GetStatus: #type (self: *IUnknown, status: *HRESULT) -> HRESULT #c_call;
    GetResult: #type (self: *IUnknown, object: **IUnknown) -> HRESULT #c_call;
    GetErrorBuffer: #type (self: *IUnknown, messages: **IUnknown) -> HRESULT #c_call;
}
IDxcBlob_VTable :: struct {
    Base: IUnknown_VTable;
    GetBufferPointer: #type (self: *IUnknown) -> *u8 #c_call;
    GetBufferSize: #type (self: *IUnknown) -> u64 #c_call;
}
blob_bytes :: (blob: *IUnknown) -> string {
    table := cast(*IDxcBlob_VTable) blob.lpVtbl;
    return .{count = cast(int) table.GetBufferSize(blob), data = table.GetBufferPointer(blob)};
}

kernel :: #system_library "kernel32";
load_provider :: (path: *u16, file: *void, flags: u32) -> HMODULE #foreign kernel "LoadLibraryExW";
LOAD_LIBRARY_SEARCH_DEFAULT_DIRS :: 0x1000;
LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR :: 0x0100;

#scope_export
Shader_Type :: enum { Vertex; Fragment; Compute; Geometry; Hull; Domain; }
Dxc_Shader_Compiler_Args :: struct {
    // UTF-8 diagnostic label, not a path or a DXC option. DXC sees an
    // unnamed buffer; its own locations and __FILE__ use its default name.
    shader_name: string = "shader.hlsl";
    shader_source: string; // UTF-8, self-contained (no include handler)
    shader_model_version: string = "6_0";
    shader_type: Shader_Type;
    entry_point: string = "main";
    // Optional absolute path to trusted dxcompiler.dll; otherwise use the
    // application, configured DLL directories and System32, not CWD or PATH.
    compiler_path: string;
}

// Free the returned bytecode's .data with Basic.free. Empty on error.
// Diagnostics (including warnings) borrow temporary storage; copy to retain.
// A single-result call prints diagnostics. Use DXC_Compile_With_Diagnostics
// to capture them and the signed HRESULT instead.
DXC_Compile :: (args: Dxc_Shader_Compiler_Args) -> []u8 {
    bytes, messages, status := DXC_Compile_With_Diagnostics(args);
    if messages.count > 0 || status < 0 print("DXC (%): %\n", status, messages);
    return bytes;
}

DXC_Compile_With_Diagnostics :: (args: Dxc_Shader_Compiler_Args) -> []u8, string, HRESULT {
    _, valid := utf8_to_wide(args.shader_name, allocator = temp);
    if !valid {
        empty: []u8;
        return empty, "Invalid DXC source name", win32_status(GetLastError());
    }
    bytes, messages, status := compile_buffer(args);
    if messages.count || status < 0 messages = tprint("%: %", args.shader_name, messages);
    return bytes, messages, status;
}

#scope_file
compile_buffer :: (args: Dxc_Shader_Compiler_Args) -> []u8, string, HRESULT {
    empty: []u8;
    invalid :: -2147024809;
    oom :: -2147024882;
    failure :: -2147467259;
    if !args.shader_source.count || !args.shader_name.count || !args.entry_point.count ||
       !args.shader_model_version.count {
        return empty, "Expected HLSL, source name, entry point and shader model", invalid;
    }
    prefix: string;
    if args.shader_type == {
        case .Vertex;   prefix = "vs";
        case .Fragment; prefix = "ps";
        case .Compute;  prefix = "cs";
        case .Geometry; prefix = "gs";
        case .Hull;     prefix = "hs";
        case .Domain;   prefix = "ds";
        case; return empty, "Unknown shader stage", invalid;
    }
    profile := tprint("%_%", prefix, args.shader_model_version);
    // DXC registers the virtual source with CA2W but looks it up via
    // UTF-8. Non-ASCII names can fail even without any disk access.
    // Leave the optional filename out; never rewrite source or diagnostics.
    inputs: [6]string = .["-E", args.entry_point, "-T", profile, "-encoding", "utf8"];
    argv: [6]*u16;
    for inputs {
        arg, ok := utf8_to_wide(it, allocator = temp);
        if !ok return empty, "Invalid DXC argument", win32_status(GetLastError());
        argv[it_index] = arg;
    }
    name := "dxcompiler.dll";
    flags: u32 = LOAD_LIBRARY_SEARCH_DEFAULT_DIRS;
    if args.compiler_path.count {
        name = args.compiler_path;
        flags |= LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR;
    }
    path, converted := utf8_to_wide(name, allocator = temp);
    if !converted return empty, "Invalid DXC path", win32_status(GetLastError());
    dll := load_provider(path, null, flags);
    if !dll {
        error := GetLastError();
        return empty, tprint("Cannot load % (Win32 %). Provide dxcompiler.dll and dxil.dll for this process architecture beside the executable or set compiler_path to the absolute DLL path.", name, error), win32_status(error);
    }
    defer FreeLibrary(dll);
    create := cast(DxcCreateInstance_Proc) GetProcAddress(dll, "DxcCreateInstance");
    if !create return empty, "Missing DxcCreateInstance; check DirectX Shader Compiler version", win32_status(GetLastError());

    clsid := uid("73E22D93-E6CE-47F3-B5BF-F0664F39C1B0");
    compiler_id := uid("228B4687-5A6A-4730-900C-9702B2203F54");
    result_id := uid("58346CDA-DDE7-4497-9461-6F87AF5E0659");
    compiler: *IUnknown;
    hr := create(*clsid, *compiler_id, *compiler);
    if hr < 0 return empty, "DirectX Shader Compiler with IDxcCompiler3 required", hr;
    defer IUnknown_Release(compiler);
    methods := cast(*IDxcCompiler3_VTable) compiler.lpVtbl;
    source := DxcBuffer.{args.shader_source.data, cast(u64) args.shader_source.count, CP_UTF8};
    result: *IUnknown;
    hr = methods.Compile(compiler, *source, *argv[0], cast(u32) argv.count, null, *result_id, *result);
    if hr < 0 return empty, "IDxcCompiler3::Compile failed", hr;
    defer IUnknown_Release(result);

    outputs := cast(*IDxcResult_VTable) result.lpVtbl;
    status: HRESULT;
    hr = outputs.GetStatus(result, *status);
    if hr < 0 return empty, "Cannot obtain DXC status", hr;
    errors: *IUnknown;
    hr = outputs.GetErrorBuffer(result, *errors);
    if hr < 0 return empty, "Cannot obtain DXC diagnostics", hr;
    messages: string;
    if errors {
        defer IUnknown_Release(errors);
        text := blob_bytes(errors);
        if text.count && text.data[text.count - 1] == 0 text.count -= 1;
        messages = copy_string(text, temp);
        if messages.count != text.count return empty, "Cannot copy DXC diagnostics", oom;
    }
    if status < 0 return empty, messages, status;
    object: *IUnknown;
    hr = outputs.GetResult(result, *object);
    if hr < 0 return empty, "Cannot obtain DXC bytecode", hr;
    if !object return empty, "Missing DXC bytecode", failure;
    defer IUnknown_Release(object);
    data := blob_bytes(object);
    if !data.count return empty, "Empty DXC bytecode", failure;
    bytes := NewArray(data.count, u8, false);
    if !bytes.data return empty, "Cannot allocate bytecode", oom;
    memcpy(bytes.data, data.data, data.count);
    return bytes, messages, status;
}

win32_status :: (error: u32) -> HRESULT {
    return -2147024896 + cast(s32) (error & 0xffff);
}
