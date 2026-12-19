// Does not require a DirectX Shader Compiler installation. A relative path
// is not valid for LOAD_LIBRARY_SEARCH_DLL_LOAD_DIR, even beside a valid DLL.
#import "Basic";
#import "String";
#import "dxc_compiler";

main :: () {
    args := Dxc_Shader_Compiler_Args.{
        shader_source = "float4 main() : SV_Position { return 0; }",
        compiler_path = "relative/色/dxcompiler.dll"
    };
    bytes, message, hr := DXC_Compile_With_Diagnostics(args);
    if hr >= 0 || bytes.count != 0 || !contains(message, args.compiler_path) || !contains(message, "Win32") {
        print("Expected actionable loader failure; got %: %\n", hr, message);
        exit(1);
    }
}
