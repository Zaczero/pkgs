#import "Basic";
#import "String";
#import "dxc_compiler";
main :: () -> s32 {
    config := Dxc_Shader_Compiler_Args.{shader_type = .Fragment,
        shader_source = "float4 main(): SV_Target { return float4(1,0,0,1); }"};
    object, messages, status := DXC_Compile_With_Diagnostics(config);
    defer if object.data free(object.data);
    print("status %\n", status);
    if status < 0 || object.count < 4 return 1;
    if to_string(object.data, 4) != "DXBC" return 1;
    print("bytes %\n", object.count);
    return 0;
}
