#import "Basic";
#import "String";
#import "dxc_compiler";

require :: (ok: bool, why: string = "shader check failed") {
    if !ok {
        print("%\n", why);
        exit(1);
    }
}

main :: () {
    config := Dxc_Shader_Compiler_Args.{
        shader_name = "色 🟢.hlsl", shader_type = .Vertex, shader_model_version = "6_0",
        entry_point = "place_vertex",
        shader_source = "float4 place_vertex(float4 p : POSITION) : SV_Position { return p; }"
    };
    vertex := DXC_Compile(config);
    defer free(vertex.data);
    require(vertex.count > 4);
    config.shader_type = .Fragment;
    config.entry_point = "paint";
    config.shader_source = "float4 paint() : SV_Target { return float4(0,1,0,1); }";
    pixel, warnings, hr := DXC_Compile_With_Diagnostics(config);
    defer free(pixel.data);
    require(hr >= 0 && pixel.count > 4, tprint("%: %", hr, warnings));
    config.shader_source = "float4 paint() : SV_Target { return unknown_colour; }";
    bad, errors, status := DXC_Compile_With_Diagnostics(config);
    require(status < 0 && !bad.count && contains(errors, "unknown_colour"), tprint("%: %", status, errors));
    require(contains(errors, config.shader_name), errors);
    // A label cannot select a compiler option or change the source text.
    config.shader_name = "-help";
    config.shader_source = "#error keep_this_message";
    missing, diagnostic, failed := DXC_Compile_With_Diagnostics(config);
    require(failed < 0 && !missing.count && contains(diagnostic, config.shader_name) &&
            contains(diagnostic, "keep_this_message"), diagnostic);
    // Both previous results must survive later compiles and DLL release.
    require(to_string(vertex.data, 4) == "DXBC" && to_string(pixel.data, 4) == "DXBC");
}
