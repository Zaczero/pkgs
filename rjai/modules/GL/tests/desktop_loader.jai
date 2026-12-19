// Run in a fresh Windows/macOS process, without a current context. In
// particular, WGL alone cannot provide these assignable 1.1 core commands.
G :: #import "GL";
All :: #import "GL"(ENABLE_ALL_EXTENSIONS = true);

missing :: (name: *u8) -> *void #c_call { return null; }

main :: () -> s32 {
    G.gl_load(*G.gl);
    if G.gl.glGetPointerv == null || G.gl.GL_VERSION_1_0 return 1;
    All.gl_load(*All.gl);
    if All.gl.glGenLists == null || All.gl.GL_VERSION_1_0 return 2;
    #if OS == .MACOS {
        if G.gl.glCreateShader == null return 3;
    }
    G.gl_load(*G.gl, missing);
    if G.gl.glGetPointerv != null return 4;

    // GL_TRUE and GL_FALSE are constants, not flags at offset zero.
    G.gl.gl_version_major = 1;
    G.gl.GL_VERSION_1_0 = true;
    if !G.gl_supports_extension("GL_VERSION_1_0") return 5;
    if G.gl_supports_extension("GL_TRUE") || G.gl_supports_extension("GL_FALSE") return 6;
    return 0;
}
