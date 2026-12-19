// Simp is a simple graphics framework for programs that are not too demanding.
#import "Basic";
#import "Math";
#import "Window_Type";

#scope_module

#import "File";
Window_Creation :: #import "Window_Creation";
Native :: #import "Window_Creation/Native";
GL :: #import "GL";
#if OS == .LINUX {
    X11 :: #import "X11";
    Simp_GL_Display :: *X11.Display;
} else {
    Simp_GL_Display :: *void;
}

#scope_export

Simp_Texture_Key :: #type,distinct u64;
Texture :: struct { id: int; width: int; height: int; format: Texture_Format; backend_key: Simp_Texture_Key; }

Font_Effects :: enum_flags u32 { NONE :: 0; }
Code_Line :: struct { text: string; color: Vector4; }
Extra_Draw_Info :: struct { color: Vector4; }
Pixel_Read :: struct { opaque: *Simp_Pixel_Read_State; }

Simp_Coordinate_System :: enum u8 { LEFT_HANDED :: 0; RIGHT_HANDED :: 1; }
Simp_Target_Kind :: enum u8 { NONE; WINDOW; TEXTURE; }
Simp_Vertex :: struct {
    x, y: GL.GL_Procedures.GLfloat;
    r, g, b, a: GL.GL_Procedures.GLfloat;
    u, v: GL.GL_Procedures.GLfloat;
}
Simp_Texture_Resource :: struct {
    key: Simp_Texture_Key;
    name: GL.GL_Procedures.GLuint;
    width, height: s32;
    format: Texture_Format;
    domain: *Native.Native_Graphics_Domain;
    owner_descriptor: *Texture;
    owner_allocator: Allocator;
    owner_alive: bool;
    renderer_uses: s64;
    deletion_committed: bool;
}
Simp_Pixel_Read_State :: struct {
    pixels: []u8;
    allocator: Allocator;
    owner_allocator: Allocator;
    width, height: s32;
    format: Texture_Format;
    srgb: bool;
    flip: bool;
}
Simp_Immediate_State :: struct {
    target_kind: Simp_Target_Kind;
    window: Window_Type;
    texture_key: Simp_Texture_Key;
    sampled_texture_key: Simp_Texture_Key;
    queued_target_key: Simp_Texture_Key;
    queued_texture_key: Simp_Texture_Key;
    coordinates: Simp_Coordinate_System;
    width, height: s32;
    vertices: [..]Simp_Vertex;
    allocator: Allocator;
    shader: GL.GL_Procedures.GLuint;
    vertex_buffer: GL.GL_Procedures.GLuint;
    vertex_array: GL.GL_Procedures.GLuint;
    framebuffer: GL.GL_Procedures.GLuint;
    gl_context_key: Native.Native_GL_Context_Key;
    bound_context_key: Native.Native_GL_Context_Key;
    shader_domain: *Native.Native_Graphics_Domain;
    bound_domain: *Native.Native_Graphics_Domain;
    gl_procedures: GL.GL_Procedures;
    #if OS == .WINDOWS {
        procedures_context_key: Native.Native_GL_Context_Key;
    }
    graphics_domain: *Native.Native_Graphics_Domain;
    projection_location: GL.GL_Procedures.GLint;
    textured_location: GL.GL_Procedures.GLint;
    texture_location: GL.GL_Procedures.GLint;
    scissor_enabled: bool;
    blend_enabled: bool;
    scissor_min: Vector2;
    scissor_max: Vector2;
}

Simp_GL_Binding :: struct {
    display: Simp_GL_Display;
    context: *void;
    context_key: Native.Native_GL_Context_Key;
    draw: u64;
    read: u64;
    draw_framebuffer: GL.GL_Procedures.GLint;
    read_framebuffer: GL.GL_Procedures.GLint;
    draw_buffer: GL.GL_Procedures.GLint;
    read_buffer: GL.GL_Procedures.GLint;
    viewport: [4]GL.GL_Procedures.GLint;
    has_gl_state: bool;
}

Simp_Target_Snapshot :: struct {
    kind: Simp_Target_Kind;
    window: Window_Type;
    texture_key: Simp_Texture_Key;
    coordinates: Simp_Coordinate_System;
    width, height: s32;
    shader, vertex_buffer: GL.GL_Procedures.GLuint;
    vertex_array, framebuffer: GL.GL_Procedures.GLuint;
    gl_context_key, bound_context_key: Native.Native_GL_Context_Key;
    shader_domain, bound_domain: *Native.Native_Graphics_Domain;
    graphics_domain: *Native.Native_Graphics_Domain;
    projection_location: GL.GL_Procedures.GLint;
    textured_location: GL.GL_Procedures.GLint;
    texture_location: GL.GL_Procedures.GLint;
}

#add_context simp: *Simp_Immediate_State;

#scope_module

simp_texture_resources: [..]Simp_Texture_Resource;
next_simp_texture_key: u64 = 1;

#load "immediate.jai"
#load "texture.jai"
#load "font.jai"
#load "texture_format.jai"
#load "bitmap.jai"
