// Requires a native desktop and a 3.3+ core driver. A window alone is not GL support.
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
S :: #import "Simp";
G :: #import "GetRect";
L :: #import "GetRect_LeftHanded";
GL :: #import "GL";

main :: () -> s32 {
    first := W.create_window(240, 128, "First", wanted_msaa = 0);
    if !first return 1;
    first_alive := true;
    defer { if first_alive W.destroy_window(first); }
    second := W.create_window(240, 128, "Second", wanted_msaa = 0);
    if !second return 2;
    defer W.destroy_window(second);
    G.ui_init();
    G.ui_per_frame_update(first, 240, 128, 1);
    G.draw_procs.set_pointer_image(.PRESSABLE, null);
    target := S.texture_create_render_target(36, 20, .RGBA8);
    G.ui_shutdown();
    if !target return 3;
    defer S.texture_destroy(target);
    S.set_render_target(target);
    S.clear_render_target(1, 0, 0, 1);
    L.ui_init();
    defer L.ui_shutdown();
    L.ui_per_frame_update(second, 240, 128, 2);
    L.draw_procs.set_pointer_image(.NORMAL, null);
    if !context.simp || context.simp.target_kind != .WINDOW || context.simp.window != second return 4;
    S.clear_render_target(0, 1, 0, 1);
    display, gl_context, draw, read := N.capture_gl_binding();
    if !gl_context || N.current_graphics_context_key() != N.window_graphics_context_key(second) return 5;
    context.simp.gl_procedures.glViewport(2, 3, 10, 11);
    S.swap_buffers(first, false);
    after_display, after_context, after_draw, after_read := N.capture_gl_binding();
    if after_display != display || after_context != gl_context || after_draw != draw || after_read != read return 6;
    viewport: [4]GL.GL_Procedures.GLint;
    context.simp.gl_procedures.glGetIntegerv(GL.GL_Procedures.GL_VIEWPORT, viewport.data);
    if viewport[0] != 2 || viewport[1] != 3 || viewport[2] != 10 || viewport[3] != 11 return 7;
    if !W.destroy_window(first) return 8;
    first_alive = false;
    // The texture lease, not the originating window, keeps the pixels live.
    transfer := S.pixel_read_begin(target, .RGBA8);
    if !transfer return 9;
    bitmap := S.pixel_read_end(transfer);
    defer S.deinit(*bitmap);
    if bitmap.width != 36 || bitmap.height != 20 || bitmap.data.count < 4 return 10;
    if bitmap.data[0] != 255 || bitmap.data[1] != 0 || bitmap.data[2] != 0 || bitmap.data[3] != 255 return 11;
    final_display, final_context, final_draw, final_read := N.capture_gl_binding();
    if final_display != display || final_context != gl_context || final_draw != draw || final_read != read return 12;
    return 0;
}
