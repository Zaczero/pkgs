// Requires an NSOpenGL 4.1 core renderer. Run separately from darwin_events.
#import "Basic";
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
GL :: #library,system "OpenGL.framework";
glGenTextures :: (count: s32, names: *u32) #foreign GL;
glBindTexture :: (target: u32, name: u32) #foreign GL;
glIsTexture :: (name: u32) -> u8 #foreign GL;
glDeleteTextures :: (count: s32, names: *u32) #foreign GL;
glFinish :: () #foreign GL;

main :: () {
    a := W.create_window(320, 200, "A", wanted_msaa = 0);
    b := W.create_window(320, 200, "B");
    assert(a != null && b != null);
    _, first := N.prepare_window_gl(a, 0);
    _, second := N.prepare_window_gl(b, 0);
    assert(first && second);
    domain := N.window_graphics_domain(a);
    retained := N.retain_graphics_resource_domain(domain);
    assert(retained && domain == N.window_graphics_domain(b) && domain.window_leases == 2);
    bound := N.bind_window_gl(a);
    assert(bound);
    display, gl, draw, read := N.capture_gl_binding();
    key := N.current_graphics_context_key();
    texture: u32;
    glGenTextures(1, *texture);
    glBindTexture(0x0de1, texture);
    glFinish();
    bound = N.bind_window_gl(b);
    assert(bound && glIsTexture(texture) != 0);
    interval := N.set_swap_interval(b, false);
    swapped := N.swap_window_buffers(b);
    assert(interval && swapped);
    restored := N.restore_gl_binding(display, gl, draw, read);
    assert(restored && key == N.current_graphics_context_key());
    closed_a := W.destroy_window(a);
    closed_b := W.destroy_window(b);
    assert(closed_a && closed_b && domain.window_leases == 0);
    stale := N.restore_gl_binding(display, gl, draw, read);
    assert(!stale && N.graphics_domain_for_context_key(key) == null);
    bound = N.bind_maintenance_gl(domain);
    assert(bound && glIsTexture(texture) != 0);
    glDeleteTextures(1, *texture);
    root := N.current_graphics_context_key();
    N.release_graphics_resource_lease(domain);
    assert(N.graphics_domain_for_context_key(root) == null);
    print("NSOpenGL sharing passed\n");
}
