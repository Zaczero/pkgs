// Requires WGL. Exercise external ownership, concurrent windows, lease-only
// maintenance and destruction without any renderer-specific bookkeeping.
#import "Basic";
W :: #import "Windows";
Win :: #import "Window_Creation";
N :: #import "Window_Creation/Native";

main :: () {
    a := Win.create_window(320, 220, "A", wanted_msaa = 0);
    b := Win.create_window(320, 220, "B", wanted_msaa = 0);
    if !a || !b exit(1);
    _, ok := N.prepare_window_gl(a, 0);
    if !ok || !N.bind_window_gl(a) exit(2);
    key := N.current_graphics_context_key();
    domain := N.window_graphics_domain(a);
    if !N.retain_graphics_resource_domain(domain) exit(3);
    dc := W.wglGetCurrentDC();
    external := W.wglCreateContext(dc);
    if !external || W.wglMakeCurrent(dc, external) == .FALSE exit(4);
    display, rc, draw, read := N.capture_gl_binding();
    _, prepared := N.prepare_window_gl(b, 0);
    if !prepared || W.wglGetCurrentContext() != external || W.wglGetCurrentDC() != dc exit(5);
    if N.window_graphics_context_key(b) != key || domain.window_leases != 2 exit(6);
    if !N.bind_window_gl(b) || !N.swap_window_buffers(b) exit(7);
    if !N.restore_gl_binding(display, rc, draw, read) || W.wglGetCurrentContext() != external exit(8);
    if !N.bind_window_gl(a) || W.wglDeleteContext(external) == .FALSE exit(9);
    if W.DestroyWindow(a) == .FALSE || !N.bind_graphics_context_key(key) exit(10);
    if !Win.destroy_window(b) || N.graphics_domain_for_context_key(key) != null exit(11);
    if domain.window_leases || !N.bind_maintenance_gl(domain) exit(12);
    root := N.current_graphics_context_key();
    N.release_graphics_resource_lease(domain);
    if N.graphics_domain_for_context_key(root) || W.wglGetCurrentContext() exit(13);
    print("Windows WGL OK\n");
}
