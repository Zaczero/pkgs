// Native Windows, no window creation, clipboard changes or GL context required.
#import "Basic";
W :: #import "Windows";

#assert size_of(W.CREATESTRUCTW) == 80 && align_of(W.CREATESTRUCTW) == 8;
#assert size_of(W.MONITORINFO) == 40 && align_of(W.MONITORINFO) == 4;
#assert size_of(W.PIXELFORMATDESCRIPTOR) == 40 && align_of(W.PIXELFORMATDESCRIPTOR) == 4;
#assert size_of(W.XINPUT_GAMEPAD) == 12 && align_of(W.XINPUT_GAMEPAD) == 2;
#assert size_of(W.XINPUT_STATE) == 16 && align_of(W.XINPUT_STATE) == 4;

main :: () {
    create: W.CREATESTRUCTW;
    monitor: W.MONITORINFO;
    format: W.PIXELFORMATDESCRIPTOR;
    state: W.XINPUT_STATE;
    if cast(u64) *create.lpszName - cast(u64) *create != 56 exit(1);
    if cast(u64) *monitor.rcWork - cast(u64) *monitor != 20 exit(2);
    if cast(u64) *format.cDepthBits - cast(u64) *format != 23 exit(3);
    if cast(u64) *format.dwLayerMask - cast(u64) *format != 28 exit(4);
    if cast(u64) *state.Gamepad.sThumbLX - cast(u64) *state != 8 exit(5);
    if W.GetDpiForSystem() == 0 exit(6);
    if W.wglGetCurrentContext() != null exit(7);
    status := W.XInputGetState(0, *state);
    if status != W.ERROR_SUCCESS && status != W.ERROR_DEVICE_NOT_CONNECTED {
        print("XInputGetState failed: %\n", status);
        exit(8);
    }
    memory := W.GlobalAlloc(W.GMEM_MOVEABLE, 16);
    if memory == null exit(9);
    bytes := W.GlobalSize(memory);
    if W.GlobalFree(memory) != null exit(10);
    if bytes < 16 exit(11);
    print("Windows GUI ABI OK\n");
}
