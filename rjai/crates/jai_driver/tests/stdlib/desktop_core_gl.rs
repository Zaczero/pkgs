//! Public desktop workflows on a private X server, and portable input on wasm64.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use jai_test_support::TestRoot;

use super::{checked_stdout as run, desktop_link};

struct Fixture(TestRoot);
impl Fixture {
    fn new(name: &str, source: &str) -> Self {
        let dir = TestRoot::new(name);
        fs::write(dir.join("main.jai"), source).unwrap();
        Self(dir)
    }
    fn command(&self, operation: &str, target: &str, release: bool) -> Command {
        let (jai, modules) = desktop_link::toolchain();
        let mut c = Command::new(jai);
        c.current_dir(&self.0)
            .args([
                operation,
                "main.jai",
                "--target",
                target,
                "-j",
                "2",
                "--modules-dir",
            ])
            .arg(modules);
        if release {
            c.arg("-release");
        }
        c
    }
    fn binary(&self) -> PathBuf {
        self.0.join("main")
    }
    fn build(&self, target: &str, release: bool, desktop: bool) {
        let mut c = self.command("build", target, release);
        if desktop {
            desktop_link::configure(&mut c, &self.0);
        }
        run(c.arg("-o").arg(self.binary()));
    }
}

fn desktop_case(name: &str, source: &str, marker: &str) {
    let f = Fixture::new(name, source);
    run(&mut f.command("check", "linux-arm64", false));
    for release in [false, true] {
        f.build("linux-x64", release, true);
        let stdout = run(Command::new("bash")
            .arg(desktop_link::PRIVATE_DISPLAY)
            .arg(f.binary()));
        assert_eq!(stdout.trim(), marker);
    }
}

#[test]
fn window_input_glx_and_keymap_frame() {
    desktop_case("frame", FRAME, "DESKTOP_FRAME_OK");
}

#[test]
fn vulkan_x11_present() {
    desktop_case(
        "vulkan",
        include_str!("../../../../modules/Vulkan/tests/linux_present.jai"),
        "VULKAN_PRESENT_OK",
    );
}

#[test]
fn external_clipboard_primary_incremental_and_shutdown() {
    desktop_case(
        "selection",
        include_str!("../../../../modules/Clipboard/tests/text.jai"),
        "CLIPBOARD_OK",
    );
}

#[test]
fn imgui_sdl_opengl_frame() {
    desktop_case(
        "imgui-sdl",
        include_str!("../../../../modules/ImGui/tests/sdl_opengl_frame.jai"),
        "",
    );
}

#[test]
fn portable_input_snapshot_and_transactional_dispatch() {
    let f = Fixture::new("portable", PURE);
    for release in [false, true] {
        f.build("wasm64", release, false);
        let stdout = run(Command::new("wasmtime")
            .args(["run", "-W", "unknown-imports-trap=y", "--invoke", "main"])
            .arg(f.binary())
            .args(["0", "0"]));
        assert_eq!(stdout.trim(), "0");
    }
}

#[test]
fn evdev_resync_disconnect_and_rediscovery() {
    let f = Fixture::new("gamepad", PAD);
    let source = f.0.join("evdev.c");
    let so = f.0.join("evdev.so");
    fs::write(&source, EVDEV).unwrap();
    run(Command::new("cc")
        .args(["-shared", "-fPIC"])
        .arg(source)
        .arg("-ldl")
        .arg("-o")
        .arg(&so));
    let nodes = f.0.join("input");
    fs::create_dir(&nodes).unwrap();
    fs::write(nodes.join("event0"), []).unwrap();
    run(&mut f.command("check", "linux-arm64", false));
    for release in [false, true] {
        f.build("linux-x64", release, false);
        run(Command::new(f.binary())
            .env("PAD_DIR", &nodes)
            .env("LD_PRELOAD", &so));
    }
}

const FRAME: &str = r#"
#import "Basic";
I :: #import "Input";
W :: #import "Window_Creation";
N :: #import "Window_Creation/Native";
K :: #import "Keymap";
X :: #import "X11";
G :: #import "Gamepad";
require :: (yes: bool, message: string) { if !yes { print("failed: %\n", message); exit(2); } }
called: int;
action :: () { called += 1; }
main :: () {
    G.init_gamepad(); G.update_gamepad(); G.deinit_gamepad();
    a := W.create_window(240,160,"first", wanted_msaa = 0);
    b := W.create_window(95,65,"second", wanted_msaa = 0);
    require(a != 0 && b != 0 && a != b,"create");
    _, ok := N.prepare_window_gl(a, 0);
    require(ok && N.bind_window_gl(a) && X.glXGetCurrentContext() != null,"GLX context");
    d := X.x_global_display;
    X.XSetInputFocus(d,b,X.RevertToParent,X.CurrentTime);
    X.XSync(d,0);
    I.update_window_events();
    require(I.input_application_has_focus,"focus");
    map: K.Keymap;
    map.name = "editor";
    K.add_proc(*map,"select",action);
    maps: K.Keymap_Set;
    array_add(*maps.keymaps,*map);
    require(K.load_from_text(*maps,"mode","mode editor\na select\n"),"map");
    require(!K.load_from_text(*maps,"mode","mode editor\na select\nb bad\n", false),"rollback");
    key: X.XEvent;
    key.xkey.display=d; key.xkey.window=b; key.xkey.root=X.XDefaultRootWindow(d);
    key.xkey.type=X.KeyPress; key.xkey.keycode=X.XKeysymToKeycode(d,97); key.xkey.same_screen=1;
    X.XSendEvent(d,b,0,X.KeyPressMask,*key);
    X.XSendEvent(d,b,0,X.KeyPressMask,*key);
    motion: X.XEvent;
    motion.xmotion.type=X.MotionNotify; motion.xmotion.window=a; motion.xmotion.x=23; motion.xmotion.y=14;
    X.XSendEvent(d,a,0,X.PointerMotionMask,*motion);
    button: X.XEvent;
    button.xbutton.type=X.ButtonPress; button.xbutton.window=a; button.xbutton.button=1;
    X.XSendEvent(d,a,0,X.ButtonPressMask,*button);
    require(W.set_window_size(b,91,61) && W.set_window_title(b,"renamed"),"set geometry and title");
    cname: *u8;
    require(X.XFetchName(d,b,*cname) != 0 && to_string(cname)=="renamed","title");
    X.XFree(cname);
    close: X.XEvent;
    close.xclient.type=X.ClientMessage; close.xclient.window=a; close.xclient.format=32;
    close.xclient.message_type=X.x_global_wm_protocols; close.xclient.data.l[0]=cast(s64) X.x_global_wm_delete_window;
    X.XSendEvent(d,a,0,0,*close);
    X.XSync(d,0);
    I.update_window_events();
    chars, quits, moves, repeats: int;
    for I.events_this_frame {
        if it.type == .TEXT_INPUT && it.window==b && it.utf32==97 chars+=1;
        if it.type == .QUIT && it.window==a quits+=1;
        if it.type == .POINTER_MOTION && it.window==a && it.x==23 && it.y==14 moves+=1;
        if it.type == .KEYBOARD && it.window==b { K.handle_event(*maps,it); if it.repeat repeats+=1; }
    }
    require(called==1 && repeats==1,"repeat dispatch");
    require(chars==2 && quits==1 && moves==1,"delivery");
    require(I.window_resizes_this_frame.count==1 && I.window_resizes_this_frame[0].window==b,"resize");
    left := cast(int) I.Key_Code.MOUSE_BUTTON_LEFT;
    require((I.input_button_states[left] & .START)!=0,"button press");
    I.update_window_events();
    require(I.input_button_states[65]==.DOWN && I.input_button_states[left]==.DOWN,"held");
    button.xbutton.type=X.ButtonRelease;
    X.XSendEvent(d,a,0,X.ButtonReleaseMask,*button);
    key.xkey.type=X.KeyRelease;
    X.XSendEvent(d,b,0,X.KeyReleaseMask,*key);
    X.XSync(d,0); I.update_window_events();
    require(I.input_button_states[left]==.END && I.input_button_states[65]==.END,"release");
    sent,_,_ := W.toggle_fullscreen(a,true,null);
    require(!sent && !W.window_is_fullscreen(a),"no WM");
    X.XDestroyWindow(d,b); X.XSync(d,0); I.update_window_events(); require(W.destroy_window(a),"destroy"); X.XSync(d,0); I.update_window_events();
    require(X.x_global_windows.count==0 && !I.input_application_has_focus,"retire");
    K.deinit(*maps); K.deinit(*map);
    print("DESKTOP_FRAME_OK\n");
}
"#;

const PURE: &str = r#"
#import "Basic";
I :: #import "Input";
K :: #import "Keymap";
W :: #import "Window_Type";
calls: int;
action :: () { calls+=1; }
main :: () -> s32 {
    map: K.Keymap;
    map.name="edit";
    maps: K.Keymap_Set;
    array_add(*maps.keymaps,*map);
    K.add_proc(*map,"act",action);
    if !K.load_from_text(*maps,"mode","mode edit\nCTRL+42 act\n",false) return 8;
    if K.load_from_text(*maps,"mode","mode edit\nCTRL+42junk act\n",false) return 9;
    if !K.load_from_text(*maps,"mode","mode edit\nSHIFT+ARROW_LEFT act\n",false) return 1;
    if K.load_from_text(*maps,"mode","mode edit\na act\nb bogus\n",false) return 2;
    I.publish_button(W.INVALID_WINDOW,.ARROW_LEFT,true,.{shift_pressed=true});
    if !K.handle_event(*maps,I.events_this_frame[0]) || calls!=1 return 3;
    I.publish_button(W.INVALID_WINDOW,.ARROW_LEFT,true,.{shift_pressed=true});
    if K.handle_event(*maps,I.events_this_frame[1]) return 4;
    map.mappings[0].repeat = true;
    if !K.handle_event(*maps,I.events_this_frame[1]) || calls != 2 return 5;
    I.update_window_events();
    idx := cast(int) I.Key_Code.ARROW_LEFT;
    if I.events_this_frame.count != 0 || I.input_button_states[idx] != .DOWN return 6;
    I.publish_button(W.INVALID_WINDOW,.ARROW_LEFT,false);
    if I.input_button_states[idx] != .END return 7;
    K.deinit(*map); K.deinit(*maps);
    return 0;
}
"#;

const PAD: &str = r#"
#import "Basic";
I :: #import "Input";
G :: #import "Gamepad";
main :: () -> s32 {
    G.gamepad.generate_events = true;
    G.init_gamepad();
    if !G.gamepad.connected || G.gamepad.axes[0] != -1 return 1;
    G.update_gamepad(); // reaches EOF after SYN_DROPPED, ignored event and SYN_REPORT
    if G.gamepad.connected || G.gamepad.axes[0] != 0 return 2;
    if I.events_this_frame.count != 4 return 3;
    codes := u32.[0,0,1,1];
    for I.events_this_frame {
        if cast(u32) it.key_code != cast(u32) I.Key_Code.GAMEPAD_0_BEGIN + codes[it_index] return 4;
        if it.key_pressed != cast(u32) (1-it_index%2) return 5;
    }
    I.events_this_frame.count=0;
    sleep_milliseconds(300);
    G.update_gamepad();
    if !G.gamepad.connected || I.events_this_frame.count != 0 return 6;
    G.deinit_gamepad();
    return 0;
}
"#;

const EVDEV: &str = r#"
#define _GNU_SOURCE
#include <linux/input.h>
#include <sys/mman.h>
#include <dirent.h>
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static int pad = -1, snapshots;
DIR *opendir(const char *name) {
    DIR *(*real)(const char *) = dlsym(RTLD_NEXT, "opendir");
    return real(!strcmp(name,"/dev/input") ? getenv("PAD_DIR") : name);
}
int open(const char *path, int flags, ...) {
    if (!strcmp(path,"/dev/input/event0")) {
        pad = memfd_create("evdev",MFD_CLOEXEC);
        snapshots = 0;
        struct input_event events[] = {
            {.type=EV_KEY,.code=BTN_SOUTH,.value=1},
            {.type=EV_SYN,.code=SYN_DROPPED},
            {.type=EV_KEY,.code=BTN_NORTH,.value=1}, // must be ignored
            {.type=EV_SYN,.code=SYN_REPORT},
        };
        if (pad<0 || write(pad,events,sizeof events)!=sizeof events || lseek(pad,0,SEEK_SET)!=0) abort();
        return pad;
    }
    int (*real)(const char *,int,...) = dlsym(RTLD_NEXT,"open");
    if (flags & O_CREAT) { va_list v; va_start(v,flags); int mode=va_arg(v,int); va_end(v); return real(path,flags,mode); }
    return real(path,flags);
}
int ioctl(int fd, unsigned long req, ...) {
    va_list v; va_start(v,req); void *p=va_arg(v,void*); va_end(v);
    if(fd!=pad) { int (*real)(int,unsigned long,...) = dlsym(RTLD_NEXT,"ioctl"); return real(fd,req,p); }
    if(req==EVIOCGBIT(EV_KEY,96)) { ((uint64_t*)p)[BTN_SOUTH/64] = UINT64_C(1)<<(BTN_SOUTH%64); return 96; }
    if(req==EVIOCGBIT(EV_ABS,8)) { *(uint64_t*)p = 1<<ABS_X; return 8; }
    if(req==EVIOCGKEY(96)) { if(snapshots++) ((uint64_t*)p)[BTN_EAST/64]=UINT64_C(1)<<(BTN_EAST%64); return 96; }
    if(req==EVIOCGABS(ABS_X)) { *(struct input_absinfo*)p=(struct input_absinfo){.minimum=0,.maximum=255}; return 0; }
    errno=EINVAL; return -1;
}
"#;
