//! Execute public callers. The CPU probes do not create an X display or GL context.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use jai_test_support::TestRoot;

use super::{checked_stdout as checked, desktop_link};

#[test]
fn desktop_imports_check_with_no_dce() {
    let dir = TestRoot::new("desktop-imports-no-dce");
    let (cli, modules) = desktop_link::toolchain();
    fs::write(
        dir.join("main.jai"),
        r#"
G :: #import "GetRect";
L :: #import "GetRect_LeftHanded";
F :: #import "freetype";
S :: #import "Simp";
main :: () {}
"#,
    )
    .unwrap();
    checked(
        Command::new(cli)
            .current_dir(&dir)
            .args(["check", "main.jai", "-no_dce", "-j", "2", "--modules-dir"])
            .arg(modules),
    );
}

fn exercise(name: &str, source: &str, target: &str, display: bool) {
    let dir = TestRoot::new(&format!("{target}-{name}"));
    let (cli, modules) = desktop_link::toolchain();
    fs::copy(
        modules.join("GetRect/assets/InterVariable.ttf"),
        dir.join("InterVariable.ttf"),
    )
    .unwrap();
    if name == "font" {
        // Unlike Inter's GPOS-only kerning, DejaVu Sans has classic FreeType kern pairs.
        let font = std::env::var_os("JAI_TEST_KERNING_FONT").map_or_else(
            || {
                PathBuf::from(checked(Command::new("fc-match").args([
                    "-f",
                    "%{file}",
                    "DejaVu Sans:style=Book",
                ])))
            },
            PathBuf::from,
        );
        fs::copy(&font, dir.join("kerning.ttf")).unwrap_or_else(|e| panic!("{font:?}: {e}"));
    }
    fs::write(dir.join("main.jai"), source).unwrap();
    let mode = if target == "linux-x64" {
        "build"
    } else {
        "check"
    };
    {
        let mut cmd = Command::new("timeout");
        cmd.current_dir(&dir)
            .arg("120")
            .arg(&cli)
            .args([
                mode,
                "main.jai",
                "-j",
                "2",
                "--target",
                target,
                "--modules-dir",
            ])
            .arg(&modules);
        if mode == "build" {
            desktop_link::configure(&mut cmd, &dir);
            cmd.args(["-o", "frame"]);
        }
        checked(&mut cmd);
    }
    if mode == "check" {
        return;
    }
    let mut run = Command::new("timeout");
    run.current_dir(&dir).arg("30");
    if display {
        run.args(["bash", desktop_link::PRIVATE_DISPLAY]);
    }
    checked(run.arg("./frame"));
}

fn widgets(left: bool) -> String {
    if left {
        WIDGETS
            .replace("\"GetRect\"", "\"GetRect_LeftHanded\"")
            .replace("|| !handed", "|| handed")
    } else {
        WIDGETS.to_owned()
    }
}
#[test]
fn bitmap_layout_and_codec_boundaries() {
    exercise(
        "bitmap",
        r#"
#import "Basic";
S :: #import "Simp";
main :: () -> s32 {
    size, stride := S.get_image_size(.BC1, 5, 9);
    if size != 48 || stride != 16 return 1;
    size, stride = S.get_image_size(.RGBA32F, S64_MAX, 1);
    if size || stride return 2;

    // Borrow two rows. Padding between them is not a pixel, and the final
    // row needs no trailing padding. PNG takes a stride; TGA needs packing.
    pixels: [9]u8 = .[1,2,3,4,255,5,6,7,8];
    src := S.Bitmap.{width=1, height=2, stride=5, format=.RGBA8, data=pixels};
    dst: S.Bitmap;
    defer S.deinit(*dst);
    for path: string.["a.png", "b.tga"] {
        if !S.bitmap_save(*src, path, true) || !S.bitmap_load(*dst, path) return 3;
        if dst.width != 1 || dst.height != 2 || dst.stride != 4 || dst.data.count != 8 return 4;
        for value,i: dst.data if value != i+1 return 5;
    }
    previous := dst.data.data;
    if S.bitmap_load_from_memory(*dst, pixels) || dst.data.data != previous || dst.data[7] != 8 return 6;

    // A 16-bit dimension would wrap to zero. A wider format still works.
    S.bitmap_alloc(*dst, 65536, 1, .RGB8);
    if dst.data.count != 65536*3 return 7;
    memset(dst.data.data, 0, dst.data.count);
    if S.bitmap_save(*dst, "wide.jpg") || S.bitmap_save(*dst, "wide.tga") return 8;
    if !S.bitmap_save(*dst, "wide.png") return 9;
    return 0;
}
"#,
        "linux-x64",
        false,
    );
}

#[test]
fn real_faces_utf8_atlas_kerning_and_quads() {
    exercise("font", FONT, "linux-x64", false);
}
#[test]
fn real_faces_arm64() {
    exercise("font", FONT, "linux-arm64", false);
}
#[test]
fn right_handed_widgets() {
    exercise("right", &widgets(false), "linux-x64", false);
}
#[test]
fn left_handed_widgets() {
    exercise("left", &widgets(true), "linux-x64", false);
}
#[test]
fn right_handed_widgets_arm64() {
    exercise("right", &widgets(false), "linux-arm64", false);
}
#[test]
fn left_handed_widgets_arm64() {
    exercise("left", &widgets(true), "linux-arm64", false);
}
#[test]
fn hosted_widget_readback() {
    exercise("gl-right", HOSTED, "linux-x64", true);
}
#[test]
fn hosted_widget_readback_left_handed() {
    exercise(
        "gl-left",
        &HOSTED
            .replace("\"GetRect\"", "\"GetRect_LeftHanded\"")
            .replacen(".RIGHT_HANDED", ".LEFT_HANDED", 1),
        "linux-x64",
        true,
    );
}

const FONT: &str = r#"
S :: #import "Simp";
F :: #import "File";
B :: #import "Basic";
main :: () -> s32 {
    if S.get_font_at_size("", "missing.ttf", 16) != null return 1;
    bad: [4]u8; if S.get_font_at_size(bad, 16) != null return 2;
    font := S.get_font_at_size("", "kerning.ttf", 48); if !font return 3;
    defer S.release_font(font);
    data, ok := F.read_entire_file("InterVariable.ttf"); if !ok return 4;
    bytes: []u8 = .{data.count, data.data};
    smaller := S.get_font_at_size(bytes, 18);
    B.memset(data.data, 0, data.count); B.free(data.data);
    if !smaller || smaller == font return 5;
    if smaller.character_height != 18 || font.character_height != 48 return 26;
    if smaller.atlas.height || smaller.texture.height || smaller.prepared.count return 19;
    if font.atlas.height || font.texture.height || font.prepared.count return 20;
    if !centered_lowercase_m(smaller) || !centered_lowercase_m(font) return 21;
    if font.y_offset_for_centering <= smaller.y_offset_for_centering return 22;
    if S.get_text_width(smaller, "Agé") >= S.get_text_width(font, "Agé") return 6;
    S.release_font(smaller);
    a := S.measure_text(font, "A"); v := S.measure_text(font, "V");
    av := S.measure_text(font, "AV");
    if a <= 0 || av <= a || av >= a + v return 7;
    if S.get_text_width(font,"WWW") <= S.get_text_width(font,"iii") return 8;
    if font.ascent <= 0 || font.descent <= 0 return 9;
    w := S.prepare_text(font, "Agé");
    if w <= a || font.prepared.count != 3 return 10;
    if font.prepared[2].byte_offset != 2 || font.prepared[2].glyph.index == 0 return 11;
    if font.prepared[1].top - cast(float)font.prepared[1].glyph.h >= 0 return 12;
    if font.atlas.format != .R8 return 18;
    for font.prepared {
        g := it.glyph; covered := 0; empty := 0;
        for y: 0..g.h-1 for x: 0..g.w-1 {
            k := (g.atlas_y+y)*font.atlas.stride + (g.atlas_x+x);
            if font.atlas.data[k] != 0 covered += 1; else empty += 1;
        }
        if !covered || !empty return 13;
    }
    if S.get_cursor_pos_for_width(font,"éA", S.measure_text(font,"é")) != 2 return 14;
    if font.prepared.count != 3 return 15;
    S.generate_quads_for_prepared_text(font, 100, 50);
    for font.prepared {
        if it.p1.x-it.p0.x != cast(float)it.glyph.w || it.p0.y-it.p1.y != cast(float)it.glyph.h return 16;
        if it.p0.x != 100+it.x || it.p0.y != 50+it.top return 17;
    }
    return 0;
}

centered_lowercase_m :: (font: *S.Dynamic_Font) -> bool {
    if font.y_offset_for_centering <= 0 return false;
    if S.prepare_text(font, "m\nm") <= 0 || font.prepared.count != 2 return false;
    if font.default_line_spacing != font.face.size.metrics.height / 64 return false;
    if font.prepared[0].top - font.prepared[1].top != cast(float)font.default_line_spacing return false;
    // Put the baseline below the center of the test row. Check the actual
    // rasterized ink midpoint, allowing one pixel for hinting/rounding.
    center_y := 50;
    S.generate_quads_for_prepared_text(font, 100, cast(float64)(center_y - font.y_offset_for_centering));
    q := font.prepared[0];
    midpoint := (q.p0.y + q.p1.y) * 0.5;
    return midpoint >= 49 && midpoint <= 51 && font.texture.height == 0;
}
"#;

const WIDGETS: &str = r#"
#import "Math";
S :: #import "Simp";
I :: struct { Font :: S.Dynamic_Font; Texture :: S.Texture; Font_Effects :: S.Font_Effects; Window_Type :: u64; }
G :: #import "GetRect"()(Type_Indicator=I);
Input :: #import "Input";
F :: #import "File";
B :: #import "Basic";
labels: int; quads: int; tris: int; handed: bool;
drawn: *G.Subwindow_State;
draw :: (state: *G.Subwindow_State, area: G.Rect, user: *void) {
    B.assert(G.current_subwindow == state);
    drawn = state;
}
load_texture :: (t:*S.Texture, m:[]u8,a:bool,b:bool)->bool {return false;}
scissor :: (a,b,c,d:s32) {} flush :: () {} color :: (blend:bool) {} image :: (t:*S.Texture) {}
text :: (f:*S.Dynamic_Font,x,y:int,c:Vector4,e:S.Font_Effects) { if f.prepared.count > 0 labels += 1; }
mouse :: (win:u64,right:bool)->int,int,bool {handed=right;return 3,3,true;}
load_font :: (m:[]u8,h:int)->*S.Dynamic_Font {return S.get_font_at_size(m,h);}
triangle :: (a,b,c:Vector3,c0,c1,c2:Vector4,uv0,uv1,uv2:Vector2,n:Vector3) {tris+=1;}
quad :: (a,b,c,d:Vector2,ink:Vector4,uv0,uv1,uv2,uv3:Vector2) {quads+=1;}
number_frame :: (r: G.Rect, value: *$T, low: T, high: T, id: int, parse: (string) -> (T, bool)) -> bool {
    G.ui_per_frame_update(0, 200, 100, G.current_time + 1);
    theme := *G.default_overall_theme.color_animation_editor_theme.number_input_theme;
    return G.number_input(r, B.tprint("%", value.*), value, low, high, theme, id, parse_proc = parse);
}
edit_number :: (r: G.Rect, value: *$T, low: T, high: T, id: int, text: string, parse: (string) -> (T, bool) = null) -> bool {
    right := *Input.input_button_states[cast(int) Input.Key_Code.MOUSE_BUTTON_RIGHT];
    right.* = .START;
    activated := number_frame(r, value, low, high, id, parse);
    B.assert(!activated, "opening the editor must not change its value");
    right.* = .NONE;
    G.getrect_handle_event(.{type = .KEYBOARD, key_pressed = 1, utf32 = #char "a", modifier_flags = .{ctrl_pressed = true}});
    for text G.getrect_handle_event(.{type = .TEXT_INPUT, utf32 = cast(u32) it});
    G.getrect_handle_event(.{type = .KEYBOARD, key_code = .ENTER, key_pressed = 1});
    return number_frame(r, value, low, high, id, parse);
}
custom_number :: (text: string) -> s8, bool {
    return 17, text == "custom";
}
main :: () -> s32 {
 data,ok:=F.read_entire_file("InterVariable.ttf"); if !ok return 1;
 p:G.Draw_Procs;
 p.texture_load_from_memory=load_texture; p.set_scissor=scissor; p.clear_scissor=flush;
 p.set_shader_for_color=color;p.set_shader_for_images=image;p.prepare_text=S.prepare_text;p.draw_prepared_text=text;
 p.get_mouse_pointer_position=mouse;p.get_font_at_size=load_font;p.immediate_triangle=triangle;p.immediate_quad=quad;p.immediate_flush=flush;
 G.ui_init(data,*p); B.free(data.data);
 G.ui_per_frame_update(0,200,100,1);
 r:=G.get_rect(0,0,100,40);
 if G.label(r,"Agé",*G.default_overall_theme.label_theme)<=0 return 2;
 Input.input_button_states[cast(int)Input.Key_Code.MOUSE_BUTTON_LEFT] = .START;
 G.ui_per_frame_update(0,200,100,2);
 pressed, button, _ := G.button(r,"Click"); if !pressed || !button return 4;
 b:bool; G.checkbox(r,"Toggle",*b);
 v:float; G.slider(r,*v,0.0,1.0,0.1,*G.default_overall_theme.slider_theme);
 G.text_input(r,"Edit",*G.default_overall_theme.text_input_theme);
 choices: [2]string = .["A","B"]; c:s32;
 changed, dropdown := G.dropdown(r,choices,*c);
 if changed || dropdown.choices.count != 2 return 5;
 window := G.Subwindow_Info.{rect = r, draw = draw};
 // Fixed location whose widget hash has the high bit set, independent of temporary paths.
 state := G.add_subwindow(*window, loc = .{"widget.jai", 1, 1});
 G.draw_popups();
 if !state || drawn != state || G.current_subwindow != null return 6;
 region,inner:=G.begin_scrollable_region(r); G.end_scrollable_region(region,100,0,*v);
 if labels < 3 || tris == 0 || quads == 0 || !handed return 3;
 Input.input_button_states[cast(int)Input.Key_Code.MOUSE_BUTTON_LEFT] = .NONE;
 precise: float64 = 0.5;
 if !edit_number(r, *precise, 0.0, 2.0, 1, "1.0000000000000002") return 20;
 if (cast(*u64)*precise).* != 0x3ff0000000000001 return 21;
 if edit_number(r, *precise, 0.0, 2.0, 1, "1.25!") || (cast(*u64)*precise).* != 0x3ff0000000000001 return 22;
 narrow: s8 = 0;
 if !edit_number(r, *narrow, -128, 127, 2, "-128") || narrow != -128 return 23;
 if edit_number(r, *narrow, -128, 127, 2, "128") || narrow != -128 return 24;
 if edit_number(r, *narrow, -128, 127, 2, "42x") || narrow != -128 return 25;
 if !edit_number(r, *narrow, -128, 127, 2, "custom", custom_number) || narrow != 17 return 26;
 f := G.default_overall_theme.font;
 G.ui_shutdown();
 S.release_font(f); // The recording backend owns its font.
 return 0;
}
"#;

const HOSTED: &str = r#"
G :: #import "GetRect";
S :: #import "Simp";
W :: #import "Window_Creation";
X :: #import "X11";
N :: #import "Window_Creation/Native";
Input :: #import "Input";
main :: () -> s32 {
    window := W.create_window(240,128,"GetRect qualification",wanted_msaa=0);
    if !window return 1;
    defer { X.XDestroyWindow(X.x_global_display,window); N.retire_destroyed_windows_native(); }
    G.ui_init(); defer G.ui_shutdown();
    G.ui_per_frame_update(window,240,128,1);
    target := S.texture_create_render_target(240,128,.RGBA8); if !target return 2;
    defer S.texture_destroy(target);
    coords := S.Simp_Coordinate_System.RIGHT_HANDED;
    S.set_render_target(target,coords); S.clear_render_target(0,0,0,1);
    r := G.get_rect(0,0,120,64);
    theme := G.default_overall_theme.label_theme;
    theme.alignment = .Center;
    G.push_scissor(G.get_rect(0,0,60,64)); // clip the right half of centered text
    w := G.label(r,"Agé",*theme); G.pop_scissor();
    read := S.pixel_read_begin(target,.RGBA8); if !read return 3;
    bmp := S.pixel_read_end(read); defer S.deinit(*bmp);
    if w <= 0 || bmp.width != 240 || bmp.height != 128 return 4;
    lit := 0;
    for row: 0..127 for col: 0..239 {
        if bmp.data[row*bmp.stride+col*4] <= 16 continue;
        if col >= 60 || (row < 64) != (coords == S.Simp_Coordinate_System.RIGHT_HANDED) return 5;
        lit += 1;
    }
    if lit < 12 return 6;
    X.XWarpPointer(X.x_global_display,0,window,0,0,0,0,30,64);
    X.XSync(X.x_global_display,0);
    Input.input_button_states[cast(int)Input.Key_Code.MOUSE_BUTTON_LEFT] = .START;
    G.ui_per_frame_update(window,240,128,2);
    area := G.get_rect(0,0,240,128);
    clicked, button, _ := G.button(area,"Click"); if !clicked || !button return 7;
    G.text_input(r,"Edit",*G.default_overall_theme.text_input_theme);
    S.immediate_flush();
    return 0;
}
"#;
