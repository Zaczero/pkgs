//! Stock-module callers in the compile-time VM and in checked and release programs.
//! Native ICO decoding requires the stock StbImage provider receipt.
#![cfg(all(target_os = "linux", target_arch = "x86_64"))]

use std::fs;
use std::path::PathBuf;
use std::process::Command;

use jai_test_support::TestRoot;

fn success(cmd: &mut Command) -> Vec<u8> {
    super::checked(cmd).stdout
}

fn matrix(name: &str, source: &str, native_args: &[&str], terminal: bool) {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let jai = PathBuf::from(env!("CARGO_BIN_EXE_jai"));
    let scratch = TestRoot::new(name);
    fs::write(scratch.join("case.jai"), source).unwrap();
    for target in ["linux-arm64", "linux-x64", "wasm64"] {
        for release in [false, true] {
            let mut cmd = Command::new(&jai);
            let check = target == "linux-arm64";
            // Source checking has no release mode.
            if check && release {
                continue;
            }
            cmd.current_dir(&scratch)
                .env("JAI_MODULES_DIR", repo.join("modules"))
                .arg(if check { "check" } else { "build" })
                .args(["case.jai", "-target", target, "-j", "1", "-quiet"]);
            if release {
                cmd.arg("-release");
            }
            if !check {
                cmd.args(["-o", "program"]);
            }
            success(&mut cmd);
            if check {
                continue;
            }
            if target == "wasm64" {
                // The terminal fixture writes to a host output hook. All other
                // fixtures trap on unexpected host calls (including stdout).
                let imports = if terminal {
                    "unknown-imports-default=y"
                } else {
                    "unknown-imports-trap=y"
                };
                let out = success(Command::new("wasmtime").current_dir(&scratch).args([
                    "run",
                    "-W",
                    "memory64=y",
                    "-W",
                    imports,
                    "--invoke",
                    "main",
                    "program",
                    "0",
                    "0",
                ]));
                assert_eq!(
                    String::from_utf8_lossy(&out).trim(),
                    "0",
                    "{name} release={release}"
                );
            } else {
                let out = success(Command::new(scratch.join("program")).args(native_args));
                if terminal {
                    assert_eq!(
                        out,
                        b"XYZa     = 2 (s64)\nb     = 5 (s64)\na + b = 7 (s64)\n\n\n"
                    );
                    let tty = success(
                        Command::new("script")
                            .current_dir(&scratch)
                            .env_remove("NO_COLOR")
                            .env("TERM", "xterm")
                            .args(["-qec", "./program", "/dev/null"]),
                    );
                    assert_eq!(
                        tty,
                        b"\x1b[31;1mX\x1b[0;34mY\x1b[0;31;1m\x1b[0;32mQ\x1b[0;31;1mZ\x1b[0ma     = 2 (s64)\r\nb     = 5 (s64)\r\na + b = 7 (s64)\r\n\r\n\r\n"
                    );
                }
            }
        }
    }
}

#[test]
fn color_interpolation_hsv_to_rgb() {
    matrix(
        "color_interpolation_hsv_to_rgb",
        r#"
#import "Math";
#import "Color_Interpolation";
probe :: (hue: float, v: float) -> s32 {
    // As in fluid.jai: pass an inferred literal and read the RGB lanes.
    gray := hsv_to_rgb(.{0, 0, v});
    if gray.x != v || gray.y != v || gray.z != v return 1;
    color: Vector3 = hsv_to_rgb(.{hue, 1, v});
    if color.x != 0 || color.y != .25 || color.z != .5 return 2;

    r, g, b := hsv_to_rgb(cx = 30, cy = .5, cz = v);
    if r != .5 || g != .375 || b != .25 return 3;
    blue := hsv_to_rgb(hsv = .{-120, 1, 1});
    if blue.x != 0 || blue.y != 0 || blue.z != 1 return 4;
    if fract(-1.25) != .75 return 5;

    // Beta shifts each channel in float32 turns before wrapping. At one
    // full turn the green ramp is 2^-21 above zero, not exactly zero.
    red := hsv_to_rgb(.{360, 1, 1});
    if red.x != 1 || red.y != 0.000000476837158203125 || red.z != 0 return 6;
    hdr := hsv_to_rgb(.{0, 1.25, 2});
    if hdr.x != 2 || hdr.y != -.5 || hdr.z != -.5 return 7;
    return 0;
}
#assert #run probe(210, .5) == 0;
main :: () -> s32 { return probe(210, .5); }
"#,
        &[],
        false,
    );
}

#[test]
fn geometry_and_scalar_math() {
    matrix(
        "geometry_and_scalar_math",
        r#"
M :: #import "Math";
H :: #import "Float16"; S :: #import "Sloppy_Math";
probe :: (x: float64) -> s32 {
    sin := M.sin(x); cos := M.cos(x); tan := M.tan(x); cot := M.cot(x);
    if !(sin > 0.8414709848078963 && sin < 0.8414709848078967) return 1;
    if !(cos > 0.5403023058681395 && cos < 0.5403023058681399) return 2;
    if !(tan > 1.5574077246549019 && tan < 1.5574077246549025) return 3;
    if !(cot > 0.6420926159343304 && cot < 0.6420926159343310) return 4;
    if M.sqrt(x + 1) != 1.4142135623730951 || M.sqrt(cast(float)2.25) != 1.5 return 5;
    neg_zero := M.sqrt(cast(float64)0h8000000000000000);
    if (cast(*u64)*neg_zero).* != 0x8000000000000000 return 6;
    proj := M.make_projection_matrix(1,2,1,9);
    if proj._43 != -1 || !(proj._11 > 0.91 && proj._11 < 0.92) return 7;
    p := M.make_plane(3.4e38,3.4e38,0,3.4e38);
    n := M.get_normal(p); p = M.normalize(p);
    if !(n.x > 0.7070 && n.x < 0.7072 && p.b == n.x && p.d == n.x) return 8;
    v := M.normalize(M.Vector3.{3,4,0});
    if v.y != cast(float)0.8 return 9;
    m := M.Matrix3_Identity; m._22 = 2;
    ok, inv := M.inverse(m);
    if !ok || inv._22 != 0.5 return 10;
    f := H.float16_to_float32(1);
    if (cast(*u32)*f).* != 0x33800000 || S.min_of_type(s8) != -128 return 11;
    // A half turn around X fixes X and reverses Y and Z.
    M.set_rotation(*m, M.Quaternion.{1, 0, 0, 0});
    if m._11 != 1 || m._22 != -1 || m._33 != -1 return 12;
    // A 120-degree turn around (1,1,1) cycles X -> Y -> Z -> X.
    M.set_rotation(*m, M.Quaternion.{0.5, 0.5, 0.5, 0.5});
    if m._11 != 0 || m._21 != 1 || m._31 != 0 return 13;
    if m._12 != 0 || m._22 != 0 || m._32 != 1 return 14;
    if m._13 != 1 || m._23 != 0 || m._33 != 0 return 15;
    if M.frac(cast(float32) -1.25) != 0.75 || M.frac(-x - 0.25) != 0.75 return 16;
    // The highest bit of a subnormal fraction can be anywhere from 0 to 51.
    tiny, e := M.frexp(0h0000_0000_0000_0001);
    if e != -1073 || tiny != 0.5 || M.ldexp(tiny, e) != 0h0000_0000_0000_0001 return 17;
    tiny, e = M.frexp(0h800f_ffff_ffff_ffff);
    if e != -1022 || M.ldexp(tiny, e) != 0h800f_ffff_ffff_ffff return 18;
    return 0;
}
#assert #run probe(1) == 0;
main :: () -> s32 { return probe(1); }
"#,
        &[],
        false,
    );
}

#[test]
fn rotations_match_scalar_trig() {
    matrix(
        "rotations_match_scalar_trig",
        r#"
#import "Math";
bits :: (x: float) -> u32 { return (cast(*u32)*x).*; }
probe :: () -> s32 {
    // Both sides of the short kernel, all quadrants, large reduction and total loss.
    for angle: float.[0, 0h80000000, 0h00000001, 0.7853981, 0.7853992,
                      -1.5, 1.5, 3, 5, -6, 1.7e6, 1073741824, 1073741952] {
        a := cast(float64) angle;
        s := sin(a);
        c := cos(a);
        v := rotate(Vector2.{3, 4}, angle);
        if bits(v.x) != bits(cast(float)(3*c - 4*s)) return 1;
        if bits(v.y) != bits(cast(float)(3*s + 4*c)) return 2;
        q: Quaternion;
        set_from_axis_and_angle(*q, Vector3.{1,0,0}, angle);
        if bits(q.x) != bits(cast(float) sin(a * 0.5)) return 3;
        if bits(q.w) != bits(cast(float) cos(a * 0.5)) return 4;
    }
    mid := slerp(Quaternion.{1,0,0,0}, Quaternion.{0,1,0,0}, 0.5);
    if !(abs(mid.x - 0.70710678) < 0.000001 && abs(mid.y - 0.70710678) < 0.000001) return 5;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        false,
    );
}

#[test]
fn bits_and_random() {
    matrix(
        "bits_and_random",
        r#"
B :: #import "Bit_Operations"; R :: #import "Random";
probe :: (x: u64) -> s32 {
    pos: s32 = B.bit_scan_forward(x);
    if pos != 3 || B.bit_scan_reverse(x) != 4 return 1;
    if B.bit_scan_forward(cast(u64)0) != 0 || B.bit_scan_reverse(cast(u32)0) != 0 return 2;
    if B.bit_scan_forward(cast(u64)1 << 63) != 64 || B.bit_scan_reverse(cast(u32)1 << 31) != 32 return 3;
    if B.popcount(x) != 2 || B.popcount(cast(s8)-1) != 8 || B.popcount(cast(s64)-1) != 64 return 4;
    if B.byte_swap(cast(u16)0xabcd) != 0xcdab return 5;
    if B.rotate_left(cast(u8)0x80,9) != 1 || B.rotate_right(cast(u16)1,1) != 0x8000 return 6;
    f: float32 = R.random_get_zero_to_one();
    if !(f >= 0 && f < 1) return 7;
    state: R.Random_State;
    a := R.within_range(*state,-1e308,1e308);
    if !(a >= -1e308 && a <= 1e308) return 8;
    b := R.random_get_within_range(*state,-3e38,3e38);
    if !(b >= -3e38 && b <= 3e38) return 9;
    return 0;
}
#assert #run probe(12) == 0;
main :: () -> s32 { return probe(12); }
"#,
        &[],
        false,
    );
}

#[test]
fn bit_scan_enum_flags() {
    matrix(
        "bit_scan_enum_flags",
        r#"
#import "Bit_Operations";
Moves :: enum_flags u16 { A; B; TOP :: 0x8000; }
Signed :: enum_flags s8 { TOP :: 0x80; }
Wide :: enum_flags u64 { TOP :: 0x8000_0000_0000_0000; }
probe :: (moves: Moves, signed_bit: Signed, wide: Wide) -> s32 #no_context {
    first := bit_scan_forward(moves);
    last := bit_scan_reverse(moves);
    #assert type_of(first) == s32 && type_of(last) == s32;
    if first != 2 || last != 16 return 1;
    none: Moves;
    if bit_scan_forward(none) != 0 || bit_scan_reverse(none) != 0 return 2;
    if bit_scan_forward(signed_bit) != 8 || bit_scan_reverse(signed_bit) != 8 return 3;
    if bit_scan_forward(wide) != 64 || bit_scan_reverse(wide) != 64 return 4;
    return 0;
}
#assert #run probe(Moves.B | .TOP, .TOP, .TOP) == 0;
signed_words :: (high: s64, mixed: s32) -> s32 {
    if bit_scan_reverse(cast(s8) -1) != 8 || bit_scan_reverse(cast(s16) -1) != 16 return 8;
    if bit_scan_forward(cast(s8) -128) != 8 || bit_scan_forward(cast(s16) -32768) != 16 return 9;
    if bit_scan_reverse(4) != 3 return 10;
    if bit_scan_forward(high) != 64 || bit_scan_reverse(high) != 64 return 5;
    if bit_scan_forward(mixed) != 3 || bit_scan_reverse(mixed) != 32 return 6;
    negative: int = -1;
    if bit_scan_forward(negative) != 1 || bit_scan_reverse(negative) != 64 return 7;
    return 0;
}
#assert #run signed_words(-9223372036854775808, -2147483644) == 0;
main :: () -> s32 {
    result := signed_words(-9223372036854775808, -2147483644);
    if result != 0 return result;
    return probe(Moves.B | .TOP, .TOP, .TOP);
}
"#,
        &[],
        false,
    );
}

#[test]
fn byte_swap_in_place() {
    matrix(
        "byte_swap_in_place",
        r#"
#import "Bit_Operations";
Header :: struct { lba: u64; revision: u32; flags, reserved: u16; }
Tag :: enum s16 { LOW :: 128; }
HIGH :: #run byte_swap(Tag.LOW);
#assert type_of(HIGH) == Tag && cast(s16) HIGH == -32768;
probe :: () -> s32 #no_context {
    header := Header.{0x0123456789abcdef, 0x12345678, 0x89ab, 0x55aa};
    p := *header;
    byte_swap_in_place(*p.flags);
    if header.flags != 0xab89 || header.reserved != 0x55aa || header.revision != 0x12345678 return 1;
    byte_swap_in_place(*p.revision);
    byte_swap_in_place(*p.lba);
    if header.revision != 0x78563412 || header.lba != 0xefcdab8967452301 return 2;
    if header.flags != 0xab89 || header.reserved != 0x55aa return 3;

    a: s16 = -0x7fff;
    b: s32 = 0x012345e7;
    c: s64 = -0x7fff_ffff_ffff_fffe;
    ptr := *a;
    byte_swap_in_place(ptr);
    byte_swap_in_place(*b);
    byte_swap_in_place(*c);
    if a != 0x0180 || b != -0x18badcff || c != 0x0200_0000_0000_0080 return 4;
    d: s8 = -128;
    byte_swap_in_place(*d);
    if d != -128 || byte_swap(HIGH) != .LOW return 5;

    // Compare bytes, not floating-point values: negative zero and a NaN payload.
    sign: u32 = 0x80000000;
    payload: u64 = 0xfff0_1020_3344_5566;
    x := byte_swap((cast(*float32) *sign).*);
    y := byte_swap((cast(*float64) *payload).*);
    #assert type_of(x) == float32 && type_of(y) == float64;
    if (cast(*u32) *x).* != 0x80 || (cast(*u64) *y).* != 0x6655_4433_2010_f0ff return 6;
    byte_swap_in_place(*y);
    if (cast(*u64) *y).* != payload return 7;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        false,
    );
}

#[test]
fn byte_swap_in_place_using_except() {
    matrix(
        "byte_swap_in_place_using_except",
        r#"
using,except(byte_swap_in_place) _ :: #import "Bit_Operations";
B :: #import "Bit_Operations";
Codeword :: enum u16 { A :: 0x80f2; }
Header :: struct { revision: u32; word: Codeword; }
Triple :: struct { a, b, c: u8; }
byte_swap :: (v: Triple) -> Triple { return .{v.c, v.b, v.a}; }
reverse :: (p: *$T) { p.* = byte_swap(p.*); }
probe :: () -> s32 {
    #assert !#exists(byte_swap_in_place);
    header := Header.{0x12345678, .A};
    {
        byte_swap_in_place :: (value: *$T) { value.revision = byte_swap(value.revision); }
        byte_swap_in_place(*header);
    }
    if header.revision != 0x78563412 return 1;
    B.byte_swap_in_place(*header.revision);
    if header.revision != 0x12345678 return 2;
    #insert -> string { return "header.word = byte_swap(header.word);"; }
    if cast(u16) header.word != 0xf280 return 3;
    B.byte_swap_in_place(*header.word);
    if header.word != .A return 4;
    octet: u8 = 0xfe;
    triple := Triple.{1, 2, 3};
    reverse(*octet);
    reverse(*triple);
    if octet != 0xfe || triple.a != 3 || triple.c != 1 return 5;
    if byte_swap(1) != 0x0100 || byte_swap(0x10000) != 0x100 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        false,
    );
}

#[test]
fn typed_arguments() {
    matrix(
        "typed_arguments",
        r#"
C :: #import "Command_Line"; #import "Basic";
Mode :: enum u64 { OFF; _; ON :: 0x8000000000000000; }
Args :: struct { flag := true; level: Mode; weight: float; }
verify :: (argv: []string) -> s32 {
    ok, opt, supplied, rest := C.parse_arguments(Args, args=argv);
    if !ok return 1;
    defer { for rest free(it); array_free(rest); }
    if opt.flag || opt.level != .ON || opt.weight != 1.25 return 2;
    if !supplied.weight || !supplied.flag || !supplied.level return 3;
    if rest.count != 1 || rest[0] != "--flag" return 4;
    return 0;
}
capture :: (message: string, data: *void, info: Log_Info) {
    if info.common_flags & .ERROR && message == "Command_Line: invalid value '_' for option 'level'" {
        (cast(*bool) data).* = true;
    }
}
explicit :: () -> s32 {
    seen := false;
    c := context;
    c.logger = capture;
    c.logger_data = *seen;
    push_context c {
        ok, _, _, _ := C.parse_arguments(Args, args=string.["--level=_"]);
        if ok || !seen return 6;
    }
    return verify(string.["--flag", "no", "--level=on", "-weight", "1.25", "--", "--flag"]);
}
#assert #run explicit() == 0;
main :: () -> s32 {
    #if OS != .WASM {
        ok, opt, supplied, rest := C.parse_arguments(Args);
        if !ok || !supplied.level || opt.level != .ON || rest.count != 0 return 5;
    }
    return explicit();
}
"#,
        &["--level=on"],
        false,
    );
}

#[test]
fn command_line_help_triggers_affect_only_the_requested_listing() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let scratch = TestRoot::new("command-line-help-triggers");
    fs::write(
        scratch.join("case.jai"),
        r#"
C :: #import "Command_Line";
Args :: struct { quiet: bool; @"?Suppress output" }
main :: () {
    C.show_help(Args, C.Default_Argument_Flags, help_triggers = []);
    C.show_help(Args, C.Default_Argument_Flags, .["Options:"], help_triggers = .["usage", "?"]);
    C.show_help(Args, C.Default_Argument_Flags, .[]);
    C.parse_arguments(Args, args = .["-?"]);
}
"#,
    )
    .unwrap();
    let out = success(
        Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(&scratch)
            .env("JAI_MODULES_DIR", repo.join("modules"))
            .args(["run", "case.jai", "-j", "1", "-quiet", "-no_color"]),
    );
    let help = String::from_utf8(out).unwrap();
    let rows: Vec<_> = help.lines().collect();
    assert_eq!(rows.len(), 8, "{help}");
    assert!(rows[0].starts_with("--quiet [=bool]"));
    assert!(rows[0].ends_with("] Suppress output"), "{help}");
    assert_eq!(rows[1], "Options:");
    assert!(rows[2].starts_with("--usage, --?"));
    assert_eq!(rows[3], rows[0]);
    assert!(rows[4].starts_with("--help, --HELP, --?"));
    assert_eq!(rows[4..6], rows[6..]);
}

#[test]
fn command_line_help_formats_numeric_enum_defaults_by_backing_signedness() {
    let repo = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let scratch = TestRoot::new("command-line-help-enum-defaults");
    fs::write(
        scratch.join("case.jai"),
        r#"
C :: #import "Command_Line";
Mode :: enum u64 { ZERO; TOP :: 0x8000000000000000; _; }
Signed_Mode :: enum s64 { ZERO; }
Args :: struct {
    named: Mode = .TOP;
    unsigned_mode: Mode = 0x8000000000000001;
    signed_mode: Signed_Mode = -9223372036854775807;
}
main :: () { C.show_help(Args, C.Default_Argument_Flags, .[]); }
"#,
    )
    .unwrap();
    let out = success(
        Command::new(env!("CARGO_BIN_EXE_jai"))
            .current_dir(&scratch)
            .env("JAI_MODULES_DIR", repo.join("modules"))
            .args(["run", "case.jai", "-j", "1", "-quiet", "-no_color"]),
    );
    let help = String::from_utf8(out).unwrap();
    for (option, default) in [
        ("--named <Mode>", "[default=TOP]"),
        ("--unsigned_mode <Mode>", "[default=9223372036854775809]"),
        (
            "--signed_mode <Signed_Mode>",
            "[default=-9223372036854775807]",
        ),
    ] {
        assert!(
            help.lines()
                .any(|line| line.starts_with(option) && line.contains(default)),
            "missing {option} {default} in {help}"
        );
    }
}

#[test]
fn scoped_console_and_captured_vars() {
    matrix(
        "scoped_console_and_captured_vars",
        r#"
#import "Basic";
C :: #import "Print_Color"; P :: #import "Print_Vars";
hits: s32;
inner :: () {
    print("X");
    C.with_console_color(.BLUE, print("Y"));
    C.print_color("Q", color=.GREEN, to_standard_error=true);
    print("Z"); hits += 1;
}
main :: () -> s32 {
    C.with_console_color(.RED, inner(), .BOLD);
    a := 2; b := 5;
    P.print_vars(a, b, a + b);
    P.print_vars();
    return hits - 1;
}
"#,
        &[],
        true,
    );
}

#[test]
fn memory_icon() {
    matrix(
        "memory_icon",
        r#"
I :: #import "Ico_File"(MAX_DECODE_PIXELS=1); #import "Basic";
probe :: () -> s32 {
    pixel := u8.[1,2,3,255];
    image := I.Ico_Image.{1,1,pixel};
    bytes := I.create_ico_file(image,.DIB,false);
    if bytes.count == 0 return 1;
    defer free(bytes);
    frames, ok := I.read_ico_data(bytes, false);
    if !ok return 2;
    defer I.free_ico_images(*frames);
    if frames.count != 1 || frames[0].width != 1 || frames[0].pixels[2] != 3 return 3;
    pair := I.Ico_Image.[image,image];
    two := I.create_ico_file(pair,.DIB,false);
    if two.count == 0 return 4;
    defer free(two);
    denied, admitted := I.read_ico_data(two, false);
    if admitted || denied.count != 0 return 5;
    bytes.data[4] = 2;  // A second directory entry was never encoded.
    bad, accepted := I.read_ico_data(bytes, false);
    if accepted || bad.count != 0 return 6;
    return 0;
}
#assert #run probe() == 0;
main :: () -> s32 { return probe(); }
"#,
        &[],
        false,
    );
}
