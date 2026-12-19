#!/usr/bin/env python3
"""Exercise installed standard library modules through ordinary, demand-driven Jai callers."""

import argparse
import collections
import concurrent.futures
import json
import os
import platform
import signal
import subprocess
import sys
import tempfile
import uuid
from pathlib import Path

# Independent consumers, not a census of declarations found in today's compiler.
# Use a complete program for compile-time consumers, otherwise just the main body.
DEMAND_PROBES = {
    'Atomics': 'x: s32; M.atomic_increment(*x);',
    'Autorun': 'M.run_build_result_of_workspace(0);',
    'Base64': 's, ok := M.base64_decode("YQ==");',
    'Base64_Encode': 's := M.base64_encode("a", context.allocator);',
    'Basic': 'a: [..] int; M.remember_allocators(*a); M.array_add(*a, 42); M.array_reset(*a);',
    'Bindings_Generator': 'opts: M.Generate_Bindings_Options; M.generate_bindings(opts, "out.jai");',
    'Bit_Array': 'b: M.Bit_Array; M.init_bit_array(*b, 3); for <x, i: *b { if x continue; if i == 0 break; }',
    'Bit_Operations': """check_bits :: () -> bool {
        pos: s32 = M.bit_scan_forward(cast(u64)12);
        value: u16 = 0x1234; M.byte_swap_in_place(*value);
        return pos == 3 && M.popcount(cast(u64)12) == 2 && value == 0x3412;
    } #assert #run check_bits(); main :: () {}""",
    'Bucket_Array': 'b: M.Bucket_Array(int, 2); ptr, loc := M.find_and_occupy_empty_slot(*b); ptr.* = 17;',
    'BuildCpp': 'M.build_cpp_static_lib("sample", "sample.c");',
    'Check': 'M.check_typechecked_message(null, null);',
    'Clipboard': 'M.os_clipboard_set_text("clip");',
    'Code_Visit': """#import "Compiler"; #import "Basic";
        seen, exits, foreign_edges: int;
        verify :: () -> bool {
            call: Code_Procedure_Call; call.node.kind = .PROCEDURE_CALL;
            written, projection: Code_Node; written.kind = .IDENT; written.location.l0 = 7; projection.kind = .IDENT; projection.location.l0 = 9;
            call.procedure_expression = *written;
            call.resolved_procedure_expression = *projection;
            expansion: Code_Block; expansion.node.kind = .BLOCK; expansion.node.location.l0 = 9;
            call.macro_expansion_block = *expansion;
            insertion: Code_Directive_Insert; insertion.base.kind = .DIRECTIVE_INSERT;
            insertion.expression = *call.node; insertion.expansion = *projection;
            args: [1]Code_Argument; args[0].expression = *written;
            sorted: [1]*Code_Node; sorted[0] = *projection;
            call.arguments_unsorted = args;
            call.arguments_sorted = sorted;
            M.visit_pre_and_postorder(*insertion.base, #code {
                if it.location.l0 == 9 foreign_edges += 1;
                if it.location.l0 == 7 { if preorder seen += 1; else exits += 1; }
            });
            return seen == 2 && exits == 2 && foreign_edges == 0;
        }
        #assert #run verify(); main :: () {}""",
    'Color_Interpolation': """#import "Math";
        check_rgb :: () -> bool {
            color: Vector3 = M.hsv_to_rgb(.{210, 1, .5});
            return color.x == 0 && color.y == .25 && color.z == .5;
        } #assert #run check_rgb(); main :: () {}""",
    'Command_Line': 'Options :: struct { port: s32; } args := string.["--port=80"]; ok, opt, present, rest := M.parse_arguments(Options, args=args);',
    'Compiler': 'version_ok :: () -> bool { v: M.Version_Info; desc := M.compiler_get_version_info(*v); return v.major == 0 && v.minor == 2 && v.micro == 30; } #assert #run version_ok(); main :: () {}',
    'Crc': 'x := M.crc32("123456789");',
    'Curl': 'handle := M.curl_easy_init(); if handle != null M.curl_easy_cleanup(handle);',
    'Darwin': 'argc := M._NSGetArgc();',
    'Debug': 'M.breakpoint();',
    'Default_Allocator': 'p := M.allocator_proc(.ALLOCATE, 8, 0, null, null); M.allocator_proc(.FREE, 0, 8, p, null);',
    'Default_Metaprogram': '#import "Compiler"; main :: () { opts: Build_Options; M.apply_cli_release(*opts); }',
    'File': 'f, ok := M.file_open("fixture"); if ok M.file_close(*f);',
    'File_Utilities': 'a := M.file_list(".");',
    'File_Watcher': 'w: M.File_Watcher(int); M.add_directories(*w, ".");',
    'Flat_Pool': 'p: M.Flat_Pool; a := M.get(*p, 12); M.reset(*p); M.fini(*p);',
    'Float16': 'x := M.float16_to_float32(1);',
    'GL': 'maj, min := M.gl_get_version();',
    'Gamepad': 'M.init_gamepad(); M.update_gamepad();',
    'GetRect': 'M.ui_init();',
    'GetRect_LeftHanded': 'M.ui_init();',
    'Hash': 'h := M.djb2_hash("abc");',
    'Hash_Table': 't: M.Table(string, int); M.table_set(*t, "k", 42); for *v, k: *t { if v.* == 42 break; continue; } M.deinit(*t);',
    'Ico_File': 'a := M.create_ico_file_from_bitmap_data("bytes");',
    'ImGui': 'v := M.GetVersion();',
    'Input': 'M.update_window_events();',
    'IntroSort': 'cmp :: (a, b: int) -> int { return a-b; } a := int.[2,1]; M.intro_sort(a, cmp);',
    'Jai_Lexer': 'l: M.Lexer; M.set_input_from_string(*l, "abc"); t := M.peek_next_token(*l); M.eat_token(*l);',
    'Iprof': 'p := M.get_plugin();',
    'Keymap': '#import "Input"; main :: () { s: M.Keymap_Set; defer M.deinit(*s); if M.load_from_file(*s, "mode", "bindings.txt") { event: Event; M.handle_event(*s, event); } }',
    'Linux': 'fd := M.epoll_create1(0);',
    'Machine_X64': 'sse := M.has_feature(.SSE2);',
    'Mail': 'server: M.Mail_Server; message: M.Mail_Message; sent := M.mail_send(server, message);',
    'Memory': 'x: int = 42; y: int; M.copy(*y, *x, size_of(int));',
    'Math': 'm := M.inverse(M.Matrix3_Identity);',
    'Metaprogram_Plugins': 'a := string.["--"]; ok, plugins, rest := M.parse_plugin_arguments(a);',
    'Objective_C': 'cls := M.objc_getClass("NSObject");',
    'POSIX': 'e := M.errno();',
    'PCG': 's: M.PCG_State; M.random_seed(*s, 42);',
    'Platform': """#assert type_of(M.HOST_OS) == type_of(OS);
        #assert type_of(M.HOST_CPU) == type_of(CPU);
        main :: () {}""",
    'Pool': 'p: M.Pool; a := M.get(*p, 12); M.reset(*p); M.release(*p);',
    'Preload': 'p := M.default_allocator_proc(.ALLOCATE, 8, 0, null, null); M.default_allocator_proc(.FREE, 0, 8, p, null);',
    'Print_Color': 'M.print_color("text");',
    'Print_Vars': 'x := 7; M.print_vars(x);',
    'Process': 'r := M.break_command_into_strings("a b"); M.free_parsed_command(r);',
    'Program_Print': '#import "Basic"; main :: () { b: String_Builder; M.print_expression(*b, null); }',
    'Random': 'f: float32 = M.random_get_zero_to_one();',
    'Reflection': 'E :: enum { A; } v, ok := M.enum_name_to_value(E, "A");',
    'Relative_Pointers': 'r: M.Relative_String(s16); s := M.decode(*r);',
    'Remap_Context': 'c := M.remap_context();',
    'Runtime_Support': 'M.write_strings("a", "b");',
    'Runtime_Support_Crash_Handler': 'M.init();',
    'SDL': 'M.SDL_Init(0); M.SDL_Quit();',
    'Simp': 'f := M.get_font_at_size(".", "test.ttf", 16); M.prepare_text(f, "Wi"); M.release_font(f);',
    'Sloppy_Math': 'x := M.min_of_type(s8);',
    'Socket': 'ok, a, b := M.socket_pair();',
    'Sort': 'cmp :: (a, b: int) -> int { return a-b; } a := int.[2,1]; M.quick_sort(a, cmp);',
    'Srgb': 'x := M.srgb_to_linear(cast(float64) 0.5);',
    'String': 's, ok := M.join("a", "b", separator="/");',
    'System': 'n := M.get_username();',
    'Tagged_Union': 'u: M.Tagged_Union(int, string); M.set(*u, cast(int) 3);',
    'Text_File_Handler': 'h: M.Text_File_Handler; M.start_from_memory(*h, "input", "input", "line"); s, ok := M.consume_next_line(*h);',
    'Thread': 't: M.Thread; run :: (t: *M.Thread) -> s64 { return 7; } M.thread_init(*t, run);',
    'Treemap': 't: M.Treemap; root := M.add_node(*t, "r"); child := M.add_node(*t, "c", root); child.size = 3; d := M.init_treemap_display(*t); M.recompute_if_dirty(*d, .{100, 40}); M.deinit_treemap_display(*d); M.deinit_treemap(*t);',
    'Unicode': 's := "abc"; c, status := M.utf8_next_character(*s);',
    'Unmapping_Allocator': 'a := M.get_unmapping_allocator(); p := a.proc(.ALLOCATE, 17, 0, null, a.data); a.proc(.FREE, 0, 17, p, a.data);',
    'Vulkan': """surface: M.VkSurfaceKHR;
        #if OS == .WINDOWS {
            info: M.VkWin32SurfaceCreateInfoKHR; M.vkCreateWin32SurfaceKHR(null, *info, null, *surface);
        } else #if OS == .MACOS {
            info: M.VkMetalSurfaceCreateInfoEXT; M.vkCreateMetalSurfaceEXT(null, *info, null, *surface);
        } else {
            info: M.VkXlibSurfaceCreateInfoKHR; M.vkCreateXlibSurfaceKHR(null, *info, null, *surface);
        }""",
    'Wav_File': 'w := M.load_wav_file("RIFF");',
    'Window_Creation': 'w := M.create_window(80, 60, "gate");',
    # Window_Type is a handle and sentinel; it has no procedures.
    'Window_Type': 'w: M.Window_Type = M.INVALID_WINDOW;',
    'Windows': 'n := M.GetCurrentProcessId();',
    'Windows_Registry': 'bytes: u32; status := M.RegGetValueW(M.HKEY_CURRENT_USER, null, null, M.RRF_RT_REG_SZ, null, null, *bytes);',
    'Windows_Resources': 'ok := M.set_icon_by_filename("app.exe", "icon.ico");',
    'Windows_Utf8': 's, ok, n := M.utf8_to_wide("abc");',
    'X11': 'd := M.XOpenDisplay(null); M.XCloseDisplay(d);',
    'executable_formats': 'ok, elf := M.parse_elf("ELF");',
    'freetype': 'library: M.FT_Library; M.FT_Init_FreeType(*library); M.FT_Done_FreeType(library);',
    'macos': 'argv := M._NSGetArgv();',
    'Window_Creation/Native': 'key := M.current_graphics_context_key();',
    'Sound_Player': 'player: M.Sound_Player; frames: [4]s16; ok := M.mix_sound_player(*player, frames);',
    'Protocol_For_Memory_Visualization': 'info: M.Memory_Debugger_Version_Info; info.tag = .RESET_AND_TELL_VERSION; info.version = M.VIS_PROTOCOL_VERSION;',
    'Shared_Memory_Channel': 'ok, reader := M.reader_create_channel("gate", 4096); if ok M.reader_release_channel(*reader);',
    'Icon': 'main :: () {} #run { state: M.My_Plugin; M.message(*state, null); }',
    'dxgi': 'factory: *void; hr := M.CreateDXGIFactory1(null, *factory);',
    'd3d11': 'device: *M.ID3D11Device; hr := M.D3D11CreateDevice(null, .WARP, null, .NONE, null, 0, M.D3D11_SDK_VERSION, *device, null, null);',
    'd3d12': 'device: *void; hr := M.D3D12CreateDevice(null, .LEVEL_11_0, null, *device);',
    'd3d_compiler': 'code, warnings, hr := M.D3DCompileFromFile("gate.hlsl", .[], null, "paint", "ps_5_0", 0, 0);',
    'dxc_compiler': 'args: M.Dxc_Shader_Compiler_Args; bytes, message, hr := M.DXC_Compile_With_Diagnostics(args);',
    'macos/Toolchain': 'path, ok := M.get_macos_sdk_path();',
    'Objective_C/Foundation': 'text := M.NSString.getTempString("gate");',
    'Objective_C/AppKit': 'app := M.NSApplication.sharedApplication();',
    'Metal': 'device := M.MTLCreateSystemDefaultDevice();',
    'Metal/Window': """Metal :: #import "Metal";
        W :: #import "Window_Creation";
        main :: () {
            window, layer := M.create_metal_window(320, 200, "gate");
            if !window return;
            defer W.destroy_window(window);
            if W.set_window_size(window, 400, 240) {
                pixels := Metal.CAMetalLayer.drawableSize(layer);
            }
        }""",
    'MacOS_Bundler': 'ok := M.create_app_bundle("Gate", "program");',
    'md5': 'digest := M.md5("abc");',
    'meow_hash': 's: M.meow_state; M.MeowBegin(*s, M.MeowDefaultSeed);',
    'rpmalloc': 'M.rpmalloc_allocator_proc(.STARTUP, 0, 0, null, null); p := M.rpmalloc_allocator_proc(.ALLOCATE, 16, 0, null, null); M.rpmalloc_allocator_proc(.FREE, 0, 16, p, null); M.rpmalloc_allocator_proc(.SHUTDOWN, 0, 0, null, null);',
    'stb_image': 'x,y,n: s32; p := M.stbi_load_from_memory(null, 0, *x, *y, *n, 4); M.stbi_image_free(p);',
    'stb_image_resize': 'a,b: u8; M.stbir_resize_uint8(*a, 1, 1, 1, *b, 1, 1, 1, 1);',
    'stb_image_write': 'a: float32; M.stbi_write_hdr_to_func(null, null, 1, 1, 1, *a);',
    'stb_vorbis': 'e: s32; v := M.stb_vorbis_open_memory(null, 0, *e, null); M.stb_vorbis_close(v);',
    'xxHash': 'h := M.XXH64("abc".data, 3);',
}

# Keep declaration checks for Windows and Windows_Utf8 on other targets.
# Windows_Resources now needs real file services, unavailable on wasm64.
HOST = {
    'Autorun',
    'Bindings_Generator',
    'BuildCpp',
    'Check',
    'Default_Metaprogram',
    'Iprof',
    'Metaprogram_Plugins',
    'Program_Print',
}
NATIVE = {
    'Window_Creation/Native',
    'macos/Toolchain',
    'Shared_Memory_Channel',
    'Windows_Resources',
    'Curl',
    'Mail',
    'Clipboard',
    'File',
    'File_Utilities',
    'File_Watcher',
    'Gamepad',
    'GetRect',
    'GetRect_LeftHanded',
    'GL',
    'ImGui',
    'Input',
    'Keymap',
    'Process',
    'SDL',
    'Simp',
    'Socket',
    'System',
    'Thread',
    'Unmapping_Allocator',
    'Vulkan',
    'Window_Creation',
    'rpmalloc',
}
ALIASES = {'macOS': 'macos', 'macOS/Toolchain': 'macos/Toolchain'}
SYSTEMS = {
    'Icon': {'WINDOWS'},
    'dxgi': {'WINDOWS'},
    'd3d11': {'WINDOWS'},
    'd3d12': {'WINDOWS'},
    'd3d_compiler': {'WINDOWS'},
    'dxc_compiler': {'WINDOWS'},
    'MacOS_Bundler': {'MACOS'},
    'Objective_C/Foundation': {'MACOS'},
    'Objective_C/AppKit': {'MACOS'},
    'Metal': {'MACOS'},
    'Metal/Window': {'MACOS'},
    'Linux': {'LINUX'},
    'X11': {'LINUX'},
    'POSIX': {'LINUX', 'MACOS'},
    'Darwin': {'MACOS'},
    'macos': {'MACOS'},
    'Objective_C': {'MACOS'},
    'Windows_Registry': {'WINDOWS'},
}
PORTABLE = (
    DEMAND_PROBES.keys()
    - HOST
    - NATIVE
    - SYSTEMS.keys()
    - {'Machine_X64'}
    - {'Code_Visit', 'Compiler', 'Windows', 'Windows_Utf8'}
)
# CLI name, Jai OS, Jai CPU. Keep the original Linux runner aliases.
TARGET = {
    'x64': ('linux-x64', 'LINUX', 'X64'),
    'arm64': ('linux-arm64', 'LINUX', 'ARM64'),
    'wasm64': ('wasm64', 'WASM', 'CUSTOM'),
    'windows-x64': ('windows-x64', 'WINDOWS', 'X64'),
    'windows-arm64': ('windows-arm64', 'WINDOWS', 'ARM64'),
    'macos-x64': ('macos-x64', 'MACOS', 'X64'),
    'macos-arm64': ('macos-arm64', 'MACOS', 'ARM64'),
}


def compiler_host(jai, root):
    # The default workspace targets the compiler process, not necessarily
    # Python's architecture. Check Platform independently in the demand rows.
    source = (
        '#import "Basic";\nM :: #import "Platform";\n'
        '#assert OS == M.HOST_OS && CPU == M.HOST_CPU;\nmain :: () {}\n'
    )
    for name, (_, system, cpu) in TARGET.items():
        if system != 'WASM':
            source += (
                f'#if OS == .{system} && CPU == .{cpu} '
                f'{{ #run print("compiler-host:{name}\\n"); }}\n'
            )
    (root / 'host.jai').write_text(source, encoding='utf-8')
    probe = command([jai, 'check', 'host.jai', '-j', '1', '-no_color'], root)
    hosts = [
        line.removeprefix('compiler-host:')
        for stream in ('stdout', 'stderr')
        for line in probe.get(stream, '').splitlines()
        if line.startswith('compiler-host:')
    ]
    if (
        probe.get('rc') != 0
        or len(hosts) != 1
        or hosts[0] not in TARGET
        or hosts[0] == 'wasm64'
    ):
        raise ValueError(f'cannot determine compiler host: {probe}')
    return hosts[0], probe


def runners(host, system, machine):
    # A launcher can itself use emulation. Choose the runner for generated
    # programs separately, never using QEMU to infer compiler host facts.
    available = {'wasm64': 'node'}
    if system == 'linux':
        if machine.lower() in ('x86_64', 'amd64'):
            available.update(x64='direct', arm64='qemu-aarch64')
        elif machine.lower() in ('aarch64', 'arm64'):
            available['arm64'] = 'direct'
    elif (system, TARGET[host][1]) in (('win32', 'WINDOWS'), ('darwin', 'MACOS')):
        available[host] = 'direct'
        if system == 'win32' and machine.lower() in ('aarch64', 'arm64'):
            available['windows-arm64'] = 'direct'
    return available


# Each executable returns 0 for the specified outcome, never relying on Basic
# assertions (which can disappear in release). The cast probe additionally
# requires the fatal conversion diagnostic in checked mode.
RUN = {
    'Sound_Player.silence': (
        'Sound_Player',
        """player: M.Sound_Player;
        player.sampling_rate = 8000;
        frames := s16.[1,2,3,4];
        if !M.mix_sound_player(*player, frames) return 1;
        for frames if it != 0 return 2;
        return 0;""",
    ),
    'Memory.overlap': (
        'Memory',
        """probe :: () -> s32 {
            bytes := u8.[1,2,3,4,5];
            M.copy(null, null, 0);
            M.copy(bytes.data + 1, bytes.data, 4);
            if bytes[1] != 1 || bytes[4] != 4 return 1;
            M.copy(bytes.data, bytes.data + 1, 4);
            for i: 0..3 if bytes[i] != i+1 return 2;
            return 0;
        } #assert #run probe() == 0; main :: () -> s32 { return probe(); }""",
    ),
    'md5.retained': (
        'md5',
        """a := M.md5("abc"); b := M.md5("xyz");
        if a != "900150983cd24fb0d6963f7d28e17f72" || b != "d16fb36f0911f878998c136191af705e" return 1;
        return 0;""",
    ),
    'Float16.subnormal': (
        'Float16',
        'f := M.float16_to_float32(1); if f == 0.000000059604644775390625 return 0; return 1;',
    ),
    'Sloppy_Math.s8': (
        'Sloppy_Math',
        'if M.min_of_type(s8) == -128 return 0; return 1;',
    ),
    'cast.narrow': (
        '',
        """narrow :: (v: s32) -> u8 { return cast(u8) v; }
        main :: () -> s32 { if narrow(255) != 255 return 1; if narrow(300) == 44 return 0; return 2; }""",
    ),
    'Bit_Operations.scans': (
        'Bit_Operations',
        """if M.bit_scan_forward(cast(u32)0) != 0 || M.bit_scan_reverse(cast(u64)0) != 0 return 1;
        if M.bit_scan_forward(cast(u32)12) != 3 || M.bit_scan_reverse(cast(u64)12) != 4 return 2; return 0;""",
    ),
    'Math.trig': (
        'Math',
        'v := M.sin(cast(float64) 1); if v > 0.841470984807895 && v < 0.841470984807898 return 0; return 1;',
    ),
    'Math.matrix': (
        'Math',
        'm := M.Matrix3_Identity; m._22 = 4; ok, inv := M.inverse(m); if ok && inv._22 == 0.25 return 0; return 1;',
    ),
    'Hash_Table.zero': (
        'Hash_Table',
        't: M.Table(float64,int); M.table_set(*t, -0.0, 42); found, v := M.table_find(*t, 0.0); M.deinit(*t); if found && v == 42 return 0; return 1;',
    ),
    # Compare public traversal of the same operations in two fresh processes;
    # no particular slot order, hash function or key bits are prescribed.
    'Hash_Table.replay': (
        'Hash_Table',
        """t: M.Table(string,int); for v, i: string.["apple", "berry", "cherry", "date", "fig", "lime", "pear", "plum"] M.table_set(*t, v, i);
        for v, k: *t {write_string(k); write_string(";");} count := t.count; M.deinit(*t); if count != 8 return 1; return 0;""",
    ),
    'Bucket_Array.loops': (
        'Bucket_Array',
        """probe :: () -> s32 {
            b: M.Bucket_Array(int,2); defer M.bucket_array_reset(*b);
            first, keep := M.bucket_array_add(*b,1);
            old, gone := M.bucket_array_add(*b,2);
            for i:3..4 M.bucket_array_add(*b,i);
            for *x:*b { if x.* == 2 continue; x.* += 10; }
            n := 0; for <x:*b { n = n*100+x; if x == 13 break; }
            if n != 1413 return 1;
            for b if it == 2 { remove it; break; }
            if b.count != 3 || M.bucket_array_find_pointer(*b,old) return 2;
            p, _ := M.find_and_occupy_empty_slot(*b,false);
            if p != gone || p.* != 2 || M.bucket_array_find_pointer(*b,old) return 3;
            n = 0;
            for <*item,i:*b {
                n = n*10+i;
                if i > 0 { remove item; continue; }
                if item != keep return 4;
            }
            if n != 3210 || b.count != 1 || M.bucket_array_find_pointer(*b,first) != keep || keep.* != 11 return 5;
            return 0;
        } #assert #run probe() == 0; main :: () -> s32 { return probe(); }""",
    ),
    'stb_image.decode': (
        'stb_image',
        r"""ppm := "P6\n1 1\n255\nABC";
        x,y,n: s32; rgba := M.stbi_load_from_memory(ppm.data, xx ppm.count, *x, *y, *n, 4);
        if !rgba return 1; good := x == 1 && y == 1 && n == 3 && rgba[0] == 65 && rgba[1] == 66 && rgba[2] == 67 && rgba[3] == 255;
        M.stbi_image_free(rgba); if good return 0; return 2;""",
    ),
    'stb_image_resize.pixels': (
        'stb_image_resize',
        """src: u8 = 93; dst: [4]u8;
        if !M.stbir_resize_uint8(*src, 1, 1, 0, dst.data, 2, 2, 0, 1) return 1;
        for dst if it != 93 return 2; return 0;""",
    ),
    'stb_image_write.hdr': (
        'stb_image_write',
        """receive :: (cookie: *void, data: *void, size: s32) #c_call {
            count := cast(*int) cookie; if size > 0 && data count.* += size;
        }
        main :: () -> s32 { rgb := float32.[1,0,0]; n: int;
            if !M.stbi_write_hdr_to_func(receive, *n, 1, 1, 3, rgb.data) return 1;
            if n > 4 return 0; return 2; }""",
    ),
    'freetype.library': (
        'freetype',
        """f: M.FT_Library; if M.FT_Init_FreeType(*f) != 0 || !f return 1;
        major, minor, patch: s32; M.FT_Library_Version(f, *major, *minor, *patch);
        if M.FT_Done_FreeType(f) != 0 || major != 2 return 2; return 0;""",
    ),
    'stb_vorbis.invalid_stream': (
        'stb_vorbis',
        """s := "not an Ogg stream"; error: s32;
        v := M.stb_vorbis_open_memory(s.data, xx s.count, *error, null); if v { M.stb_vorbis_close(v); return 1; }
        if !error return 2; return 0;""",
    ),
    'engine.control': ('', 'return 71;'),
    'Preload.abi': (
        '',
        """#assert size_of(Log_Level) == 1 && cast(int) Log_Level.VERY_VERBOSE == 2;
        #assert cast(int) Allocator_Mode.STARTUP == 3 && cast(int) Allocator_Mode.CAPS == 10;
        #assert size_of(Operating_System_Tag) == 4 && cast(int) Operating_System_Tag.WASM == 11;
        #assert size_of(CPU_Tag) == 4 && cast(int) CPU_Tag.ARM64 == 4;
        main :: () -> s32 {return 0;}""",
    ),
}
for pool in ('Pool', 'Flat_Pool'):
    RUN[pool + '.storage'] = (
        pool,
        f"""p: M.{pool}; defer M.fini(*p); a := cast(*u8) M.get(*p, 12); if !a return 1;
        a[11] = 71; b := cast(*u8) M.get(*p, 16); if !b return 2; b[0] = 99;
        good := a[11] == 71 && b[0] == 99; M.reset(*p); c := cast(*u8) M.get(*p, 12); if !c return 4; c[11] = 51; good = good && c[11] == 51; if good return 0; return 3;""",
    )

# No proxy/default imports. Linkage to an unadvertised native or entropy
# service fails instantiation, even if the body would not call it on this run.
WASM_RUNNER = """const fs = require('node:fs');
const module_ = new WebAssembly.Module(fs.readFileSync(process.argv[2]));
const instance = new WebAssembly.Instance(module_, { env: {
  exit(code) { process.exit(Number(code)); },
  wasm_debug_break() { throw new Error('guest debug break'); },
  wasm_write_string(count, ptr, stderr) {
    const bytes = Buffer.from(instance.exports.memory.buffer, Number(ptr), Number(count));
    (stderr ? process.stderr : process.stdout).write(bytes);
  }
}});
process.exitCode = Number(instance.exports.main(0, 0n));
"""


def command(argv, cwd):
    argv = list(map(str, argv))
    try:
        proc = subprocess.Popen(
            argv,
            cwd=cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=os.name != 'nt',
        )
    except OSError as err:
        return {'argv': argv, 'error': str(err)}
    try:
        stdout, stderr = proc.communicate(timeout=30)
    except subprocess.TimeoutExpired:
        if os.name == 'nt':
            proc.kill()
        else:
            os.killpg(proc.pid, signal.SIGKILL)
        try:
            stdout, stderr = proc.communicate(timeout=5)
        except subprocess.TimeoutExpired as err:
            # A descendant may still hold the pipe handles.
            stdout, stderr = err.stdout or b'', err.stderr or b''
            proc.wait()
        return {
            'argv': argv,
            'error': 'timeout (30s)',
            'stdout': stdout.decode(errors='replace'),
            'stderr': stderr.decode(errors='replace'),
        }
    return {
        'argv': argv,
        'rc': proc.returncode,
        'stdout': stdout.decode(errors='replace'),
        'stderr': stderr.decode(errors='replace'),
    }


def applicable(name, target, host):
    _, system, cpu = TARGET[target]
    name = ALIASES.get(name, name)
    if name in SYSTEMS:
        return system in SYSTEMS[name]
    if name in HOST:
        return target == host
    if name == 'Machine_X64':
        return cpu == 'X64'
    return not (target == 'wasm64' and name in NATIVE)


def stamp(path, ns, *, follow_symlinks=True):
    os.utime(path, ns=(ns, ns), follow_symlinks=follow_symlinks)
    if path.lstat().st_mtime_ns != ns:
        raise ValueError(
            f'file timestamp probe requires a high-resolution volume: {path}'
        )


def run_case(case, jai, root, host, available):
    target, mode, kind, name, source = case
    with tempfile.TemporaryDirectory(
        dir=root,
        prefix='测试 ' if name in ('Basic.hosted', 'Process.windows') else 'tmp',
    ) as work:
        wd = Path(work)
        if name == 'Shared_Memory_Channel.host':
            # Both the initial exchange and the endpoint sent over it must
            # be private to this case, in #run and at runtime.
            next_name = 'jai-' + uuid.uuid4().hex
            for endpoint, replacement in (
                ('jai-channel-host-exchange', 'jai-' + uuid.uuid4().hex),
                ('jai-channel-host-next', next_name),
            ):
                if source.count(endpoint) != 1:
                    raise ValueError(f'channel fixture needs one {endpoint}')
                source = source.replace(endpoint, replacement)
        (wd / 'main.jai').write_text(source + '\n', encoding='utf-8')
        if name in ('d3d_compiler.file', 'd3d11.compute'):
            shader = MODULES / (
                'd3d11/tests/tile.hlsl'
                if name == 'd3d11.compute'
                else 'd3d_compiler/tests/色 🟢.hlsl'
            )
            (wd / shader.name).write_bytes(shader.read_bytes())
        elif name in ('File.metadata', 'File_Utilities.host_walk'):
            asset = wd / 'walk' / '中' / 'one.bin'
            asset.parent.mkdir(parents=True)
            asset.write_bytes(b'asset')
        elif name == 'File_Utilities.visit_time':
            directory = wd / 'times' / 'dir'
            directory.mkdir(parents=True)
            file = directory.with_name('file')
            file.touch()
            stamp(file, 1_700_000_000_123_456_000)
            stamp(directory, 1_700_000_001_875_000_000)
        elif name == 'File_Utilities.visit_link_time':
            link = wd / 'links' / 'dangling'
            link.parent.mkdir()
            link.symlink_to('absent')
            stamp(link, 1_700_000_002_625_000_000, follow_symlinks=False)
        args = [
            jai,
            'build' if kind == 'run' or mode == 'release' else 'check',
            'main.jai',
            '-j',
            '1',
            '-target',
            TARGET[target][0],
            '-no_color',
            '-quiet',
        ]
        if mode == 'release':
            args.append('-release')
        if kind == 'wasm-import-policy' or (
            target == 'wasm64' and kind == 'demand' and name in PORTABLE
        ):
            args += ['-import_dir', root / 'deny']
        exe = wd / ('program.exe' if TARGET[target][1] == 'WINDOWS' else 'program')
        if kind == 'run':
            args += ['-o', exe]
        build = command(args, wd)
        row = {
            'target': target,
            'mode': mode,
            'kind': kind,
            'name': name,
            'source': source,
            'build': build,
        }
        if 'error' in build:
            return dict(row, status='error')
        if not applicable(name, target, host):
            if kind == 'import' and name in (
                'POSIX',
                'Darwin',
                'File',
                'File_Utilities',
                'Process',
            ):
                marker = f'module `{name}` is unavailable on `'
                if build['rc'] == 0 or marker not in build['stderr']:
                    return dict(
                        row, status='fail', detail=f'expected target guard for {name}'
                    )
            return dict(row, status='not-applicable')
        if build['rc'] != 0:
            return dict(row, status='fail')
        if name == 'Shared_Memory_Channel.host' and build['stdout'] != next_name:
            return dict(row, status='fail', detail='unexpected channel output')
        if name == 'File.whole_file':
            path = wd / 'é host.bin'
            if not path.is_file() or path.read_bytes() != 'H\0中'.encode():
                return dict(row, status='fail', detail='missing or incorrect host file')
        if kind != 'run':
            return dict(row, status='pass')
        if not exe.is_file():
            return dict(
                row,
                status='error',
                detail='successful build did not produce the executable',
            )
        if target == 'wasm64':
            argv = ['node', root / 'guest.cjs', exe]
        elif available[target] == 'qemu-aarch64':
            argv = [os.environ.get('JAI_QEMU_AARCH64', 'qemu-aarch64')]
            if sdk := os.environ.get('JAI_AARCH64_SYSROOT'):
                argv += ['-L', sdk, '-E', 'LD_LIBRARY_PATH=' + str(Path(sdk) / 'lib')]
            argv.append(exe)
        else:
            argv = [exe]
        run_dir = wd
        if name == 'File.whole_file':
            run_dir = wd / 'runtime'
            run_dir.mkdir()
        elif name == 'Process.windows':
            child_dir = wd / 'child 猫'
            child_dir.mkdir()
            argv.append(child_dir)
        elif name == 'File_Utilities.junction':
            for directory in ('tree', 'other', 'out'):
                (wd / directory).mkdir()
            for link, destination in [(r'tree\loop', 'tree'), (r'out\child', 'other')]:
                setup = command(
                    ['cmd.exe', '/d', '/c', 'mklink', '/J', link, destination], wd
                )
                if setup.get('rc') != 0:
                    return dict(
                        row,
                        status='error',
                        fixture=setup,
                        detail=setup.get('error') or setup['stderr'] or setup['stdout'],
                    )
        first = command(argv, run_dir)
        row['execution'] = first
        if 'error' in first:
            return dict(row, status='error')
        if name == 'engine.control':
            return dict(
                row,
                status='pass' if first['rc'] == 71 else 'error',
                detail=f'expected exit 71, got {first["rc"]}',
            )
        good = first['rc'] == 0
        if good and name == 'File.whole_file':
            for directory, phase, marker in [
                (wd, 'host', 'H'),
                (run_dir, 'target', 'T'),
            ]:
                path = directory / f'é {phase}.bin'
                if not path.is_file() or path.read_bytes() != f'{marker}\0中'.encode():
                    return dict(
                        row, status='fail', detail=f'missing or incorrect {phase} file'
                    )
        if name == 'cast.narrow' and mode == 'checked':
            good = (
                first['rc'] != 0
                and 'cast bounds check failed: value 300 does not fit in `u8`'
                in first['stderr']
            )
        if good and name == 'Hash_Table.replay':
            second = command(argv, wd)
            row['replay'] = second
            if 'error' in second:
                return dict(row, status='error')
            output = first['stdout']
            good = (
                second['rc'] == 0
                and output == second['stdout']
                and sorted(output.split(';'))
                == [
                    '',
                    'apple',
                    'berry',
                    'cherry',
                    'date',
                    'fig',
                    'lime',
                    'pear',
                    'plum',
                ]
            )
        return dict(row, status='pass' if good else 'fail')


# These callers demand a host operation under #run, not just target code.
HOST_CALLERS = (
    'Basic/hosted',
    'File/whole_file',
    'File/metadata',
    'File_Utilities/host_walk',
    'File_Utilities/visit_time',
    'Process/host_command',
    'System/process',
)


ROOT = Path(__file__).resolve().parents[1]
MODULES = ROOT / 'modules'


def module_cases(callers):
    for caller in callers:
        module, test = caller.rsplit('/', 1)
        source = MODULES / module / 'tests' / f'{test}.jai'
        yield f'{module}.{test}', source.read_text(encoding='utf-8')


def module_runs(target, host, gui):
    yield from module_cases(('String/search_names', 'String/two_way'))
    if target == 'wasm64':
        return
    yield from module_cases(HOST_CALLERS)
    # The full mixer fixture also decodes Vorbis (native static provider).
    yield from module_cases(('Sound_Player/mixer', 'Shared_Memory_Channel/host'))
    yield from module_cases(('File_Utilities/paths',))
    # native_file uses the target's open handles in #run as well as main.
    if target == host:
        yield from module_cases(('File/native_file',))
    system = TARGET[target][1]
    if system == 'WINDOWS':
        yield from module_cases((
            'File_Utilities/windows',
            'File_Utilities/junction',
            'Process/windows',
            'dxgi/factory',
            'd3d11/warp',
            'd3d11/compute',
            'd3d12/warp',
            'd3d_compiler/file',
            'dxc_compiler/provider',
        ))
    else:
        yield from module_cases((
            'File_Utilities/posix_copy',
            'File_Utilities/visit_link_time',
        ))
    if system == 'MACOS':
        yield from module_cases((
            'Darwin/abi',
            'Darwin/events',
            'Darwin/fsevents',
            'Process/darwin',
            'Objective_C/foundation',
            'Objective_C/appkit',
            'Objective_C/dispatch',
            'Metal/properties',
        ))
        if target == host:
            yield from module_cases(('Objective_C/compile_time', 'macos/Toolchain/sdk'))

    if gui:
        if system == 'MACOS':
            yield from module_cases((
                'Objective_C/window',
                'Metal/window',
                'Window_Creation/darwin_events',
                'Window_Creation/darwin_file_drop',
            ))
        elif system == 'WINDOWS':
            yield from module_cases((
                'Window_Creation/windows_events',
                'Window_Creation/windows_drop',
                'dxgi/window',
            ))
        else:
            yield (
                'Window_Creation.x11',
                """W :: #import "Window_Creation";
main :: () -> s32 {
    window := W.create_window(240, 180, "gate");
    if !window return 1;
    if !W.destroy_window(window) return 2;
    return 0;
}""",
            )


# `check` has no -release flag. Demand release bodies and #run effects
# without requiring target link dependencies or a cross execution runner.
NO_OUTPUT = '\nGate :: #import "Compiler"; #run { o := Gate.get_build_options(); o.do_output = false; Gate.set_build_options(o); }'


def cases(targets, modes, host, *, gui=False):
    probes = DEMAND_PROBES | {
        alias: DEMAND_PROBES[name] for alias, name in ALIASES.items()
    }
    for t in targets:
        for name in sorted(probes):
            bare = f'#import "{name}";\nmain :: () {{}}'
            yield t, 'source', 'import', name, bare
            if t == 'wasm64' and name in PORTABLE:
                yield t, 'source', 'wasm-import-policy', name, bare
        for m in modes:
            for name, body in sorted(probes.items()):
                imp = f'#import "{name}";'
                prog = body if 'main ::' in body else f'main :: () {{ {body} }}'
                source = f'M :: {imp}\n{prog}'
                if name == 'Platform':
                    _, system, target_cpu = TARGET[t]
                    source += f'\n#assert OS == .{system} && CPU == .{target_cpu};'
                    _, os_tag, cpu = TARGET[host]
                    source += (
                        f'\n#assert M.HOST_OS == .{os_tag} && M.HOST_CPU == .{cpu};'
                    )
                    source += f'\n#assert M.IS_CROSS == {str(host != t).lower()};'
                if m == 'release':
                    source += NO_OUTPUT
                yield t, m, 'demand', name, source
            if t == host:
                cross = 'windows-x64' if TARGET[t][1] == 'LINUX' else 'x64'
                _, system, cpu = TARGET[cross]
                for name, source in module_cases(HOST_CALLERS):
                    source += f'\n#assert OS == .{system} && CPU == .{cpu};'
                    if m == 'release':
                        source += NO_OUTPUT
                    yield cross, m, 'host', name, source
            for name, source in module_runs(t, host, gui and t == host):
                yield t, m, 'run', name, source
            for name, (module, body) in RUN.items():
                imp = f'M :: #import "{module}";\n' if module else ''
                if name == 'engine.control':
                    _, os_tag, cpu = TARGET[t]
                    imp += f'#assert OS == .{os_tag} && CPU == .{cpu};\n'
                prog = body if 'main ::' in body else f'main :: () -> s32 {{ {body} }}'
                yield t, m, 'run', name, imp + prog


def catalog_names(modules):
    # Compare paths as spelled, even on case-insensitive volumes.
    return {
        entry.parent.relative_to(modules).as_posix()
        for entry in modules.rglob('module.jai')
        if entry.is_file()
    } | {entry.stem for entry in modules.glob('*.jai') if entry.is_file()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        '--jai',
        type=Path,
        required=True,
        help='installed compiler executable or launcher',
    )
    parser.add_argument(
        '--mode', choices=['checked', 'release', 'both'], default='both'
    )
    parser.add_argument(
        '--targets',
        help='comma-separated: ' + ','.join(TARGET),
    )
    parser.add_argument(
        '--json',
        type=Path,
        help='write full commands, programs, diagnostics and status',
    )
    parser.add_argument(
        '--gui',
        action='store_true',
        help='also run window tests in an interactive native desktop session',
    )
    args = parser.parse_args()
    jai = args.jai.absolute()
    if not jai.is_file() or not os.access(jai, os.X_OK):
        parser.error(f'not an executable: {jai}')
    modes = ['checked', 'release'] if args.mode == 'both' else [args.mode]
    modules = Path(
        os.environ.get('JAI_MODULES_DIR') or jai.resolve().parent.parent / 'modules'
    )
    if not modules.is_absolute():
        parser.error('JAI_MODULES_DIR must be absolute; each caller has a fresh cwd')
    if mismatch := catalog_names(modules) ^ DEMAND_PROBES.keys():
        parser.error(
            f'installed catalog {modules} and demand probes disagree: {sorted(mismatch)}'
        )
    results = []
    with tempfile.TemporaryDirectory(prefix='stdlib-demand-') as tmp:
        root = Path(tmp)
        (root / 'guest.cjs').write_text(WASM_RUNNER)
        for module in ('POSIX', 'Linux'):
            path = root / 'deny' / module / 'module.jai'
            path.parent.mkdir(parents=True)
            path.write_text(
                f'#assert false, "portable wasm64 import reached {module}";\n'
            )
        version = command([jai, '--version'], root)
        if version.get('rc') != 0:
            parser.error(f'cannot invoke compiler: {version}')
        try:
            host, probe = compiler_host(jai, root)
        except ValueError as err:
            parser.error(str(err))
        machine = platform.machine()
        available = runners(host, sys.platform, machine)
        default = 'x64,arm64,wasm64' if host == 'x64' else host
        targets = (default if args.targets is None else args.targets).split(',')
        if len(set(targets)) != len(targets) or set(targets) - TARGET.keys():
            parser.error('targets must be unique members of ' + ','.join(TARGET))
        if unsupported := set(targets) - available.keys():
            parser.error(
                f'no execution runner for {sorted(unsupported)} on {sys.platform}/{machine}'
            )
        if args.gui and host not in targets:
            parser.error('--gui requires the compiler host in --targets')
        selected = {t: available[t] for t in targets}
        print(
            f'compiler host: {host}; Python: {sys.platform}/{machine}; runners: {selected}'
        )
        version.update(
            host=host,
            probe=probe,
            modules=str(modules),
            gui=args.gui,
            python_platform=sys.platform,
            python_machine=machine,
            runners=selected,
        )
        if 'wasm64' in targets:
            # A real failing import distinguishes policy enforcement from a
            # search path flag that is silently ignored or loses precedence.
            for module in ('POSIX', 'Linux'):
                src = root / 'policy-control.jai'
                src.write_text(f'#import "{module}"; main :: () {{}}\n')
                observed = command(
                    [
                        jai,
                        'check',
                        src,
                        '-target',
                        'wasm64',
                        '-j',
                        '1',
                        '-import_dir',
                        root / 'deny',
                    ],
                    root,
                )
                marker = f'portable wasm64 import reached {module}'
                if not observed.get('rc') or marker not in observed.get('stderr', ''):
                    parser.error(
                        f'cannot verify wasm64 import policy for {module}: {observed}'
                    )
        # Interactive callers must not steal focus from each other.
        with concurrent.futures.ThreadPoolExecutor(
            max_workers=1 if args.gui else 2
        ) as executor:
            for row in executor.map(
                lambda case: run_case(case, jai, root, host, available),
                cases(targets, modes, host, gui=args.gui),
            ):
                results.append(row)
                if row['status'] in ('error', 'fail'):
                    detail = row.get('execution', row['build'])
                    message = (
                        row.get('detail')
                        or detail.get('error')
                        or detail['stderr'].split('\n')[0]
                        or (
                            'fresh executions disagree or emitted unexpected keys'
                            if 'replay' in row
                            else f'unexpected exit {detail["rc"]}'
                        )
                    )
                    print(
                        row['status'].upper(),
                        row['target'],
                        row['mode'],
                        row['kind'],
                        row['name'],
                        message,
                        flush=True,
                    )
    summary = collections.Counter(row['status'] for row in results)
    if args.json:
        args.json.write_text(
            json.dumps(
                {'compiler': version, 'summary': summary, 'results': results}, indent=2
            )
            + '\n'
        )
    for kind in ('import', 'wasm-import-policy', 'demand', 'host', 'run'):
        counts = collections.Counter(r['status'] for r in results if r['kind'] == kind)
        print(kind, dict(sorted(counts.items())))
    print(f'{len(results)} probes:', dict(sorted(summary.items())))
    return 2 if summary['error'] else int(bool(summary['fail']))


if __name__ == '__main__':
    sys.exit(main())
