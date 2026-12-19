// Choose the visual and create the context before loading procedures.
// DEFAULT_MSAA is accepted on import but does not configure the context.
#module_parameters(DUMP_GL_ERRORS := false, ENABLE_ALL_EXTENSIONS := false, DEFAULT_MSAA := 4);

#scope_file

#import "Basic";
#import "String";
#import "Atomics";
#import "Runtime_Support";
#if OS == .LINUX {
    #import "POSIX";
    X11 :: #import "X11";
}

#scope_module
#if OS == .LINUX {
    gl_lib :: #library,system "libGL";
} else #if OS == .WINDOWS {
    gl_lib :: #library,system "opengl32";
    kernel32 :: #system_library "kernel32";
    GetModuleHandleA :: (name: *u8) -> *void #foreign kernel32;
    kernel_get_proc_address :: (handle: *void, name: *u8) -> *void #foreign kernel32 "GetProcAddress";
    wglGetProcAddress :: (name: *u8) -> *void #foreign gl_lib;
    wglGetCurrentDC :: () -> *void #foreign gl_lib;
} else #if OS == .MACOS {
    gl_lib :: #library,system "OpenGL.framework";
    libc :: #system_library "System";
    dlsym :: (handle: *void, name: *u8) -> *void #foreign libc;
    CGLGetCurrentContext :: () -> *void #foreign gl_lib;
    dlopen :: (path: *u8, mode: s32) -> *void #foreign libc;
    dlclose :: (handle: *void) -> s32 #foreign libc;
    RTLD_LAZY :: 1;
    RTLD_LOCAL :: 4;
}

#scope_export

#if ENABLE_ALL_EXTENSIONS {
    #load "./gl_all.jai";
} else {
    #load "./gl_core.jai";
}

gl: GL_Procedures;
using gl;

GetProcAddressFunction :: #type (proc: *u8) -> *void #c_call;

#if OS != .WASM {
    gl_load :: (procs: *GL_Procedures,
        GetProcAddress: GetProcAddressFunction = null) {
        assert(procs != null);

        // Resolvers see the old table until the whole replacement is ready.
        // Missing optional procedures become null, even on reload.
        loaded: GL_Procedures;
        defer procs.* = loaded;

        info_struct := cast(*Type_Info_Struct) type_info(GL_Procedures);
        dest_bytes := cast(*u8) *loaded;

        provider: *void;
        if GetProcAddress == null {
            #if OS == .WINDOWS {
                // Borrow the DLL already linked for the GL 1.1 entry points.
                provider = GetModuleHandleA("opengl32.dll");
                if provider == null return;
            } else #if OS == .MACOS {
                // Search only the framework and its dependencies, not application
                // symbols. The direct GL imports keep it linked after dlclose.
                provider = dlopen("/System/Library/Frameworks/OpenGL.framework/OpenGL", RTLD_LAZY | RTLD_LOCAL);
                if provider == null return;
            }
        }
        defer {
            #if OS == .MACOS {
                if provider != null dlclose(provider);
            }
        }

        resolver_name: [..]u8;
        defer array_free(resolver_name);
        for * info_struct.members {
            if it.flags & .CONSTANT continue;
            is_procedure := it.type.type == .PROCEDURE ||
                (it.flags & .PROCEDURE_WITH_VOID_POINTER_TYPE_INFO) != 0;
            if !is_procedure continue;

            // Reflected names are counted strings, but GL resolvers take C strings.
            array_resize(*resolver_name, it.name.count + 1, initialize = false);
            memcpy(resolver_name.data, it.name.data, it.name.count);
            resolver_name[it.name.count] = 0;
            address: *void;
            if GetProcAddress != null address = GetProcAddress(resolver_name.data);
            else address = gl_default_get_proc_address(provider, resolver_name.data);
            if gl_valid_proc_address(address) {
                field := cast(**void) (dest_bytes + it.offset_in_bytes);
                field.* = address;
            }
        }

        // Core exports may be available before a context is current. Do not
        // query context state (or publish version and extension flags) yet.
        #if OS == .WINDOWS {
            if wglGetCurrentDC() == null return;
        } else #if OS == .MACOS {
            if CGLGetCurrentContext() == null return;
        }
        version_string := loaded.glGetString(GL_Procedures.GL_VERSION);
        if !version_string return;

        major, minor, parsed := gl_parse_version(to_string(version_string));
        if !parsed return;

        loaded.gl_version_major = major;
        loaded.gl_version_minor = minor;

        extensions := gl_supported_extensions(*loaded, major, minor);
        defer array_free(extensions);

        for * info_struct.members {
            if it.flags & .CONSTANT continue;
            if it.type.type != .BOOL continue;

            value := false;
            if begins_with(it.name, "GL_VERSION_") {
                required_major, required_minor, valid := gl_parse_version_flag(it.name);
                if valid {
                    value = major > required_major ||
                        (major == required_major && minor >= required_minor);
                }
            } else if begins_with(it.name, "GLX_") {
                value = glx_supports_extension(it.name);
            } else if begins_with(it.name, "WGL_") {
                value = wgl_supports_extension(*loaded, it.name);
            } else if begins_with(it.name, "GL_") {
                value, _ = array_find(extensions, it.name);
            } else {
                assert(false, "Unexpected OpenGL procedure-table field '%'.", it.name);
            }

            field := cast(*bool) (dest_bytes + it.offset_in_bytes);
            field.* = value;
        }
    }
}

gl_get_version :: () -> major: s32, minor: s32 {
    return gl_version_major, gl_version_minor;
}

gl_supports_extension :: (extension: string) -> bool {
    info_struct := cast(*Type_Info_Struct) type_info(GL_Procedures);
    member, offset := get_field(info_struct, extension);
    if !member || member.type.type != .BOOL return false;
    field := cast(*bool) (cast(*u8) *gl + offset);
    return field.*;
}

#if DUMP_GL_ERRORS {
    DumpGLErrors :: inline (tag: string, loc := #caller_location) -> bool {
        had_error := false;
        while true {
            error := GL_Procedures.glGetError();
            if error == GL_Procedures.GL_NO_ERROR break;
            log_error("%:%: OpenGL [%] error %", loc.fully_pathed_filename,
                loc.line_number, tag, error, loc = loc);
            had_error = true;
        }
        return had_error;
    }
} else {
    DumpGLErrors :: inline (
        #discard tag: string,
        #discard loc := #caller_location,
    ) -> bool {
        return false;
    }
}

// The callback shares the logger procedure and break policy across contexts.
// It does not retain the caller's Context.
gl_enable_debug_output :: (break_on_error: bool = false) {
    callback := glDebugMessageCallback;
    synchronous_flag: GL_Procedures.GLenum = GL_Procedures.GL_DEBUG_OUTPUT_SYNCHRONOUS;
    if GL_VERSION_4_3 {
        callback = glDebugMessageCallback;
    } else if GL_KHR_debug {
        callback = glDebugMessageCallbackKHR;
    } else if GL_ARB_debug_output {
        callback = glDebugMessageCallbackARB;
        synchronous_flag = GL_Procedures.GL_DEBUG_OUTPUT_SYNCHRONOUS_ARB;
    } else {
        return;
    }
    if callback == null return;

    gl_debug_lock();
    gl_debug_parameters.break_on_error = break_on_error;
    gl_debug_parameters.logger = context.logger;
    gl_debug_unlock();

    if GL_VERSION_4_3 || GL_KHR_debug GL_Procedures.glEnable(GL_Procedures.GL_DEBUG_OUTPUT);
    if break_on_error GL_Procedures.glEnable(synchronous_flag);
    callback(gl_debug_message, *gl_debug_parameters);
}

_glShaderSource :: (shader: GL_Procedures.GLuint, source: string) {
    shader_pointer := gl_shader_source_pointer(source);
    source_length: GL_Procedures.GLint = cast(GL_Procedures.GLint) source.count;
    glShaderSource(shader, 1, *shader_pointer, *source_length);
}

// Each string is one source segment. Explicit lengths preserve embedded
// NUL bytes and do not require terminators.
_glShaderSource :: (shader: GL_Procedures.GLuint, sources: [] string) {
    shader_pointers: [..]*GL_Procedures.GLchar;
    source_lengths: [..]GL_Procedures.GLint;
    defer array_free(shader_pointers);
    defer array_free(source_lengths);

    for sources {
        pointer := gl_shader_source_pointer(it);
        length: GL_Procedures.GLint = cast(GL_Procedures.GLint) it.count;
        array_add(*shader_pointers, pointer);
        array_add(*source_lengths, length);
    }

    count: GL_Procedures.GLsizei = cast(GL_Procedures.GLsizei) sources.count;
    glShaderSource(shader, count, shader_pointers.data, source_lengths.data);
}

#scope_file

GL_Debug_Parameters :: struct {
    break_on_error: bool;
    logger: Logger;
}

gl_debug_parameters: GL_Debug_Parameters;
#if OS == .LINUX {
    // On glibc, PTHREAD_MUTEX_INITIALIZER is all zeros.
    gl_debug_parameters_lock: pthread_mutex_t;
} else {
    gl_debug_parameters_lock: u32;
}

gl_default_get_proc_address :: (provider: *void, name: *u8) -> *void #no_context {
    #if OS == .LINUX {
        return X11.glXGetProcAddress(name);
    } else #if OS == .WINDOWS {
        address := wglGetProcAddress(name);
        if gl_valid_proc_address(address) return address;
        // WGL only guarantees extension addresses. Some GL 1.1 commands
        // (e.g. glGetPointerv) are mutable fields rather than direct imports.
        return kernel_get_proc_address(provider, name);
    } else #if OS == .MACOS {
        return dlsym(provider, name);
    } else {
        return null;
    }
}

gl_valid_proc_address :: (address: *void) -> bool #no_context {
    if address == null return false;
    #if OS == .WINDOWS {
        value := cast(u64) address;
        return value != 1 && value != 2 && value != 3 &&
            value != 0xffffffffffffffff;
    }
    return true;
}

gl_supported_extensions :: (
    procs: *GL_Procedures,
    major: s32,
    minor: s32,
) -> [..] string {
    result: [..] string;

    if major >= 3 {
        if procs.glGetStringi == null return result;

        count: GL_Procedures.GLint;
        procs.glGetIntegerv(GL_Procedures.GL_NUM_EXTENSIONS, *count);
        if count <= 0 return result;

        for 0..count-1 {
            name := procs.glGetStringi(GL_Procedures.GL_EXTENSIONS, cast(GL_Procedures.GLuint) it);
            if name != null array_add(*result, to_string(name));
        }
        return result;
    }

    legacy := procs.glGetString(GL_Procedures.GL_EXTENSIONS);
    if legacy {
        tokens := split(to_string(legacy), " ");
        defer array_free(tokens);
        for tokens if it array_add(*result, it);
    }
    return result;
}

glx_supports_extension :: (extension: string) -> bool {
    #if OS == .LINUX {
        display := X11.glXGetCurrentDisplay();
        current_context := X11.glXGetCurrentContext();
        if display == null || current_context == null return false;

        screen: s32;
        if X11.glXQueryContext(display, current_context, X11.GLX_SCREEN, *screen) != 0
            return false;
        supported := X11.glXQueryExtensionsString(display, screen);
        if supported == null return false;
        return gl_extension_string_contains(to_string(supported), extension);
    }
    return false;
}

wgl_supports_extension :: (procs: *GL_Procedures, extension: string) -> bool {
    #if OS == .WINDOWS {
        supported: *u8;
        if procs.wglGetExtensionsStringARB != null {
            dc := wglGetCurrentDC();
            if dc != null supported = procs.wglGetExtensionsStringARB(dc);
        }
        if supported == null && procs.wglGetExtensionsStringEXT != null
            supported = procs.wglGetExtensionsStringEXT();
        if supported == null return false;
        return gl_extension_string_contains(to_string(supported), extension);
    }
    return false;
}

gl_extension_string_contains :: (supported: string, wanted: string) -> bool {
    if !wanted || contains(wanted, " ") return false;
    index := 0;
    while index < supported.count {
        while index < supported.count && supported[index] == #char " " index += 1;
        start := index;
        while index < supported.count && supported[index] != #char " " index += 1;
        token := supported;
        token.data = token.data + start;
        token.count = index - start;
        if token == wanted return true;
    }
    return false;
}

gl_parse_version :: (value: string) -> major: s32, minor: s32, success: bool #no_context {
    index := 0;
    while index < value.count &&
        !(value[index] >= #char "0" && value[index] <= #char "9")
        index += 1;
    if index == value.count return 0, 0, false;

    major = 0;
    while index < value.count && value[index] >= #char "0" && value[index] <= #char "9" {
        major = major * 10 + cast(s32) (value[index] - #char "0");
        index += 1;
    }
    if index >= value.count || value[index] != #char "." return 0, 0, false;
    index += 1;
    if index >= value.count || value[index] < #char "0" || value[index] > #char "9"
        return 0, 0, false;

    minor = 0;
    while index < value.count && value[index] >= #char "0" && value[index] <= #char "9" {
        minor = minor * 10 + cast(s32) (value[index] - #char "0");
        index += 1;
    }
    return major, minor, true;
}

gl_parse_version_flag :: (name: string) -> major: s32, minor: s32, success: bool #no_context {
    prefix := "GL_VERSION_";
    if name.count <= prefix.count return 0, 0, false;
    for 0..prefix.count-1 if name[it] != prefix[it] return 0, 0, false;

    index := prefix.count;
    major = 0;
    if name[index] < #char "0" || name[index] > #char "9" return 0, 0, false;
    while index < name.count && name[index] >= #char "0" && name[index] <= #char "9" {
        major = major * 10 + cast(s32) (name[index] - #char "0");
        index += 1;
    }
    if index >= name.count || name[index] != #char "_" return 0, 0, false;
    index += 1;
    if index >= name.count || name[index] < #char "0" || name[index] > #char "9"
        return 0, 0, false;

    minor = 0;
    while index < name.count && name[index] >= #char "0" && name[index] <= #char "9" {
        minor = minor * 10 + cast(s32) (name[index] - #char "0");
        index += 1;
    }
    return major, minor, index == name.count;
}

gl_shader_source_pointer :: (source: string) -> *GL_Procedures.GLchar #no_context {
    if source.data return cast(*GL_Procedures.GLchar) source.data;
    return cast(*GL_Procedures.GLchar) "";
}

gl_debug_lock :: () {
    #if OS == .LINUX {
        pthread_mutex_lock(*gl_debug_parameters_lock);
    } else {
        while atomic_swap(*gl_debug_parameters_lock, 1) != 0 {}
    }
}

gl_debug_unlock :: () {
    #if OS == .LINUX {
        pthread_mutex_unlock(*gl_debug_parameters_lock);
    } else {
        atomic_swap(*gl_debug_parameters_lock, 0);
    }
}

gl_debug_message :: (
    source: GL_Procedures.GLenum,
    type: GL_Procedures.GLenum,
    id: GL_Procedures.GLuint,
    severity: GL_Procedures.GLenum,
    length: GL_Procedures.GLsizei,
    message: *GL_Procedures.GLchar,
    user_data: *void,
) #c_call {
    local_storage_data: [1024]u8;
    local_storage: Temporary_Storage = .{};
    local_storage.data = local_storage_data.data;
    local_storage.size = local_storage_data.count;

    local_context: Context;
    initializer_of(Context)(*local_context);
    local_context.temporary_storage = *local_storage;

    push_context local_context {
        assert(user_data == *gl_debug_parameters);
        gl_debug_lock();
        logger := gl_debug_parameters.logger;
        break_on_error := gl_debug_parameters.break_on_error;
        gl_debug_unlock();
        context.logger = logger;

        if message {
            text: string;
            text.data = cast(*u8) message;
            text.count = cast(s64) length;
            log("OpenGL message source % type % id % severity %: %",
                source, type, id, severity, text);
        }

        reset_temporary_storage();
        if break_on_error && type == GL_Procedures.GL_DEBUG_TYPE_ERROR
            Runtime_Support.debug_break();
    }
}
