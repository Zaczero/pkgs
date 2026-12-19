#scope_module

Simp_Vertex_Shader :: "#version 330 core
layout(location=0) in vec2 position;
layout(location=1) in vec4 color;
layout(location=2) in vec2 texcoord;
uniform mat4 projection;
out vec4 vertex_color;
out vec2 vertex_texcoord;
void main() {
    gl_Position = projection * vec4(position, 0.0, 1.0);
    vertex_color = color;
    vertex_texcoord = texcoord;
}";
Simp_Fragment_Shader :: "#version 330 core
in vec4 vertex_color;
in vec2 vertex_texcoord;
uniform bool textured;
uniform sampler2D image_texture;
out vec4 output_color;
void main() {
    output_color = vertex_color;
    if (textured) output_color *= texture(image_texture, vertex_texcoord);
}";

simp_renderer_state :: () -> *Simp_Immediate_State {
    if !context.simp {
        context.simp = New(Simp_Immediate_State, allocator = context.default_allocator);
        if !context.simp return null;
        context.simp.* = .{};
        context.simp.allocator = context.default_allocator;
        context.simp.vertices.allocator = context.default_allocator;
        context.simp.coordinates = .RIGHT_HANDED;
    }
    return context.simp;
}

// WGL procedure addresses can differ by pixel format. Key the loaded table
// by Native's non-reusable context key, not the selected render target: a
// transient maintenance bind or a failed target switch can change it too.
simp_load_gl :: inline (state: *Simp_Immediate_State) {
    #if OS == .WINDOWS {
        key := Native.current_graphics_context_key();
        if key != cast(Native.Native_GL_Context_Key) 0 && key == state.procedures_context_key return;
        state.procedures_context_key = key;
    }
    GL.gl_load(*state.gl_procedures);
}

simp_capture_gl_binding :: (state: *Simp_Immediate_State) -> Simp_GL_Binding {
    result: Simp_GL_Binding;
    result.display, result.context, result.draw, result.read =
        Native.capture_gl_binding();
    result.context_key = Native.current_graphics_context_key();
    // External bindings are restored verbatim; Simp only changes GL state in
    // Native contexts. A foreign context need not support framebuffer objects.
    if result.context_key != cast(Native.Native_GL_Context_Key) 0 {
        simp_load_gl(state);
        state.gl_procedures.glGetIntegerv(
            GL.GL_Procedures.GL_DRAW_FRAMEBUFFER_BINDING,
            *result.draw_framebuffer,
        );
        state.gl_procedures.glGetIntegerv(
            GL.GL_Procedures.GL_READ_FRAMEBUFFER_BINDING,
            *result.read_framebuffer,
        );
        state.gl_procedures.glGetIntegerv(
            GL.GL_Procedures.GL_DRAW_BUFFER, *result.draw_buffer,
        );
        state.gl_procedures.glGetIntegerv(
            GL.GL_Procedures.GL_READ_BUFFER, *result.read_buffer,
        );
        state.gl_procedures.glGetIntegerv(
            GL.GL_Procedures.GL_VIEWPORT, result.viewport.data,
        );
        result.has_gl_state = true;
    }
    return result;
}

simp_restore_gl_binding :: (
    state: *Simp_Immediate_State,
    saved: Simp_GL_Binding,
) -> bool {
    if !Native.restore_gl_binding(
        saved.display, saved.context, saved.draw, saved.read,
    ) return false;
    state.bound_context_key = saved.context_key;
    state.bound_domain = Native.graphics_domain_for_context_key(saved.context_key);
    if saved.has_gl_state {
        simp_load_gl(state);
        state.gl_procedures.glBindFramebuffer(
            GL.GL_Procedures.GL_DRAW_FRAMEBUFFER,
            cast(GL.GL_Procedures.GLuint) saved.draw_framebuffer,
        );
        state.gl_procedures.glBindFramebuffer(
            GL.GL_Procedures.GL_READ_FRAMEBUFFER,
            cast(GL.GL_Procedures.GLuint) saved.read_framebuffer,
        );
        state.gl_procedures.glDrawBuffer(
            cast(GL.GL_Procedures.GLenum) saved.draw_buffer,
        );
        state.gl_procedures.glReadBuffer(
            cast(GL.GL_Procedures.GLenum) saved.read_buffer,
        );
        state.gl_procedures.glViewport(
            saved.viewport[0], saved.viewport[1],
            cast(u32) saved.viewport[2], cast(u32) saved.viewport[3],
        );
    }
    return true;
}

simp_save_target :: (state: *Simp_Immediate_State) -> Simp_Target_Snapshot {
    result: Simp_Target_Snapshot;
    result.kind = state.target_kind;
    result.window = state.window;
    result.texture_key = state.texture_key;
    result.coordinates = state.coordinates;
    result.width = state.width;
    result.height = state.height;
    result.shader = state.shader;
    result.vertex_buffer = state.vertex_buffer;
    result.vertex_array = state.vertex_array;
    result.framebuffer = state.framebuffer;
    result.gl_context_key = state.gl_context_key;
    result.bound_context_key = state.bound_context_key;
    result.shader_domain = state.shader_domain;
    result.bound_domain = state.bound_domain;
    result.graphics_domain = state.graphics_domain;
    result.projection_location = state.projection_location;
    result.textured_location = state.textured_location;
    result.texture_location = state.texture_location;
    return result;
}

simp_restore_target :: (
    state: *Simp_Immediate_State,
    saved: Simp_Target_Snapshot,
) {
    state.target_kind = saved.kind;
    state.window = saved.window;
    state.texture_key = saved.texture_key;
    state.coordinates = saved.coordinates;
    state.width = saved.width;
    state.height = saved.height;
    state.shader = saved.shader;
    state.vertex_buffer = saved.vertex_buffer;
    state.vertex_array = saved.vertex_array;
    state.framebuffer = saved.framebuffer;
    state.gl_context_key = saved.gl_context_key;
    state.bound_context_key = saved.bound_context_key;
    state.shader_domain = saved.shader_domain;
    state.bound_domain = saved.bound_domain;
    state.graphics_domain = saved.graphics_domain;
    state.projection_location = saved.projection_location;
    state.textured_location = saved.textured_location;
    state.texture_location = saved.texture_location;
}

simp_make_shader :: (
    procs: *GL.GL_Procedures,
    shader_type: GL.GL_Procedures.GLenum,
    source: string,
) -> GL.GL_Procedures.GLuint {
    shader := procs.glCreateShader(shader_type);
    if !shader return 0;
    source_pointer := cast(*GL.GL_Procedures.GLchar) source.data;
    source_length: GL.GL_Procedures.GLint = cast(GL.GL_Procedures.GLint) source.count;
    procs.glShaderSource(shader, 1, *source_pointer, *source_length);
    procs.glCompileShader(shader);
    status: GL.GL_Procedures.GLint;
    procs.glGetShaderiv(shader, GL.GL_Procedures.GL_COMPILE_STATUS, *status);
    if status != 0 return shader;
    log_error("Simp OpenGL shader compilation failed.");
    procs.glDeleteShader(shader);
    return 0;
}

simp_initialize_gl :: (state: *Simp_Immediate_State) -> bool {
    if !state return false;
    current_key := Native.current_graphics_context_key();
    if current_key == cast(Native.Native_GL_Context_Key) 0 return false;
    if state.gl_context_key == current_key && state.shader && state.vertex_buffer &&
        state.vertex_array {
        #if OS == .WINDOWS simp_load_gl(state);
        return true;
    }

    simp_load_gl(state);
    procs := *state.gl_procedures;
    if !procs.GL_VERSION_3_3 || !procs.glGetString || !procs.glCreateShader ||
        !procs.glGenBuffers || !procs.glGenVertexArrays || !procs.glGenFramebuffers ||
        !procs.glBindFramebuffer || !procs.glReadPixels {
        log_error("Simp requires OpenGL 3.3 shader, buffer, vertex-array and framebuffer procedures.");
        return false;
    }
    current_domain := Native.graphics_domain_for_context_key(current_key);
    if state.shader && state.shader_domain != current_domain {
        log_error("Simp renderer objects belong to a different OpenGL share domain.");
        return false;
    }
    if state.shader && state.vertex_buffer &&
        state.shader_domain == current_domain {
        state.vertex_array = 0;
        procs.glGenVertexArrays(1, *state.vertex_array);
        if !state.vertex_array return false;
        state.gl_context_key = current_key;
        state.bound_context_key = current_key;
        return true;
    }
    vertex_shader := simp_make_shader(
        procs, GL.GL_Procedures.GL_VERTEX_SHADER, Simp_Vertex_Shader,
    );
    if !vertex_shader return false;
    defer procs.glDeleteShader(vertex_shader);
    fragment_shader := simp_make_shader(
        procs, GL.GL_Procedures.GL_FRAGMENT_SHADER, Simp_Fragment_Shader,
    );
    if !fragment_shader return false;
    defer procs.glDeleteShader(fragment_shader);

    program := procs.glCreateProgram();
    if !program return false;
    procs.glAttachShader(program, vertex_shader);
    procs.glAttachShader(program, fragment_shader);
    procs.glLinkProgram(program);
    linked: GL.GL_Procedures.GLint;
    procs.glGetProgramiv(program, GL.GL_Procedures.GL_LINK_STATUS, *linked);
    if linked == 0 {
        procs.glDeleteProgram(program);
        log_error("Simp OpenGL shader program link failed.");
        return false;
    }

    buffer: GL.GL_Procedures.GLuint;
    array: GL.GL_Procedures.GLuint;
    procs.glGenBuffers(1, *buffer);
    procs.glGenVertexArrays(1, *array);
    if !buffer || !array {
        if buffer procs.glDeleteBuffers(1, *buffer);
        if array procs.glDeleteVertexArrays(1, *array);
        procs.glDeleteProgram(program);
        return false;
    }

    state.shader = program;
    state.vertex_buffer = buffer;
    state.vertex_array = array;
    state.shader_domain = current_domain;
    state.projection_location = procs.glGetUniformLocation(
        program, cast(*GL.GL_Procedures.GLchar) "projection",
    );
    state.textured_location = procs.glGetUniformLocation(
        program, cast(*GL.GL_Procedures.GLchar) "textured",
    );
    state.texture_location = procs.glGetUniformLocation(
        program, cast(*GL.GL_Procedures.GLchar) "image_texture",
    );
    state.gl_context_key = current_key;
    state.bound_context_key = current_key;
    state.bound_domain = current_domain;
    return true;
}

simp_flush :: (state: *Simp_Immediate_State) -> bool {
    if !state return false;
    if state.vertices.count == 0 {
        queued_texture, _ := simp_find_texture_resource(state.queued_texture_key);
        queued_target, _ := simp_find_texture_resource(state.queued_target_key);
        if (queued_texture && !queued_texture.owner_alive) ||
            (queued_target && !queued_target.owner_alive) {
            if !simp_finish_shared_writes(state) return false;
        }
        queued_key := state.queued_texture_key;
        queued_target_key := state.queued_target_key;
        state.queued_texture_key = cast(Simp_Texture_Key) 0;
        state.queued_target_key = cast(Simp_Texture_Key) 0;
        released_texture := true;
        released_target := true;
        if queued_key != cast(Simp_Texture_Key) 0
            released_texture = simp_release_texture_resource(queued_key);
        if queued_target_key != cast(Simp_Texture_Key) 0
            released_target = simp_release_texture_resource(queued_target_key);
        simp_collect_retired_textures();
        return released_texture && released_target;
    }
    if state.target_kind == .NONE || state.width <= 0 || state.height <= 0 {
        log_error("Cannot flush Simp primitives without a live render target.");
        state.vertices.count = 0;
        queued_key := state.queued_texture_key;
        queued_target := state.queued_target_key;
        state.queued_texture_key = cast(Simp_Texture_Key) 0;
        state.queued_target_key = cast(Simp_Texture_Key) 0;
        if queued_key != cast(Simp_Texture_Key) 0
            simp_release_texture_resource(queued_key);
        if queued_target != cast(Simp_Texture_Key) 0
            simp_release_texture_resource(queued_target);
        return false;
    }
    failed_target_kind := state.target_kind;
    failed_window := state.window;
    if !simp_bind_selected_target(state) {
        if failed_target_kind == .WINDOW &&
            !simp_window_graphics_attachment_is_live(failed_window) {
            if state.target_kind == .WINDOW
                simp_forget_retired_window_target(state);
            state.vertices.count = 0;
            queued_key := state.queued_texture_key;
            queued_target := state.queued_target_key;
            state.queued_texture_key = cast(Simp_Texture_Key) 0;
            state.queued_target_key = cast(Simp_Texture_Key) 0;
            if queued_key != cast(Simp_Texture_Key) 0
                simp_release_texture_resource(queued_key);
            if queued_target != cast(Simp_Texture_Key) 0
                simp_release_texture_resource(queued_target);
        }
        return false;
    }
    procs := *state.gl_procedures;
    procs.glBindVertexArray(state.vertex_array);
    procs.glBindBuffer(GL.GL_Procedures.GL_ARRAY_BUFFER, state.vertex_buffer);
    procs.glBufferData(
        GL.GL_Procedures.GL_ARRAY_BUFFER,
        cast(GL.GL_Procedures.GLsizeiptr) state.vertices.count * size_of(Simp_Vertex),
        state.vertices.data,
        GL.GL_Procedures.GL_STREAM_DRAW,
    );
    stride: GL.GL_Procedures.GLsizei = cast(GL.GL_Procedures.GLsizei) size_of(Simp_Vertex);
    procs.glEnableVertexAttribArray(0);
    procs.glEnableVertexAttribArray(1);
    procs.glEnableVertexAttribArray(2);
    procs.glVertexAttribPointer(0, 2, GL.GL_Procedures.GL_FLOAT, GL.GL_FALSE,
        stride, cast(*void) 0);
    procs.glVertexAttribPointer(1, 4, GL.GL_Procedures.GL_FLOAT, GL.GL_FALSE,
        stride, cast(*void) 8);
    procs.glVertexAttribPointer(2, 2, GL.GL_Procedures.GL_FLOAT, GL.GL_FALSE,
        stride, cast(*void) 24);

    projection: [16]GL.GL_Procedures.GLfloat;
    projection[0] = 2.0 / cast(float32) state.width;
    projection[5] = ifx state.coordinates == .LEFT_HANDED
        then -2.0 / cast(float32) state.height
        else 2.0 / cast(float32) state.height;
    projection[10] = -1;
    projection[12] = -1;
    projection[13] = ifx state.coordinates == .LEFT_HANDED then 1 else -1;
    projection[15] = 1;
    procs.glUseProgram(state.shader);
    procs.glUniformMatrix4fv(state.projection_location, 1, GL.GL_FALSE, projection.data);
    sampled_texture: *Simp_Texture_Resource;
    if state.queued_texture_key != cast(Simp_Texture_Key) 0 {
        sampled_texture, _ := simp_find_texture_resource(state.queued_texture_key);
        if !sampled_texture || sampled_texture.renderer_uses <= 0 {
            log_error("The queued Simp texture reference is no longer retained.");
            return false;
        }
        procs.glActiveTexture(GL.GL_Procedures.GL_TEXTURE0);
        procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D,
            sampled_texture.name);
        procs.glUniform1i(state.textured_location, 1);
        procs.glUniform1i(state.texture_location, 0);
    } else {
        procs.glUniform1i(state.textured_location, 0);
    }
    if state.blend_enabled {
        procs.glEnable(GL.GL_BLEND);
        procs.glBlendFunc(GL.GL_SRC_ALPHA, GL.GL_ONE_MINUS_SRC_ALPHA);
    } else {
        procs.glDisable(GL.GL_BLEND);
    }
    if state.scissor_enabled {
        x := cast(s32) min(state.scissor_min.x, state.scissor_max.x);
        y := cast(s32) min(state.scissor_min.y, state.scissor_max.y);
        right := cast(s32) max(state.scissor_min.x, state.scissor_max.x);
        top := cast(s32) max(state.scissor_min.y, state.scissor_max.y);
        gl_y := ifx state.coordinates == .LEFT_HANDED
            then state.height - top else y;
        procs.glEnable(GL.GL_Procedures.GL_SCISSOR_TEST);
        procs.glScissor(x, gl_y, cast(u32) (right - x), cast(u32) (top - y));
    } else {
        procs.glDisable(GL.GL_Procedures.GL_SCISSOR_TEST);
    }
    procs.glDrawArrays(GL.GL_Procedures.GL_TRIANGLES, 0,
        cast(GL.GL_Procedures.GLsizei) state.vertices.count);
    state.vertices.count = 0;
    return simp_flush(state);
}

simp_finish_shared_writes :: (state: *Simp_Immediate_State) -> bool {
    if !state || state.gl_context_key == cast(Native.Native_GL_Context_Key) 0
        return true;
    saved_display, saved_context, saved_draw, saved_read :=
        Native.capture_gl_binding();
    saved_context_key := Native.current_graphics_context_key();
    if saved_context_key != state.gl_context_key &&
        !Native.bind_graphics_context_key(state.gl_context_key) {
        if !Native.graphics_domain_for_context_key(state.gl_context_key) {
            // Native retirement destroyed this context; its owner finished it
            // before release, and its local objects died with it.
            state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
            state.vertex_array = 0;
            state.framebuffer = 0;
            state.bound_context_key = saved_context_key;
            state.bound_domain =
                Native.graphics_domain_for_context_key(saved_context_key);
            return true;
        }
        log_error("Cannot bind the outgoing OpenGL context to finish shared writes.");
        return false;
    }
    state.gl_procedures.glFinish();
    if saved_context_key != state.gl_context_key {
        if !Native.restore_gl_binding(saved_display, saved_context, saved_draw, saved_read) {
            log_error("Cannot restore the OpenGL binding after finishing shared writes.");
            return false;
        }
        state.bound_context_key = saved_context_key;
        state.bound_domain = Native.graphics_domain_for_context_key(saved_context_key);
    }
    return true;
}

simp_drop_context_local_objects :: (state: *Simp_Immediate_State) -> bool {
    if !state return false;
    if state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.current_graphics_context_key() != state.gl_context_key {
        if !Native.graphics_domain_for_context_key(state.gl_context_key) {
            // The Native owner already destroyed a retired OpenGL context.
            state.vertex_array = 0;
            state.framebuffer = 0;
            state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
            state.bound_context_key = Native.current_graphics_context_key();
            state.bound_domain =
                Native.graphics_domain_for_context_key(state.bound_context_key);
            return true;
        }
        if !Native.bind_graphics_context_key(state.gl_context_key) {
            log_error("Cannot bind the OpenGL context to retire its Simp-local objects.");
            return false;
        }
    }
    #if OS == .WINDOWS {
        if state.vertex_array || state.framebuffer simp_load_gl(state);
    }
    if state.vertex_array
        state.gl_procedures.glDeleteVertexArrays(1, *state.vertex_array);
    if state.framebuffer
        state.gl_procedures.glDeleteFramebuffers(1, *state.framebuffer);
    state.vertex_array = 0;
    state.framebuffer = 0;
    state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
    state.bound_context_key = Native.current_graphics_context_key();
    state.bound_domain =
        Native.graphics_domain_for_context_key(state.bound_context_key);
    return true;
}

simp_bind_texture_domain :: (
    state: *Simp_Immediate_State,
    domain: *Native.Native_Graphics_Domain,
) -> bool {
    if !state || !domain return false;
    current_key := Native.current_graphics_context_key();
    if current_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.graphics_domain_for_context_key(current_key) == domain {
        simp_load_gl(state);
        state.bound_context_key = current_key;
        state.bound_domain = domain;
        return state.gl_procedures.glGetString != null;
    }
    if state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        state.shader_domain == domain {
        if Native.bind_graphics_context_key(state.gl_context_key) {
            #if OS == .WINDOWS simp_load_gl(state);
            state.bound_context_key = state.gl_context_key;
            state.bound_domain = domain;
            return true;
        }
    }
    if !Native.bind_maintenance_gl(domain) return false;
    simp_load_gl(state);
    state.bound_context_key = Native.current_graphics_context_key();
    state.bound_domain = domain;
    return state.bound_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        state.gl_procedures.glGetString != null;
}

simp_bind_renderer_domain :: (
    state: *Simp_Immediate_State,
    domain: *Native.Native_Graphics_Domain,
) -> bool {
    if !state || !domain return false;
    if state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.graphics_domain_for_context_key(state.gl_context_key) == domain {
        if Native.current_graphics_context_key() != state.gl_context_key &&
            !Native.bind_graphics_context_key(state.gl_context_key) return false;
        #if OS == .WINDOWS simp_load_gl(state);
        state.bound_context_key = state.gl_context_key;
        state.bound_domain = domain;
        return true;
    }
    if state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.graphics_domain_for_context_key(state.gl_context_key) != null {
        if !simp_drop_context_local_objects(state) return false;
    }
    if !Native.bind_maintenance_gl(domain) return false;
    state.vertex_array = 0;
    state.framebuffer = 0;
    state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
    if !simp_initialize_gl(state) return false;
    state.bound_domain = domain;
    return true;
}

simp_forget_retired_window_target :: (state: *Simp_Immediate_State) {
    if !state || state.target_kind != .WINDOW return;
    log_error("The selected Simp window target has been retired.");
    simp_drop_context_local_objects(state);
    state.target_kind = .NONE;
    state.window = INVALID_WINDOW;
    state.texture_key = cast(Simp_Texture_Key) 0;
    state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
    state.bound_context_key = Native.current_graphics_context_key();
    state.bound_domain =
        Native.graphics_domain_for_context_key(state.bound_context_key);
    state.vertex_array = 0;
    state.framebuffer = 0;
}

simp_forget_retired_texture_target :: (state: *Simp_Immediate_State) {
    if !state || state.target_kind != .TEXTURE return;
    log_error("The selected Simp texture target has been retired.");
    simp_drop_context_local_objects(state);
    state.target_kind = .NONE;
    state.texture_key = cast(Simp_Texture_Key) 0;
    state.width = 0;
    state.height = 0;
}

simp_window_graphics_attachment_is_live :: (window: Window_Type) -> bool {
    attachment := Native.find_window_attachment(window);
    #if OS == .LINUX {
        if !attachment || !attachment.glx_window return false;
    }
    return attachment && attachment.gl_context &&
        attachment.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        attachment.graphics_domain;
}

simp_bind_selected_target :: (state: *Simp_Immediate_State) -> bool {
    if !state return false;
    if state.target_kind == .WINDOW {
        target_context_key := Native.window_graphics_context_key(state.window);
        if target_context_key == cast(Native.Native_GL_Context_Key) 0 {
            simp_forget_retired_window_target(state);
            return false;
        }
        if state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
            state.gl_context_key != target_context_key {
            if !simp_drop_context_local_objects(state) return false;
        }
        if !Native.bind_window_gl(state.window) return false;
        if !simp_initialize_gl(state) return false;
        state.bound_domain = Native.window_graphics_domain(state.window);
        state.bound_context_key = target_context_key;
        state.gl_procedures.glBindFramebuffer(GL.GL_Procedures.GL_FRAMEBUFFER, 0);
        state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_BACK);
        state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_BACK);
        state.gl_procedures.glViewport(0, 0, cast(u32) state.width, cast(u32) state.height);
        return true;
    }
    if state.target_kind == .TEXTURE {
        resource, _ := simp_find_texture_resource(state.texture_key);
        if !resource ||
            (!resource.owner_alive && state.vertices.count == 0) {
            simp_forget_retired_texture_target(state);
            return false;
        }
        if !simp_bind_renderer_domain(state, resource.domain) return false;
        if !state.framebuffer {
            state.gl_procedures.glGenFramebuffers(1, *state.framebuffer);
            if !state.framebuffer return false;
            state.gl_procedures.glBindFramebuffer(
                GL.GL_Procedures.GL_FRAMEBUFFER, state.framebuffer,
            );
            state.gl_procedures.glFramebufferTexture2D(
                GL.GL_Procedures.GL_FRAMEBUFFER,
                GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
                GL.GL_Procedures.GL_TEXTURE_2D,
                resource.name,
                0,
            );
            if state.gl_procedures.glCheckFramebufferStatus(
                GL.GL_Procedures.GL_FRAMEBUFFER,
            ) != GL.GL_Procedures.GL_FRAMEBUFFER_COMPLETE {
                state.gl_procedures.glDeleteFramebuffers(1, *state.framebuffer);
                state.framebuffer = 0;
                return false;
            }
            state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
            state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
        } else {
            state.gl_procedures.glBindFramebuffer(
                GL.GL_Procedures.GL_FRAMEBUFFER, state.framebuffer,
            );
        }
        state.gl_procedures.glViewport(0, 0, cast(u32) state.width, cast(u32) state.height);
        return true;
    }
    return false;
}

simp_vertex :: (
    p: Vector2,
    color: Vector4,
    u: float32 = 0,
    v: float32 = 0,
) -> Simp_Vertex {
    return .{
        cast(float32) p.x, cast(float32) p.y,
        color.x, color.y, color.z, color.w,
        u, v,
    };
}

simp_add_triangle :: (
    state: *Simp_Immediate_State,
    a, b, c: Simp_Vertex,
) {
    if !state return;
    if state.target_kind == .NONE {
        log_error("Cannot queue Simp geometry without a render target.");
        return;
    }
    target_domain := state.graphics_domain;
    if state.target_kind == .WINDOW {
        if Native.window_graphics_context_key(state.window) ==
            cast(Native.Native_GL_Context_Key) 0 {
            simp_forget_retired_window_target(state);
            return;
        }
        target_domain = Native.window_graphics_domain(state.window);
    } else {
        target_resource, _ := simp_find_texture_resource(state.texture_key);
        if !target_resource || !target_resource.owner_alive {
            if state.vertices.count == 0
                simp_forget_retired_texture_target(state)
            else
                log_error("Cannot queue new geometry to a destroyed Simp texture target.");
            return;
        }
        target_domain = target_resource.domain;
    }
    if state.sampled_texture_key != cast(Simp_Texture_Key) 0 {
        if state.target_kind == .TEXTURE &&
            state.sampled_texture_key == state.texture_key {
            log_error("A Simp render target cannot be sampled in the same draw batch.");
            return;
        }
        sampled_resource := simp_find_public_texture_resource_key(
            state.sampled_texture_key,
        );
        if !sampled_resource || sampled_resource.domain != target_domain {
            log_error("Cannot queue geometry with an unavailable or incompatible sampled texture.");
            return;
        }
        if state.vertices.count == 0 {
            if !simp_retain_texture_resource(state.sampled_texture_key) return;
            state.queued_texture_key = state.sampled_texture_key;
            if state.target_kind == .TEXTURE {
                if !simp_retain_texture_resource(state.texture_key) {
                    state.queued_texture_key = cast(Simp_Texture_Key) 0;
                    simp_release_texture_resource(state.sampled_texture_key);
                    return;
                }
                state.queued_target_key = state.texture_key;
            }
        }
    } else if state.vertices.count == 0 && state.target_kind == .TEXTURE {
        if !simp_retain_texture_resource(state.texture_key) return;
        state.queued_target_key = state.texture_key;
    }
    array_add(*state.vertices, a, b, c);
}

simp_select_target :: (
    state: *Simp_Immediate_State,
    kind: Simp_Target_Kind,
    window: Window_Type,
    texture_key: Simp_Texture_Key,
    coordinates: Simp_Coordinate_System,
    width, height: s32,
    domain: *Native.Native_Graphics_Domain,
) -> bool {
    simp_collect_retired_textures();
    if !state || !domain || width <= 0 || height <= 0 return false;
    if kind == .TEXTURE && state.sampled_texture_key == texture_key {
        log_error("A Simp texture cannot be sampled while it is the render target.");
        return false;
    }
    if kind == .TEXTURE && !simp_find_public_texture_resource_key(texture_key)
        return false;
    if state.sampled_texture_key != cast(Simp_Texture_Key) 0 {
        sampled_resource, _ := simp_find_texture_resource(state.sampled_texture_key);
        if !sampled_resource || sampled_resource.domain != domain {
            log_error("Cannot render a texture from a different OpenGL share domain.");
            return false;
        }
    }

    previous_window_target := state.target_kind == .WINDOW;
    previous_window := state.window;
    if !simp_flush(state) {
        retired_previous_window := previous_window_target &&
            state.target_kind == .NONE &&
            !simp_window_graphics_attachment_is_live(previous_window);
        if !retired_previous_window return false;
    }
    if previous_window_target &&
        !simp_window_graphics_attachment_is_live(previous_window) &&
        state.target_kind == .WINDOW {
        simp_forget_retired_window_target(state);
    }
    if !simp_finish_shared_writes(state) return false;
    saved := simp_save_target(state);
    saved_binding := simp_capture_gl_binding(state);
    retained_domain := saved.graphics_domain != domain;
    if retained_domain && !Native.retain_graphics_resource_domain(domain) {
        return false;
    }

    bound := false;
    if kind == .WINDOW {
        bound = Native.bind_window_gl(window);
    } else if saved.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.graphics_domain_for_context_key(saved.gl_context_key) == domain {
        bound = Native.bind_graphics_context_key(saved.gl_context_key);
    } else {
        bound = Native.bind_maintenance_gl(domain);
    }
    if !bound {
        if retained_domain Native.release_graphics_resource_lease(domain);
        if !simp_restore_gl_binding(state, saved_binding)
            log_error("Cannot restore the previous OpenGL state after target acquisition failed.");
        return false;
    }
    candidate_context_key := Native.current_graphics_context_key();
    if candidate_context_key == cast(Native.Native_GL_Context_Key) 0 {
        if !simp_restore_gl_binding(state, saved_binding)
            log_error("Cannot restore the previous OpenGL state after acquiring an unknown context.");
        if retained_domain Native.release_graphics_resource_lease(domain);
        log_error("Native did not publish a key for the selected OpenGL context.");
        return false;
    }
    changed_domain := saved.shader_domain != domain;
    changed_context := saved.gl_context_key != candidate_context_key;
    if changed_domain {
        state.shader = 0;
        state.vertex_buffer = 0;
        state.vertex_array = 0;
        state.framebuffer = 0;
        state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
        state.shader_domain = null;
    } else if changed_context {
        state.vertex_array = 0;
        state.framebuffer = 0;
        state.gl_context_key = cast(Native.Native_GL_Context_Key) 0;
    }

    if !simp_initialize_gl(state) {
        if state.vertex_array && changed_context
            state.gl_procedures.glDeleteVertexArrays(1, *state.vertex_array);
        if changed_domain {
            if state.shader state.gl_procedures.glDeleteProgram(state.shader);
            if state.vertex_buffer
                state.gl_procedures.glDeleteBuffers(1, *state.vertex_buffer);
        }
        simp_restore_target(state, saved);
        if !simp_restore_gl_binding(state, saved_binding)
            log_error("Cannot restore the previous OpenGL state after renderer initialization failed.");
        if retained_domain Native.release_graphics_resource_lease(domain);
        return false;
    }

    candidate_framebuffer: GL.GL_Procedures.GLuint;
    if kind == .TEXTURE {
        candidate_resource, _ := simp_find_texture_resource(texture_key);
        if !candidate_resource || !candidate_resource.owner_alive {
            simp_restore_target(state, saved);
            simp_restore_gl_binding(state, saved_binding);
            if retained_domain Native.release_graphics_resource_lease(domain);
            return false;
        }
        state.gl_procedures.glGenFramebuffers(1, *candidate_framebuffer);
        if candidate_framebuffer {
            state.gl_procedures.glBindFramebuffer(
                GL.GL_Procedures.GL_FRAMEBUFFER, candidate_framebuffer,
            );
            state.gl_procedures.glFramebufferTexture2D(
                GL.GL_Procedures.GL_FRAMEBUFFER,
                GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
                GL.GL_Procedures.GL_TEXTURE_2D,
                candidate_resource.name,
                0,
            );
        }
        if !candidate_framebuffer ||
            state.gl_procedures.glCheckFramebufferStatus(
                GL.GL_Procedures.GL_FRAMEBUFFER,
            ) != GL.GL_Procedures.GL_FRAMEBUFFER_COMPLETE {
            if candidate_framebuffer
                state.gl_procedures.glDeleteFramebuffers(1, *candidate_framebuffer);
            log_error("Cannot select the Simp texture framebuffer.");
            if changed_context && state.vertex_array
                state.gl_procedures.glDeleteVertexArrays(1, *state.vertex_array);
            if changed_domain {
                if state.shader state.gl_procedures.glDeleteProgram(state.shader);
                if state.vertex_buffer
                    state.gl_procedures.glDeleteBuffers(1, *state.vertex_buffer);
            }
            simp_restore_target(state, saved);
            if !simp_restore_gl_binding(state, saved_binding)
                log_error("Cannot restore the previous OpenGL state after framebuffer validation failed.");
            if retained_domain Native.release_graphics_resource_lease(domain);
            return false;
        }
        state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
        state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
    } else {
        state.gl_procedures.glBindFramebuffer(GL.GL_Procedures.GL_FRAMEBUFFER, 0);
        state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_BACK);
        state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_BACK);
    }
    state.gl_procedures.glViewport(0, 0, cast(u32) width, cast(u32) height);

    state.target_kind = kind;
    state.window = window;
    state.texture_key = texture_key;
    state.coordinates = coordinates;
    state.width = width;
    state.height = height;
    state.framebuffer = candidate_framebuffer;
    state.gl_context_key = candidate_context_key;
    state.bound_context_key = candidate_context_key;
    state.bound_domain = domain;
    state.shader_domain = domain;
    if saved.graphics_domain != domain {
        state.graphics_domain = domain;
    }

    old_vertex_array_deleted := false;
    old_framebuffer_deleted := false;
    if saved.gl_context_key != candidate_context_key {
        if saved.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
            (saved.vertex_array || saved.framebuffer) &&
            Native.bind_graphics_context_key(saved.gl_context_key) {
            simp_load_gl(state);
            if saved.vertex_array {
                state.gl_procedures.glDeleteVertexArrays(1, *saved.vertex_array);
                old_vertex_array_deleted = true;
            }
            if saved.framebuffer {
                state.gl_procedures.glDeleteFramebuffers(1, *saved.framebuffer);
                old_framebuffer_deleted = true;
            }
        } else if saved.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
            (saved.vertex_array || saved.framebuffer) &&
            Native.graphics_domain_for_context_key(saved.gl_context_key) {
            log_error("Cannot retire GL objects from the previous OpenGL context.");
        }
    } else if saved.framebuffer && saved.framebuffer != candidate_framebuffer {
        state.gl_procedures.glDeleteFramebuffers(1, *saved.framebuffer);
        old_framebuffer_deleted = true;
    }
    old_shared_objects_deleted := false;
    if saved.shader_domain && saved.shader_domain != domain {
        if Native.bind_maintenance_gl(saved.shader_domain) {
            simp_load_gl(state);
            if saved.shader state.gl_procedures.glDeleteProgram(saved.shader);
            if saved.vertex_buffer
                state.gl_procedures.glDeleteBuffers(1, *saved.vertex_buffer);
            state.gl_procedures.glFinish();
            old_shared_objects_deleted = true;
        } else {
            log_error("Cannot retire shared Simp objects from the previous OpenGL domain.");
        }
    }

    if kind == .WINDOW {
        bound = Native.bind_window_gl(window);
    } else {
        bound = Native.bind_graphics_context_key(candidate_context_key);
    }
    if !bound {
        log_error("Cannot restore the selected Simp target after context cleanup.");
        if (state.vertex_array || state.framebuffer) &&
            Native.bind_graphics_context_key(candidate_context_key) {
            simp_load_gl(state);
            if state.vertex_array &&
                (candidate_context_key != saved.gl_context_key ||
                 state.vertex_array != saved.vertex_array)
                state.gl_procedures.glDeleteVertexArrays(1, *state.vertex_array);
            if candidate_framebuffer
                state.gl_procedures.glDeleteFramebuffers(1, *state.framebuffer);
        }
        if changed_domain && (state.shader || state.vertex_buffer) &&
            Native.bind_maintenance_gl(domain) {
            simp_load_gl(state);
            if state.shader state.gl_procedures.glDeleteProgram(state.shader);
            if state.vertex_buffer
                state.gl_procedures.glDeleteBuffers(1, *state.vertex_buffer);
            state.gl_procedures.glFinish();
        }
        simp_restore_target(state, saved);
        if old_shared_objects_deleted {
            state.shader = 0;
            state.vertex_buffer = 0;
            state.shader_domain = null;
        }
        if old_vertex_array_deleted state.vertex_array = 0;
        if old_framebuffer_deleted state.framebuffer = 0;

        restored_old_target := true;
        if saved.kind == .WINDOW {
            restored_old_target = Native.bind_window_gl(saved.window);
        } else if saved.kind == .TEXTURE {
            restored_old_target = ifx
                saved.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
                Native.bind_graphics_context_key(saved.gl_context_key)
                then true else Native.bind_maintenance_gl(saved.graphics_domain);
        }
        if restored_old_target && saved.kind != .NONE {
            restored_old_target = simp_initialize_gl(state);
            if restored_old_target && saved.kind == .WINDOW {
                state.gl_procedures.glBindFramebuffer(
                    GL.GL_Procedures.GL_FRAMEBUFFER, 0,
                );
                state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_BACK);
                state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_BACK);
            } else if restored_old_target && saved.kind == .TEXTURE {
                saved_texture, _ := simp_find_texture_resource(saved.texture_key);
                if !saved_texture || !saved_texture.owner_alive {
                    restored_old_target = false;
                }
                state.framebuffer = 0;
                if restored_old_target
                    state.gl_procedures.glGenFramebuffers(1, *state.framebuffer);
                if state.framebuffer {
                    state.gl_procedures.glBindFramebuffer(
                        GL.GL_Procedures.GL_FRAMEBUFFER, state.framebuffer,
                    );
                    state.gl_procedures.glFramebufferTexture2D(
                        GL.GL_Procedures.GL_FRAMEBUFFER,
                        GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
                        GL.GL_Procedures.GL_TEXTURE_2D,
                        saved_texture.name, 0,
                    );
                    restored_old_target =
                        state.gl_procedures.glCheckFramebufferStatus(
                            GL.GL_Procedures.GL_FRAMEBUFFER,
                        ) == GL.GL_Procedures.GL_FRAMEBUFFER_COMPLETE;
                    if restored_old_target {
                        state.gl_procedures.glDrawBuffer(
                            GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
                        );
                        state.gl_procedures.glReadBuffer(
                            GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
                        );
                        if saved_binding.context_key == saved.gl_context_key &&
                            saved.framebuffer != 0 {
                            if saved_binding.draw_framebuffer ==
                                cast(GL.GL_Procedures.GLint) saved.framebuffer {
                                saved_binding.draw_framebuffer =
                                    cast(GL.GL_Procedures.GLint) state.framebuffer;
                                saved_binding.draw_buffer =
                                    cast(GL.GL_Procedures.GLint)
                                        GL.GL_Procedures.GL_COLOR_ATTACHMENT0;
                            }
                            if saved_binding.read_framebuffer ==
                                cast(GL.GL_Procedures.GLint) saved.framebuffer {
                                saved_binding.read_framebuffer =
                                    cast(GL.GL_Procedures.GLint) state.framebuffer;
                                saved_binding.read_buffer =
                                    cast(GL.GL_Procedures.GLint)
                                        GL.GL_Procedures.GL_COLOR_ATTACHMENT0;
                            }
                        }
                    } else {
                        state.gl_procedures.glDeleteFramebuffers(
                            1, *state.framebuffer,
                        );
                        state.framebuffer = 0;
                    }
                } else {
                    restored_old_target = false;
                }
            }
            state.gl_procedures.glViewport(0, 0, cast(u32) saved.width, cast(u32) saved.height);
        }
        if !restored_old_target {
            log_error("Cannot reconstruct the previous Simp target after OpenGL restoration failed.");
        }
        if !simp_restore_gl_binding(state, saved_binding) {
            log_error("Cannot restore the pre-selection OpenGL binding after target cleanup failed.");
        }
        if retained_domain Native.release_graphics_resource_lease(domain);
        return false;
    }
    simp_load_gl(state);
    state.gl_context_key = candidate_context_key;
    state.bound_context_key = candidate_context_key;
    state.bound_domain = domain;
    if kind == .WINDOW {
        state.gl_procedures.glBindFramebuffer(
            GL.GL_Procedures.GL_FRAMEBUFFER, 0,
        );
        state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_BACK);
        state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_BACK);
    } else {
        state.gl_procedures.glBindFramebuffer(
            GL.GL_Procedures.GL_FRAMEBUFFER, candidate_framebuffer,
        );
        state.gl_procedures.glDrawBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
        state.gl_procedures.glReadBuffer(GL.GL_Procedures.GL_COLOR_ATTACHMENT0);
    }
    state.gl_procedures.glViewport(0, 0, cast(u32) width, cast(u32) height);
    if saved.graphics_domain && saved.graphics_domain != domain
        Native.release_graphics_resource_lease(saved.graphics_domain);
    simp_collect_retired_textures();
    return true;
}

#scope_export

get_render_dimensions :: (window: Window_Type) -> width: s32, height: s32 {
    _, _, width, height, success := Window_Creation.get_dimensions(window, false);
    if !success return 0, 0;
    return width, height;
}

prepare_window :: (window: Window_Type, wanted_msaa: s64) -> chosen_msaa: s32 {
    samples, success := Native.prepare_window_gl(window, wanted_msaa);
    return samples;
}

set_render_target :: (
    window: Window_Type,
    coords: Simp_Coordinate_System = .RIGHT_HANDED,
) {
    state := simp_renderer_state();
    if !state return;
    if state.target_kind == .WINDOW && state.window == window &&
        state.coordinates == coords {
        if Native.window_graphics_context_key(window) !=
            cast(Native.Native_GL_Context_Key) 0 return;
        simp_forget_retired_window_target(state);
    }
    samples, prepared := Native.prepare_window_gl(window, 0);
    if !prepared return;
    new_domain := Native.window_graphics_domain(window);
    width, height := get_render_dimensions(window);
    if width <= 0 || height <= 0 {
        log_error("Cannot select zero-sized render window %.", window);
        return;
    }
    simp_select_target(
        state,
        .WINDOW,
        window,
        cast(Simp_Texture_Key) 0,
        coords,
        width,
        height,
        new_domain,
    );
}

set_render_target :: (
    texture: *Texture,
    coords: Simp_Coordinate_System = .RIGHT_HANDED,
) {
    state := simp_renderer_state();
    if !state || !texture return;
    candidate_resource := simp_find_public_texture_resource(texture);
    if !candidate_resource return;
    if state.target_kind == .TEXTURE &&
        state.texture_key == texture.backend_key &&
        state.coordinates == coords return;
    simp_select_target(
        state,
        .TEXTURE,
        INVALID_WINDOW,
        texture.backend_key,
        coords,
        candidate_resource.width,
        candidate_resource.height,
        candidate_resource.domain,
    );
}

set_shader_for_color :: (enable_blend := false) {
    state := simp_renderer_state();
    if !state return;
    if (state.sampled_texture_key != cast(Simp_Texture_Key) 0 ||
        state.blend_enabled != enable_blend) && !simp_flush(state) return;
    state.sampled_texture_key = cast(Simp_Texture_Key) 0;
    state.blend_enabled = enable_blend;
}

set_shader_for_images :: (texture: *Texture) {
    state := simp_renderer_state();
    if !state return;
    candidate_key := cast(Simp_Texture_Key) 0;
    candidate_resource: *Simp_Texture_Resource;
    if texture {
        candidate_resource = simp_find_public_texture_resource(texture);
        if !candidate_resource return;
        candidate_key = texture.backend_key;
    }
    if texture && state.target_kind == .TEXTURE &&
        candidate_key == state.texture_key {
        log_error("A Simp render target cannot be sampled in the same draw batch.");
        return;
    }
    if candidate_resource && state.graphics_domain &&
        candidate_resource.domain != state.graphics_domain {
        log_error("Cannot sample a texture from a different OpenGL share domain.");
        return;
    }
    if state.sampled_texture_key == candidate_key return;
    if !simp_flush(state) return;
    state.sampled_texture_key = candidate_key;
}

update_window :: (window: Window_Type) {
    state := simp_renderer_state();
    if !state || state.target_kind != .WINDOW || state.window != window return;
    if Native.window_graphics_context_key(window) ==
        cast(Native.Native_GL_Context_Key) 0 {
        simp_forget_retired_window_target(state);
        return;
    }
    if !simp_flush(state) return;
    if !simp_finish_shared_writes(state) return;
    if !simp_bind_selected_target(state) return;
    width, height := get_render_dimensions(window);
    if width <= 0 || height <= 0 return;
    state.width = width;
    state.height = height;
    state.gl_procedures.glViewport(0, 0, cast(u32) width, cast(u32) height);
}

swap_buffers :: (window: Window_Type, vsync: bool = true) {
    state := simp_renderer_state();
    if !state return;
    if !simp_flush(state) return;
    if !simp_finish_shared_writes(state) return;
    _, prepared := Native.prepare_window_gl(window, 0);
    if !prepared return;
    saved_binding := simp_capture_gl_binding(state);
    if !Native.bind_window_gl(window) {
        if !simp_restore_gl_binding(state, saved_binding)
            log_error("Cannot restore the OpenGL binding after a failed presentation bind.");
        return;
    }
    #if OS == .LINUX {
        simp_load_gl(state);
        if !state.gl_procedures.glGetString {
            log_error("OpenGL presentation procedures are unavailable.");
            simp_restore_gl_binding(state, saved_binding);
            return;
        } else if state.gl_procedures.GLX_EXT_swap_control &&
            state.gl_procedures.glXSwapIntervalEXT {
            state.gl_procedures.glXSwapIntervalEXT(X11.x_global_display,
                Native.window_glx_drawable(window), ifx vsync then 1 else 0);
        } else if state.gl_procedures.GLX_MESA_swap_control &&
            state.gl_procedures.glXSwapIntervalMESA {
            status := state.gl_procedures.glXSwapIntervalMESA(
                ifx vsync then 1 else 0,
            );
            if status != 0 log_error("MESA swap-interval request failed with status %.", status);
        } else if state.gl_procedures.GLX_SGI_swap_control &&
            state.gl_procedures.glXSwapIntervalSGI {
            if !vsync log_error("GLX_SGI_swap_control cannot disable vertical synchronization.");
            else {
                status := state.gl_procedures.glXSwapIntervalSGI(1);
                if status != 0 log_error("SGI swap-interval request failed with status %.", status);
            }
        } else {
            log_error("No supported OpenGL swap-control extension is available.");
        }
        drawable := Native.window_glx_drawable(window);
        X11.glXSwapBuffers(X11.x_global_display, drawable);
    } else {
        if !Native.set_swap_interval(window, vsync)
            log_error("Cannot set the swap interval for window %.", window);
        if !Native.swap_window_buffers(window)
            log_error("Cannot swap buffers for window %.", window);
    }
    if !simp_restore_gl_binding(state, saved_binding)
        log_error("Cannot restore the OpenGL binding and framebuffer state after presentation.");
}

clear_render_target :: (r, g, b, a: float32) {
    state := simp_renderer_state();
    if !state || state.target_kind == .NONE return;
    if !simp_flush(state) return;
    if !simp_bind_selected_target(state) return;
    state.gl_procedures.glDisable(GL.GL_Procedures.GL_SCISSOR_TEST);
    state.gl_procedures.glClearColor(r, g, b, a);
    state.gl_procedures.glClear(GL.GL_Procedures.GL_COLOR_BUFFER_BIT);
    if state.scissor_enabled {
        x := cast(s32) min(state.scissor_min.x, state.scissor_max.x);
        y := cast(s32) min(state.scissor_min.y, state.scissor_max.y);
        right := cast(s32) max(state.scissor_min.x, state.scissor_max.x);
        top := cast(s32) max(state.scissor_min.y, state.scissor_max.y);
        gl_y := ifx state.coordinates == .LEFT_HANDED
            then state.height - top else y;
        state.gl_procedures.glEnable(GL.GL_Procedures.GL_SCISSOR_TEST);
        state.gl_procedures.glScissor(x, gl_y, cast(u32) (right - x), cast(u32) (top - y));
    }
}

set_scissor :: (p0: Vector2, p1: Vector2) {
    state := simp_renderer_state();
    if !state return;
    if !simp_flush(state) return;
    state.scissor_min = p0;
    state.scissor_max = p1;
    state.scissor_enabled = true;
}

set_scissor :: (x0, y0, x1, y1: s32) {
    set_scissor(
        .{cast(float32) x0, cast(float32) y0},
        .{cast(float32) x1, cast(float32) y1},
    );
}

clear_scissor :: () {
    state := simp_renderer_state();
    if !state return;
    if !simp_flush(state) return;
    state.scissor_enabled = false;
}

immediate_begin :: () {}
immediate_flush :: () { simp_flush(simp_renderer_state()); }

immediate_triangle :: (
    p0: Vector3, p1: Vector3, p2: Vector3,
    c0 := Vector4.{1,1,1,1},
    c1 := Vector4.{1,1,1,1},
    c2 := Vector4.{1,1,1,1},
    uv0 := Vector2.{},
    uv1 := Vector2.{},
    uv2 := Vector2.{},
    normal := Vector3.{z = 1},
) {
    state := simp_renderer_state();
    if !state return;
    simp_add_triangle(state,
        simp_vertex(.{p0.x, p0.y}, c0, uv0.x, uv0.y),
        simp_vertex(.{p1.x, p1.y}, c1, uv1.x, uv1.y),
        simp_vertex(.{p2.x, p2.y}, c2, uv2.x, uv2.y));
}

immediate_quad :: (x0, y0, x1, y1: float64, color: Vector4) {
    immediate_quad(
        .{cast(float32) x0, cast(float32) y0},
        .{cast(float32) x1, cast(float32) y0},
        .{cast(float32) x1, cast(float32) y1},
        .{cast(float32) x0, cast(float32) y1},
        color,
    );
}

immediate_quad :: (
    p0: Vector2, p1: Vector2, p2: Vector2, p3: Vector2,
    color := Vector4.{1,1,1,1},
    uv0 := Vector2.{0,0}, uv1 := Vector2.{1,0},
    uv2 := Vector2.{1,1}, uv3 := Vector2.{0,1},
) {
    state := simp_renderer_state();
    if !state return;
    a := simp_vertex(p0, color, uv0.x, uv0.y);
    b := simp_vertex(p1, color, uv1.x, uv1.y);
    c := simp_vertex(p2, color, uv2.x, uv2.y);
    d := simp_vertex(p3, color, uv3.x, uv3.y);
    simp_add_triangle(state, a, b, c);
    simp_add_triangle(state, a, c, d);
}

enable_window :: (window: Window_Type) {
    set_render_target(window);
}

disable_window :: (window: Window_Type) {
    state := simp_renderer_state();
    if !state || state.target_kind != .WINDOW || state.window != window return;
    if !simp_flush(state) return;
    if !simp_finish_shared_writes(state) return;
    state.target_kind = .NONE;
    state.window = INVALID_WINDOW;
    state.texture_key = cast(Simp_Texture_Key) 0;
}

set_shader_for_gradient :: (
    gradient: Any,
    extra_draw_info: Any = null,
    value: Any = null,
) {}

set_shader_for_rects :: () {}
set_shader_for_text :: () {}

set_anti_aliasing :: (enabled: bool) {
    state := simp_renderer_state();
    if !state || state.gl_context_key == cast(Native.Native_GL_Context_Key) 0 ||
        Native.current_graphics_context_key() != state.gl_context_key return;
    if enabled state.gl_procedures.glEnable(GL.GL_Procedures.GL_MULTISAMPLE);
    else state.gl_procedures.glDisable(GL.GL_Procedures.GL_MULTISAMPLE);
}

set_color_map :: (map: Any) {}
set_hinting :: (enabled: bool) {}
set_show_tab_characters_in_selection :: (enabled: bool) {}

immediate_rounded_rect :: (
    p0: Vector2,
    p1: Vector2,
    color: Vector4,
    center: Vector2,
    size: Vector2,
    radius: float,
    softness: float,
) {}
