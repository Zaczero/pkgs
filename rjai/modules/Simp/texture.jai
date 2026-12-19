#scope_module

simp_next_texture_key :: () -> key: Simp_Texture_Key {
    if next_simp_texture_key == U64_MAX {
        log_error("Simp exhausted its texture identity space.");
        return cast(Simp_Texture_Key) 0;
    }
    result := cast(Simp_Texture_Key) next_simp_texture_key;
    next_simp_texture_key += 1;
    return result;
}

simp_find_texture_resource :: (
    key: Simp_Texture_Key,
) -> resource: *Simp_Texture_Resource, index: s64 {
    if key == cast(Simp_Texture_Key) 0 return null, -1;
    for * simp_texture_resources {
        if it.key == key return it, it_index;
    }
    return null, -1;
}

simp_find_public_texture_resource :: (
    texture: *Texture,
) -> resource: *Simp_Texture_Resource {
    if !texture return null;
    resource, _ := simp_find_texture_resource(texture.backend_key);
    if !resource || !resource.owner_alive return null;
    return resource;
}

simp_find_public_texture_resource_key :: (
    key: Simp_Texture_Key,
) -> resource: *Simp_Texture_Resource {
    resource, _ := simp_find_texture_resource(key);
    if !resource || !resource.owner_alive return null;
    return resource;
}

simp_retain_texture_resource :: (key: Simp_Texture_Key) -> bool {
    resource, _ := simp_find_texture_resource(key);
    if !resource return false;
    resource.renderer_uses += 1;
    return true;
}

simp_release_texture_resource :: (key: Simp_Texture_Key) -> bool {
    resource, _ := simp_find_texture_resource(key);
    if !resource return false;
    assert(resource.renderer_uses > 0,
        "A renderer texture reference must be released exactly once.");
    resource.renderer_uses -= 1;
    if !resource.owner_alive && resource.renderer_uses == 0
        return simp_retire_texture_resource(key);
    return true;
}

simp_retire_texture_resource :: (key: Simp_Texture_Key) -> bool {
    resource, index := simp_find_texture_resource(key);
    if !resource return true;
    if resource.owner_alive || resource.renderer_uses != 0 return false;

    name := resource.name;
    domain := resource.domain;
    deletion_committed := resource.deletion_committed;
    saved_binding_state := simp_renderer_state();
    if !saved_binding_state return false;
    saved_binding := simp_capture_gl_binding(saved_binding_state);
    if !simp_bind_texture_domain(saved_binding_state, domain) {
        log_error("Cannot bind a compatible context to retire Simp texture %.", key);
        simp_restore_gl_binding(saved_binding_state, saved_binding);
        return false;
    }
    if !deletion_committed {
        saved_binding_state.gl_procedures.glDeleteTextures(1, *name);
        saved_binding_state.gl_procedures.glFinish();
        resource, _ = simp_find_texture_resource(key);
        if !resource return true;
        // A failed restore can retry after GL has made this name reusable.
        resource.deletion_committed = true;
        resource.name = 0;
    }
    if domain.window_leases == 0 && domain.resource_leases == 1 &&
        saved_binding_state.graphics_domain != domain &&
        saved_binding.context_key != cast(Native.Native_GL_Context_Key) 0 &&
        Native.graphics_domain_for_context_key(saved_binding.context_key) == domain {
        saved_binding.context = null;
        saved_binding.context_key = cast(Native.Native_GL_Context_Key) 0;
        saved_binding.draw = 0;
        saved_binding.read = 0;
        saved_binding.has_gl_state = false;
    }
    if !simp_restore_gl_binding(saved_binding_state, saved_binding) return false;

    resource, index = simp_find_texture_resource(key);
    if !resource return true;
    resource.domain = null;
    array_ordered_remove_by_index(*simp_texture_resources, index);
    Native.release_graphics_resource_lease(domain);
    return true;
}

simp_collect_retired_textures :: () {
    index := simp_texture_resources.count;
    while index > 0 {
        index -= 1;
        resource := simp_texture_resources[index];
        if resource.owner_alive || resource.renderer_uses != 0 continue;
        simp_retire_texture_resource(resource.key);
    }
}

simp_add_texture_resource :: (
    name: GL.GL_Procedures.GLuint,
    width, height: s32,
    format: Texture_Format,
    domain: *Native.Native_Graphics_Domain,
    owner_descriptor: *Texture,
    owner_allocator: Allocator,
) -> Simp_Texture_Key {
    key := simp_next_texture_key();
    if key == cast(Simp_Texture_Key) 0 return key;
    if !simp_texture_resources.allocator.proc
        simp_texture_resources.allocator = context.default_allocator;
    resource: Simp_Texture_Resource;
    resource.key = key;
    resource.name = name;
    resource.width = width;
    resource.height = height;
    resource.format = format;
    resource.domain = domain;
    resource.owner_descriptor = owner_descriptor;
    resource.owner_allocator = owner_allocator;
    resource.owner_alive = true;
    array_add(*simp_texture_resources, resource);
    return key;
}

simp_gl_format :: (
    format: Texture_Format,
) -> internal: GL.GL_Procedures.GLint, external: GL.GL_Procedures.GLenum,
    bytes_per_pixel: s32 {
    if format == .RGB8 return GL.GL_Procedures.GL_RGB8,
        GL.GL_Procedures.GL_RGB, 3;
    if format == .RGBA8 return GL.GL_Procedures.GL_RGBA8,
        GL.GL_Procedures.GL_RGBA, 4;
    if format == .BGRA8 return GL.GL_Procedures.GL_RGBA8,
        GL.GL_Procedures.GL_BGRA, 4;
    return 0, 0, 0;
}

simp_current_domain :: (state: *Simp_Immediate_State)
    -> domain: *Native.Native_Graphics_Domain {
    if !state return null;
    if state.graphics_domain return state.graphics_domain;
    if state.target_kind == .WINDOW {
        return Native.window_graphics_domain(state.window);
    }
    if state.target_kind == .TEXTURE {
        resource, _ := simp_find_texture_resource(state.texture_key);
        if resource return resource.domain;
    }
    return null;
}

simp_release_renderer_texture_uses :: (
    state: *Simp_Immediate_State,
    key: Simp_Texture_Key,
    binding: *Simp_GL_Binding,
) -> bool {
    if !state || key == cast(Simp_Texture_Key) 0 return true;
    if state.target_kind == .TEXTURE && state.texture_key == key {
        old_framebuffer := state.framebuffer;
        if old_framebuffer &&
            state.gl_context_key != cast(Native.Native_GL_Context_Key) 0 &&
            Native.graphics_domain_for_context_key(state.gl_context_key) != null {
            if Native.current_graphics_context_key() != state.gl_context_key &&
                !Native.bind_graphics_context_key(state.gl_context_key) {
                log_error("Cannot bind the texture target context to release its render-target use.");
                return false;
            }
            simp_load_gl(state);
            state.gl_procedures.glDeleteFramebuffers(1, *old_framebuffer);
            if binding.context_key == state.gl_context_key {
                if binding.draw_framebuffer == cast(GL.GL_Procedures.GLint) old_framebuffer {
                    binding.draw_framebuffer = 0;
                    binding.draw_buffer = cast(GL.GL_Procedures.GLint)
                        GL.GL_Procedures.GL_BACK;
                }
                if binding.read_framebuffer == cast(GL.GL_Procedures.GLint) old_framebuffer {
                    binding.read_framebuffer = 0;
                    binding.read_buffer = cast(GL.GL_Procedures.GLint)
                        GL.GL_Procedures.GL_BACK;
                }
            }
        }
        state.target_kind = .NONE;
        state.texture_key = cast(Simp_Texture_Key) 0;
        state.width = 0;
        state.height = 0;
        state.framebuffer = 0;
    }
    if state.sampled_texture_key == key
        state.sampled_texture_key = cast(Simp_Texture_Key) 0;
    return true;
}

simp_upload_bitmap :: (
    texture: *Texture,
    bitmap: *Bitmap,
    build_mipmaps: bool = false,
    font: *Dynamic_Font = null,
) -> bool {
    if !texture || !bitmap || bitmap.width <= 0 || bitmap.height <= 0 ||
        !bitmap.data.data return false;
    old_key := texture.backend_key;
    old_resource, _ := simp_find_texture_resource(old_key);
    old_texture: Simp_Texture_Resource;
    has_old_texture := old_resource != null;
    if has_old_texture {
        old_texture = old_resource.*;
        if old_texture.owner_alive && old_texture.owner_descriptor &&
            old_texture.owner_descriptor != texture {
            log_error("Cannot replace a Simp render target through a copied descriptor.");
            return false;
        }
    }
    transfers_descriptor := has_old_texture && old_texture.owner_alive &&
        old_texture.owner_descriptor == texture;
    owner_allocator := ifx transfers_descriptor
        then old_texture.owner_allocator else context.default_allocator;
    internal_format, external_format, bytes_per_pixel :=
        simp_gl_format(bitmap.format);
    if font {
        internal_format = GL.GL_Procedures.GL_R8;
        external_format = GL.GL_Procedures.GL_RED;
        bytes_per_pixel = 1;
    }
    if internal_format == 0 {
        log_error("Simp cannot upload bitmap format % as an ordinary color texture.",
            bitmap.format);
        return false;
    }
    if bitmap.flags & .IS_SRGB {
        if bitmap.format == .RGB8 {
            internal_format = GL.GL_Procedures.GL_SRGB8;
        } else {
            internal_format = GL.GL_Procedures.GL_SRGB8_ALPHA8;
        }
    }
    tight_stride := cast(s64) bitmap.width * bytes_per_pixel;
    row_stride := cast(s64) bitmap.stride;
    if row_stride < tight_stride || row_stride <= 0 {
        log_error("Bitmap row stride % is invalid for format %.", bitmap.stride,
            bitmap.format);
        return false;
    }
    if cast(s64) bitmap.height - 1 >
        (S64_MAX - tight_stride) / row_stride {
        log_error("Bitmap byte extent overflows the addressable image size.");
        return false;
    }
    required_bytes := (cast(s64) bitmap.height - 1) * row_stride + tight_stride;
    if bitmap.data.count < required_bytes {
        log_error("Bitmap contains % bytes; the pixel rows require %.",
            bitmap.data.count, required_bytes);
        return false;
    }

    state := simp_renderer_state();
    if !state return false;
    if !simp_flush(state) return false;
    if !simp_finish_shared_writes(state) return false;
    domain := simp_current_domain(state);
    if !domain return false;
    saved_binding := simp_capture_gl_binding(state);
    if !simp_bind_texture_domain(state, domain) {
        if !simp_restore_gl_binding(state, saved_binding)
            log_error("Cannot restore the OpenGL binding after a failed texture upload bind.");
        return false;
    }

    procs := *state.gl_procedures;
    if build_mipmaps && !procs.glGenerateMipmap {
        log_error("OpenGL mipmap generation is unavailable for this context.");
        simp_restore_gl_binding(state, saved_binding);
        return false;
    }
    tight_size := tight_stride * bitmap.height;
    upload_data := bitmap.data.data;
    upload_row_length := cast(GL.GL_Procedures.GLint) (row_stride / bytes_per_pixel);
    tight_copy: *u8;
    if row_stride % bytes_per_pixel != 0 {
        tight_copy = cast(*u8) alloc(tight_size, context.allocator);
        if !tight_copy {
            simp_restore_gl_binding(state, saved_binding);
            return false;
        }
        for row: 0..bitmap.height-1 {
            memcpy(
                tight_copy + cast(s64) row * tight_stride,
                bitmap.data.data + cast(s64) row * row_stride,
                tight_stride,
            );
        }
        upload_data = tight_copy;
        upload_row_length = bitmap.width;
    }
    defer if tight_copy free(tight_copy, context.allocator);
    previous_texture: GL.GL_Procedures.GLint;
    previous_alignment: GL.GL_Procedures.GLint;
    previous_row_length: GL.GL_Procedures.GLint;
    previous_skip_rows: GL.GL_Procedures.GLint;
    previous_skip_pixels: GL.GL_Procedures.GLint;
    previous_unpack_buffer: GL.GL_Procedures.GLint;
    procs.glGetIntegerv(GL.GL_Procedures.GL_TEXTURE_BINDING_2D,
        *previous_texture);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_ALIGNMENT,
        *previous_alignment);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH,
        *previous_row_length);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS,
        *previous_skip_rows);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS,
        *previous_skip_pixels);
    procs.glGetIntegerv(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER_BINDING,
        *previous_unpack_buffer);

    name: GL.GL_Procedures.GLuint;
    // Existing coverage texels never change position on a same-size atlas.
    // Reuse storage only within its graphics domain, after flushing queued use.
    partial := font && old_texture.owner_alive && old_texture.domain == domain &&
        old_texture.width == bitmap.width && old_texture.height == bitmap.height &&
        old_texture.format == .R8;
    if partial name = old_texture.name;
    else procs.glGenTextures(1, *name);
    if !name {
        simp_restore_gl_binding(state, saved_binding);
        return false;
    }
    procs.glBindBuffer(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER, 0);
    procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D, name);
    if !partial {
        procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
            GL.GL_Procedures.GL_TEXTURE_MIN_FILTER,
            ifx build_mipmaps then GL.GL_Procedures.GL_LINEAR_MIPMAP_LINEAR
                else GL.GL_Procedures.GL_LINEAR);
        procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
            GL.GL_Procedures.GL_TEXTURE_MAG_FILTER, GL.GL_Procedures.GL_LINEAR);
        procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
            GL.GL_Procedures.GL_TEXTURE_WRAP_S, GL.GL_Procedures.GL_CLAMP_TO_EDGE);
        procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
            GL.GL_Procedures.GL_TEXTURE_WRAP_T, GL.GL_Procedures.GL_CLAMP_TO_EDGE);
        if font {
            // Coverage modulates alpha, leaving the glyph's tint to the vertices.
            procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D, GL.GL_Procedures.GL_TEXTURE_SWIZZLE_R, GL.GL_Procedures.GL_ONE);
            procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D, GL.GL_Procedures.GL_TEXTURE_SWIZZLE_G, GL.GL_Procedures.GL_ONE);
            procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D, GL.GL_Procedures.GL_TEXTURE_SWIZZLE_B, GL.GL_Procedures.GL_ONE);
            procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D, GL.GL_Procedures.GL_TEXTURE_SWIZZLE_A, GL.GL_Procedures.GL_RED);
        }
    }
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ALIGNMENT, 1);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH,
        upload_row_length);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS, 0);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS, 0);
    if partial {
        procs.glTexSubImage2D(GL.GL_Procedures.GL_TEXTURE_2D, 0, font.dirty_left, font.dirty_top,
            cast(u32)(font.dirty_right-font.dirty_left), cast(u32)(font.dirty_bottom-font.dirty_top),
            external_format, GL.GL_Procedures.GL_UNSIGNED_BYTE,
            upload_data + cast(s64)font.dirty_top*row_stride + font.dirty_left);
    } else procs.glTexImage2D(GL.GL_Procedures.GL_TEXTURE_2D, 0, internal_format,
        cast(u32) bitmap.width, cast(u32) bitmap.height, 0, external_format,
        GL.GL_Procedures.GL_UNSIGNED_BYTE, upload_data);
    if build_mipmaps procs.glGenerateMipmap(GL.GL_Procedures.GL_TEXTURE_2D);
    gl_error := procs.glGetError();
    procs.glFinish();
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ALIGNMENT, previous_alignment);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH, previous_row_length);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS, previous_skip_rows);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS, previous_skip_pixels);
    procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D,
        cast(GL.GL_Procedures.GLuint) previous_texture);
    procs.glBindBuffer(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER,
        cast(GL.GL_Procedures.GLuint) previous_unpack_buffer);
    if gl_error != GL.GL_Procedures.GL_NO_ERROR {
        if !partial procs.glDeleteTextures(1, *name);
        log_error("OpenGL rejected texture upload with error %.", gl_error);
        simp_restore_gl_binding(state, saved_binding);
        return false;
    }

    if partial return simp_restore_gl_binding(state, saved_binding);

    if !Native.retain_graphics_resource_domain(domain) {
        procs.glDeleteTextures(1, *name);
        simp_restore_gl_binding(state, saved_binding);
        return false;
    }
    new_key := simp_add_texture_resource(
        name,
        bitmap.width,
        bitmap.height,
        bitmap.format,
        domain,
        ifx transfers_descriptor then texture else null,
        owner_allocator,
    );
    if new_key == cast(Simp_Texture_Key) 0 {
        Native.release_graphics_resource_lease(domain);
        procs.glDeleteTextures(1, *name);
        simp_restore_gl_binding(state, saved_binding);
        return false;
    }
    if transfers_descriptor {
        old_resource, _ = simp_find_texture_resource(old_key);
        if old_resource old_resource.owner_descriptor = null;
    }
    texture.id = cast(int) name;
    texture.width = bitmap.width;
    texture.height = bitmap.height;
    texture.format = bitmap.format;
    texture.backend_key = new_key;

    if has_old_texture && old_texture.owner_alive {
        old_resource, _ = simp_find_texture_resource(old_key);
        if old_resource old_resource.owner_alive = false;
        if !simp_release_renderer_texture_uses(state, old_key, *saved_binding)
            log_error("The previous Simp texture remains leased by active renderer use.");
        old_resource, _ = simp_find_texture_resource(old_key);
        if old_resource && old_resource.renderer_uses == 0
            simp_retire_texture_resource(old_key);
    }
    if !simp_restore_gl_binding(state, saved_binding)
        log_error("Cannot restore the OpenGL state after texture upload.");
    return true;
}

simp_restore_after_texture_readback :: (
    state: *Simp_Immediate_State,
    display: Simp_GL_Display,
    gl_context: *void,
    draw: u64,
    read: u64,
    saved_state_context_key: Native.Native_GL_Context_Key,
    saved_state_vao: GL.GL_Procedures.GLuint,
    saved_state_fbo: GL.GL_Procedures.GLuint,
) -> bool {
    restored := Native.restore_gl_binding(display, gl_context, draw, read);
    if !restored {
        log_error("Cannot restore the OpenGL binding after texture readback.");
        return false;
    }
    state.gl_context_key = saved_state_context_key;
    state.bound_context_key = Native.graphics_context_key(gl_context);
    #if OS == .WINDOWS {
        if state.bound_context_key != cast(Native.Native_GL_Context_Key) 0 simp_load_gl(state);
    }
    state.bound_domain =
        Native.graphics_domain_for_context_key(state.bound_context_key);
    state.vertex_array = saved_state_vao;
    state.framebuffer = saved_state_fbo;
    return true;
}

#scope_export

texture_load_from_file :: (texture: *Texture, filename: string) -> bool {
    if !texture || filename.count == 0 return false;
    bitmap: Bitmap;
    if !bitmap_load(*bitmap, filename) return false;
    defer deinit(*bitmap);
    return simp_upload_bitmap(texture, *bitmap);
}

texture_load_from_memory :: (
    texture: *Texture,
    memory: []u8,
    srgb: bool = false,
    build_mipmaps: bool = false,
) -> bool {
    if !texture || memory.count == 0 return false;
    bitmap: Bitmap;
    if !bitmap_load_from_memory(*bitmap, memory) return false;
    if srgb bitmap.flags |= .IS_SRGB;
    defer deinit(*bitmap);
    return simp_upload_bitmap(texture, *bitmap, build_mipmaps);
}

texture_load_from_bitmap :: (texture: *Texture, bitmap: *Bitmap) -> bool {
    return simp_upload_bitmap(texture, bitmap);
}

texture_create_render_target :: (
    width: int,
    height: int,
    format: Texture_Format,
    flags: u64 = 0,
) -> *Texture {
    if width <= 0 || height <= 0 || width > S32_MAX || height > S32_MAX {
        log_error("Invalid Simp render-target dimensions %, %.", width, height);
        return null;
    }
    if flags != 0 {
        log_error("Unsupported Simp render-target flags %.", flags);
        return null;
    }
    internal_format, _, _ := simp_gl_format(format);
    if internal_format == 0 {
        log_error("Simp render targets do not support format %.", format);
        return null;
    }
    state := simp_renderer_state();
    if !state return null;
    domain := simp_current_domain(state);
    if !domain return null;
    if !simp_flush(state) return null;
    if !simp_finish_shared_writes(state) return null;
    saved_binding := simp_capture_gl_binding(state);
    if !simp_bind_texture_domain(state, domain) {
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }

    procs := *state.gl_procedures;
    previous_texture: GL.GL_Procedures.GLint;
    previous_unpack_alignment: GL.GL_Procedures.GLint;
    previous_unpack_row_length: GL.GL_Procedures.GLint;
    previous_unpack_skip_rows: GL.GL_Procedures.GLint;
    previous_unpack_skip_pixels: GL.GL_Procedures.GLint;
    previous_unpack_buffer: GL.GL_Procedures.GLint;
    procs.glGetIntegerv(GL.GL_Procedures.GL_TEXTURE_BINDING_2D, *previous_texture);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_ALIGNMENT,
        *previous_unpack_alignment);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH,
        *previous_unpack_row_length);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS,
        *previous_unpack_skip_rows);
    procs.glGetIntegerv(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS,
        *previous_unpack_skip_pixels);
    procs.glGetIntegerv(
        GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER_BINDING, *previous_unpack_buffer,
    );
    procs.glBindBuffer(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER, 0);
    name: GL.GL_Procedures.GLuint;
    procs.glGenTextures(1, *name);
    if !name {
        procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D,
            cast(GL.GL_Procedures.GLuint) previous_texture);
        procs.glBindBuffer(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER,
            cast(GL.GL_Procedures.GLuint) previous_unpack_buffer);
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }
    procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D, name);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ALIGNMENT, 1);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH, 0);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS, 0);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS, 0);
    procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
        GL.GL_Procedures.GL_TEXTURE_MIN_FILTER, GL.GL_Procedures.GL_LINEAR);
    procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
        GL.GL_Procedures.GL_TEXTURE_MAG_FILTER, GL.GL_Procedures.GL_LINEAR);
    procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
        GL.GL_Procedures.GL_TEXTURE_WRAP_S, GL.GL_Procedures.GL_CLAMP_TO_EDGE);
    procs.glTexParameteri(GL.GL_Procedures.GL_TEXTURE_2D,
        GL.GL_TEXTURE_WRAP_T, GL.GL_Procedures.GL_CLAMP_TO_EDGE);
    procs.glTexImage2D(GL.GL_Procedures.GL_TEXTURE_2D, 0, internal_format,
        cast(u32) width, cast(u32) height, 0,
        GL.GL_Procedures.GL_RGBA, GL.GL_Procedures.GL_UNSIGNED_BYTE, null);
    gl_error := procs.glGetError();
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ALIGNMENT,
        previous_unpack_alignment);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_ROW_LENGTH,
        previous_unpack_row_length);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_ROWS,
        previous_unpack_skip_rows);
    procs.glPixelStorei(GL.GL_Procedures.GL_UNPACK_SKIP_PIXELS,
        previous_unpack_skip_pixels);
    procs.glBindTexture(GL.GL_Procedures.GL_TEXTURE_2D,
        cast(GL.GL_Procedures.GLuint) previous_texture);
    procs.glBindBuffer(GL.GL_Procedures.GL_PIXEL_UNPACK_BUFFER,
        cast(GL.GL_Procedures.GLuint) previous_unpack_buffer);
    if gl_error != GL.GL_Procedures.GL_NO_ERROR {
        procs.glDeleteTextures(1, *name);
        log_error("OpenGL rejected render-target allocation with error %.", gl_error);
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }

    persistent_allocator := context.default_allocator;
    result := New(Texture, allocator = persistent_allocator);
    if !result {
        procs.glDeleteTextures(1, *name);
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }
    if !Native.retain_graphics_resource_domain(domain) {
        free(result, persistent_allocator);
        procs.glDeleteTextures(1, *name);
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }
    key := simp_add_texture_resource(
        name, cast(s32) width, cast(s32) height,
        format, domain, result, persistent_allocator,
    );
    if key == cast(Simp_Texture_Key) 0 {
        Native.release_graphics_resource_lease(domain);
        free(result, persistent_allocator);
        procs.glDeleteTextures(1, *name);
        simp_restore_gl_binding(state, saved_binding);
        return null;
    }
    result.* = .{
        id = cast(int) name,
        width = width,
        height = height,
        format = format,
        backend_key = key,
    };
    if !simp_restore_gl_binding(state, saved_binding)
        log_error("Cannot restore the OpenGL state after render-target allocation.");
    return result;
}

texture_destroy :: (texture: *Texture) {
    if !texture return;
    key := texture.backend_key;
    resource, _ := simp_find_texture_resource(key);
    if !resource || !resource.owner_alive return;
    state := simp_renderer_state();
    if !state return;
    if !simp_flush(state) return;
    if !simp_finish_shared_writes(state) return;
    saved_binding := simp_capture_gl_binding(state);
    resource, _ = simp_find_texture_resource(key);
    if !resource || !resource.owner_alive return;
    owner_descriptor := resource.owner_descriptor;
    owner_allocator := resource.owner_allocator;
    resource.owner_alive = false;
    resource.owner_descriptor = null;
    texture.id = 0;
    texture.width = 0;
    texture.height = 0;
    texture.backend_key = cast(Simp_Texture_Key) 0;
    if owner_descriptor && owner_descriptor != texture {
        owner_descriptor.id = 0;
        owner_descriptor.width = 0;
        owner_descriptor.height = 0;
        owner_descriptor.backend_key = cast(Simp_Texture_Key) 0;
    }
    if owner_descriptor free(owner_descriptor, owner_allocator);
    if !simp_release_renderer_texture_uses(state, key, *saved_binding)
        log_error("Simp texture retirement is waiting for an active renderer context.");
    simp_collect_retired_textures();
    if !simp_restore_gl_binding(state, saved_binding)
        log_error("Cannot restore the OpenGL binding after destroying a Simp texture.");
}

pixel_read_begin :: (
    source: *Texture,
    format: Texture_Format,
    width: int = -1,
    height: int = -1,
    srgb: bool = false,
    flip: bool = false,
) -> *Pixel_Read {
    resource := simp_find_public_texture_resource(source);
    if !resource return null;
    source_resource := resource.*;
    state := simp_renderer_state();
    if !state return null;
    if width < -1 || height < -1 || width > S32_MAX || height > S32_MAX
        return null;
    read_width := ifx width < 0 then source_resource.width else cast(s32) width;
    read_height := ifx height < 0 then source_resource.height else cast(s32) height;
    if read_width <= 0 || read_height <= 0 ||
        read_width > source_resource.width || read_height > source_resource.height
        return null;
    internal_format, external_format, bpp := simp_gl_format(format);
    if internal_format == 0 return null;
    bytes_per_row := cast(s64) read_width * bpp;
    if bytes_per_row <= 0 || bytes_per_row > S32_MAX || read_height > S64_MAX / bytes_per_row return null;
    if !simp_flush(state) return null;
    if !simp_finish_shared_writes(state) return null;
    byte_count := cast(s64) read_width * read_height * bpp;
    allocator := context.allocator;
    bytes := cast(*u8) alloc(byte_count, allocator);
    if !bytes return null;

    saved_display, saved_context, saved_draw, saved_read :=
        Native.capture_gl_binding();
    saved_state_context_key := state.gl_context_key;
    saved_state_vao := state.vertex_array;
    saved_state_fbo := state.framebuffer;
    if !simp_bind_texture_domain(state, source_resource.domain) {
        simp_restore_after_texture_readback(
            state, saved_display, saved_context, saved_draw, saved_read,
            saved_state_context_key, saved_state_vao, saved_state_fbo,
        );
        free(bytes, allocator);
        return null;
    }

    framebuffer: GL.GL_Procedures.GLuint;
    state.gl_procedures.glGenFramebuffers(1, *framebuffer);
    if !framebuffer {
        simp_restore_after_texture_readback(
            state, saved_display, saved_context, saved_draw, saved_read,
            saved_state_context_key, saved_state_vao, saved_state_fbo,
        );
        free(bytes, allocator);
        return null;
    }
    old_read: GL.GL_Procedures.GLint;
    old_pack_alignment: GL.GL_Procedures.GLint;
    old_pack_row_length: GL.GL_Procedures.GLint;
    old_pack_skip_rows: GL.GL_Procedures.GLint;
    old_pack_skip_pixels: GL.GL_Procedures.GLint;
    old_pack_buffer: GL.GL_Procedures.GLint;
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_READ_FRAMEBUFFER_BINDING, *old_read,
    );
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_PACK_ALIGNMENT, *old_pack_alignment,
    );
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_PACK_ROW_LENGTH, *old_pack_row_length,
    );
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_PACK_SKIP_ROWS, *old_pack_skip_rows,
    );
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_PACK_SKIP_PIXELS, *old_pack_skip_pixels,
    );
    state.gl_procedures.glGetIntegerv(
        GL.GL_Procedures.GL_PIXEL_PACK_BUFFER_BINDING, *old_pack_buffer,
    );
    state.gl_procedures.glBindBuffer(GL.GL_Procedures.GL_PIXEL_PACK_BUFFER, 0);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ALIGNMENT, 1);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ROW_LENGTH, 0);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_ROWS, 0);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_PIXELS, 0);
    state.gl_procedures.glBindFramebuffer(GL.GL_Procedures.GL_READ_FRAMEBUFFER,
        framebuffer);
    state.gl_procedures.glFramebufferTexture2D(
        GL.GL_Procedures.GL_READ_FRAMEBUFFER,
        GL.GL_Procedures.GL_COLOR_ATTACHMENT0,
        GL.GL_Procedures.GL_TEXTURE_2D,
        source_resource.name, 0,
    );
    if state.gl_procedures.glCheckFramebufferStatus(
        GL.GL_Procedures.GL_READ_FRAMEBUFFER,
    ) != GL.GL_Procedures.GL_FRAMEBUFFER_COMPLETE {
        state.gl_procedures.glBindFramebuffer(GL.GL_Procedures.GL_READ_FRAMEBUFFER,
            cast(GL.GL_Procedures.GLuint) old_read);
        state.gl_procedures.glBindBuffer(GL.GL_Procedures.GL_PIXEL_PACK_BUFFER,
            cast(GL.GL_Procedures.GLuint) old_pack_buffer);
        state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ALIGNMENT,
            old_pack_alignment);
        state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ROW_LENGTH,
            old_pack_row_length);
        state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_ROWS,
            old_pack_skip_rows);
        state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_PIXELS,
            old_pack_skip_pixels);
        state.gl_procedures.glDeleteFramebuffers(1, *framebuffer);
        simp_restore_after_texture_readback(
            state, saved_display, saved_context, saved_draw, saved_read,
            saved_state_context_key, saved_state_vao, saved_state_fbo,
        );
        free(bytes, allocator);
        return null;
    }
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ALIGNMENT, 1);
    state.gl_procedures.glReadPixels(0, 0, cast(u32) read_width, cast(u32) read_height,
        external_format, GL.GL_Procedures.GL_UNSIGNED_BYTE, bytes);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ALIGNMENT,
        old_pack_alignment);
    state.gl_procedures.glBindBuffer(GL.GL_Procedures.GL_PIXEL_PACK_BUFFER,
        cast(GL.GL_Procedures.GLuint) old_pack_buffer);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_ROW_LENGTH,
        old_pack_row_length);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_ROWS,
        old_pack_skip_rows);
    state.gl_procedures.glPixelStorei(GL.GL_Procedures.GL_PACK_SKIP_PIXELS,
        old_pack_skip_pixels);
    state.gl_procedures.glBindFramebuffer(GL.GL_Procedures.GL_READ_FRAMEBUFFER,
        cast(GL.GL_Procedures.GLuint) old_read);
    state.gl_procedures.glDeleteFramebuffers(1, *framebuffer);
    gl_error := state.gl_procedures.glGetError();
    restored := simp_restore_after_texture_readback(
        state, saved_display, saved_context, saved_draw, saved_read,
        saved_state_context_key, saved_state_vao, saved_state_fbo,
    );
    if gl_error != GL.GL_Procedures.GL_NO_ERROR || !restored {
        free(bytes, allocator);
        return null;
    }
    read_state := New(Simp_Pixel_Read_State, allocator = context.default_allocator);
    reader := New(Pixel_Read, allocator = context.default_allocator);
    if !read_state || !reader {
        if read_state free(read_state, context.default_allocator);
        if reader free(reader, context.default_allocator);
        free(bytes, allocator);
        return null;
    }
    read_state.* = .{};
    read_state.pixels.data = bytes;
    read_state.pixels.count = byte_count;
    read_state.allocator = allocator;
    read_state.owner_allocator = context.default_allocator;
    read_state.width = read_width;
    read_state.height = read_height;
    read_state.format = format;
    read_state.srgb = srgb;
    read_state.flip = flip;
    reader.opaque = read_state;
    return reader;
}

pixel_read_end :: (reader: *Pixel_Read) -> Bitmap {
    result: Bitmap;
    if !reader || !reader.opaque return result;
    state := reader.opaque;
    result.width = state.width;
    result.height = state.height;
    result.data = state.pixels;
    result.stride = cast(s32)(state.pixels.count / state.height);
    result.format = state.format;
    result.flags = .FREE_DATA_ON_DEINIT;
    if state.srgb result.flags |= .IS_SRGB;
    if state.flip {
        row_bytes := result.stride;
        temporary := cast(*u8) alloc(row_bytes, state.allocator);
        if temporary {
            for row: 0..state.height / 2 - 1 {
                top := result.data.data + cast(s64) row * row_bytes;
                bottom := result.data.data +
                    cast(s64) (state.height - 1 - row) * row_bytes;
                memcpy(temporary, top, row_bytes);
                memcpy(top, bottom, row_bytes);
                memcpy(bottom, temporary, row_bytes);
            }
            free(temporary, state.allocator);
        }
    }
    state.pixels = .{};
    owner_allocator := state.owner_allocator;
    free(state, owner_allocator);
    free(reader, owner_allocator);
    return result;
}
