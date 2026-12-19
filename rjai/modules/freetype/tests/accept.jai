// Compile-time and native acceptance for the generated FreeType declarations.
#import "Basic";
#import "freetype";
#load "aliases.jai";

CURVE_TAG_CONIC :: cast(FT_Byte) 0;
CURVE_TAG_ON    :: cast(FT_Byte) 1;
CURVE_TAG_CUBIC :: cast(FT_Byte) 2;

freetype_colr_union_controls :: () {
    paint: FT_COLR_Paint;

    paint.u.colr_layers.layer_iterator.num_layers = 3;
    assert(paint.u.colr_layers.layer_iterator.num_layers == 3);

    paint.u.glyph.glyphID = 5;
    assert(paint.u.glyph.glyphID == 5);

    paint.u.solid.color.palette_index = 7;
    assert(paint.u.solid.color.palette_index == 7);

    paint.u.linear_gradient.p0.x = 11;
    assert(paint.u.linear_gradient.p0.x == 11);

    paint.u.radial_gradient.r0 = 13;
    assert(paint.u.radial_gradient.r0 == 13);

    paint.u.sweep_gradient.start_angle = 17;
    assert(paint.u.sweep_gradient.start_angle == 17);

    paint.u.transform.affine._xx = 19;
    assert(paint.u.transform.affine._xx == 19);

    paint.u.translate.dx = 23;
    assert(paint.u.translate.dx == 23);

    paint.u.scale.scale_x = 29;
    assert(paint.u.scale.scale_x == 29);

    paint.u.rotate.angle = 31;
    assert(paint.u.rotate.angle == 31);

    paint.u.skew.x_skew_angle = 37;
    assert(paint.u.skew.x_skew_angle == 37);

    paint.u.composite.composite_mode = cast(FT_Composite_Mode) 41;
    assert(paint.u.composite.composite_mode == cast(FT_Composite_Mode) 41);

    paint.u.colr_glyph.glyphID = 43;
    assert(paint.u.colr_glyph.glyphID == 43);
}

freetype_type_controls :: () {
    freetype_alias_controls();
    long_bytes := ifx OS == .WINDOWS then 4 else 8;
    assert(size_of(FT_Long) == long_bytes);
    assert(size_of(FT_Pos) == long_bytes);
    assert(size_of(FT_Fixed) == long_bytes);
    assert(size_of(FT_F26Dot6) == long_bytes);
    assert(size_of(FT_Int32) == 4);
    assert(size_of(FT_Error) == 4);
    assert(size_of(FT_Bool) == 1);
    assert(type_info(type_of(ft_render_mode_normal)) == type_info(FT_Render_Mode));
    assert(type_info(type_of(ft_render_mode_mono)) == type_info(FT_Render_Mode));
    assert(type_info(type_of(ft_glyph_bbox_pixels)) == type_info(FT_Glyph_BBox_Mode));
    assert(type_info(FT_Outline_MoveTo_Func) == type_info(FT_Outline_MoveToFunc));
    assert(type_info(FT_Raster_Render_Func) == type_info(FT_Raster_RenderFunc));
    assert(type_info(FT_Render_Mode) != type_info(FT_Glyph_BBox_Mode));
    assert(FT_Render_Mode.NORMAL == FT_Render_Mode.FT_RENDER_MODE_NORMAL);
    assert(FT_Render_Mode.SDF == FT_Render_Mode.FT_RENDER_MODE_SDF);
    assert(type_info(type_of(FT_LOAD_TARGET_LCD)) == type_info(FT_Int32));
    assert(FT_LOAD_TARGET_LCD == FT_LOAD_TARGET_(.LCD));
    assert(size_of(FT_Load_Target) == 4);
    #if OS == .WINDOWS {
        assert(FT_LONG_MIN == S32_MIN);
    } else {
        assert(FT_LONG_MIN == S64_MIN);
    }
    assert(FT_LLONG_MIN == S64_MIN);
    assert(FT_LLONG_MAX == S64_MAX);
    assert(FT_ULLONG_MAX == U64_MAX);

    init_info := cast(*Type_Info_Procedure) type_info(type_of(FT_Init_FreeType));
    decompose_info := cast(*Type_Info_Procedure) type_info(type_of(FT_Outline_Decompose));
    move_info := cast(*Type_Info_Procedure) type_info(FT_Outline_MoveToFunc);
    line_info := cast(*Type_Info_Procedure) type_info(FT_Outline_LineToFunc);
    conic_info := cast(*Type_Info_Procedure) type_info(FT_Outline_ConicToFunc);
    cubic_info := cast(*Type_Info_Procedure) type_info(FT_Outline_CubicToFunc);
    assert(init_info.procedure_flags & .IS_C_CALL);
    assert(decompose_info.procedure_flags & .IS_C_CALL);
    assert(move_info.procedure_flags & .IS_C_CALL);
    assert(line_info.procedure_flags & .IS_C_CALL);
    assert(conic_info.procedure_flags & .IS_C_CALL);
    assert(cubic_info.procedure_flags & .IS_C_CALL);

    matrix: FT_Matrix;
    matrix._xx = 17;
    assert(matrix._xx == 17);

    paint: FT_COLR_Paint;
    paint.format = .FT_COLR_PAINTFORMAT_SOLID;
    assert(cast(u32) paint.format == 2);
    paint.u.solid.color.palette_index = 9;
    assert(paint.u.solid.color.palette_index == 9);
    freetype_colr_union_controls();
}

#run freetype_type_controls();

stream_read_calls: s64;

read_font_stream :: (stream: FT_Stream, offset: FT_ULong, buffer: *FT_Byte,
                     count: FT_ULong) -> FT_ULong #c_call #no_context {
    stream_read_calls += 1;
    if offset > stream.size return 0;
    available := stream.size - offset;
    actual := ifx count < available then count else available;
    if buffer {
        bytes := cast(*u8) stream.descriptor.pointer;
        for index: 0..cast(s64) actual-1 buffer[index] = bytes[offset + cast(FT_ULong) index];
    }
    return actual;
}

freetype_stream_controls :: () {
    library: FT_Library;
    assert(FT_Init_FreeType(*library) == 0 && library);
    data := u8.[0, 1, 2, 3, 4, 5, 6, 7];
    stream: FT_StreamRec;
    stream.size = cast(FT_ULong) data.count;
    stream.descriptor.pointer = data.data;
    stream.read = read_font_stream;
    options: FT_Open_Args;
    options.flags = FT_OPEN_STREAM;
    options.stream = *stream;
    face: FT_Face;
    stream_read_calls = 0;
    error := FT_Open_Face(library, *options, 0, *face);
    assert(error != 0 && !face && stream_read_calls > 0);
    assert(FT_Done_FreeType(library) == 0);
}

#run freetype_stream_controls();

Outline_Callback_State :: struct {
    move_calls, line_calls, conic_calls, cubic_calls: s64;
    last_move: FT_Vector;
    last_line: FT_Vector;
    conic_control, conic_target: FT_Vector;
    cubic_control1, cubic_control2, cubic_target: FT_Vector;
}

capture_outline_move :: (to: *FT_Vector, user: *void) -> FT_Error #c_call #no_context {
    state := cast(*Outline_Callback_State) user;
    state.move_calls += 1;
    state.last_move = to.*;
    return 0;
}

capture_outline_line :: (to: *FT_Vector, user: *void) -> FT_Error #c_call #no_context {
    state := cast(*Outline_Callback_State) user;
    state.line_calls += 1;
    state.last_line = to.*;
    return 0;
}

capture_outline_conic :: (
    control: *FT_Vector,
    to: *FT_Vector,
    user: *void,
) -> FT_Error #c_call #no_context {
    state := cast(*Outline_Callback_State) user;
    state.conic_calls += 1;
    state.conic_control = control.*;
    state.conic_target = to.*;
    return 0;
}

capture_outline_cubic :: (
    control1: *FT_Vector,
    control2: *FT_Vector,
    to: *FT_Vector,
    user: *void,
) -> FT_Error #c_call #no_context {
    state := cast(*Outline_Callback_State) user;
    state.cubic_calls += 1;
    state.cubic_control1 = control1.*;
    state.cubic_control2 = control2.*;
    state.cubic_target = to.*;
    return 0;
}

freetype_native_outline_controls :: () {
    points: [10] FT_Vector;
    points[0] = .{x = 3, y = 5};
    points[1] = .{x = 11, y = 13};
    points[2] = .{x = 17, y = 19};
    points[3] = .{x = 23, y = 29};
    points[4] = .{x = 31, y = 37};
    points[5] = .{x = 41, y = 43};
    points[6] = .{x = 47, y = 53};
    points[7] = .{x = 59, y = 61};
    points[8] = .{x = 67, y = 71};
    points[9] = .{x = 73, y = 79};

    tags: [10] FT_Byte;
    tags[0] = CURVE_TAG_ON;
    tags[1] = CURVE_TAG_ON;
    tags[2] = CURVE_TAG_ON;
    tags[3] = CURVE_TAG_ON;
    tags[4] = CURVE_TAG_CONIC;
    tags[5] = CURVE_TAG_ON;
    tags[6] = CURVE_TAG_ON;
    tags[7] = CURVE_TAG_CUBIC;
    tags[8] = CURVE_TAG_CUBIC;
    tags[9] = CURVE_TAG_ON;

    contours: [3] FT_UShort;
    contours[0] = 2;
    contours[1] = 5;
    contours[2] = 9;

    outline: FT_Outline;
    outline.n_contours = 3;
    outline.n_points = 10;
    outline.points = *points[0];
    outline.tags = *tags[0];
    outline.contours = *contours[0];
    outline.flags = 0;

    callbacks: FT_Outline_Funcs;
    callbacks.move_to = capture_outline_move;
    callbacks.line_to = capture_outline_line;
    callbacks.conic_to = capture_outline_conic;
    callbacks.cubic_to = capture_outline_cubic;
    callbacks.shift = 0;
    callbacks.delta = 0;

    state: Outline_Callback_State;
    status := FT_Outline_Decompose(*outline, *callbacks, cast(*void) *state);
    assert(status == 0);
    assert(state.move_calls == 3);
    assert(state.line_calls == 5);
    assert(state.conic_calls == 1);
    assert(state.cubic_calls == 1);
    assert(state.last_move.x == 47 && state.last_move.y == 53);
    assert(state.last_line.x == 47 && state.last_line.y == 53);
    assert(state.conic_control.x == 31 && state.conic_control.y == 37);
    assert(state.conic_target.x == 41 && state.conic_target.y == 43);
    assert(state.cubic_control1.x == 59 && state.cubic_control1.y == 61);
    assert(state.cubic_control2.x == 67 && state.cubic_control2.y == 71);
    assert(state.cubic_target.x == 73 && state.cubic_target.y == 79);
}

main :: () {
    freetype_type_controls();

    kerning: #type (face: FT_Face, left_glyph: FT_UInt, right_glyph: FT_UInt,
                    kern_mode: FT_UInt, akerning: *FT_Vector) -> FT_Error #c_call = FT_Get_Kerning;
    assert(kerning != null);

    library: FT_Library;
    assert(FT_Init_FreeType(*library) == 0);
    assert(library != null);
    freetype_stream_controls();
    freetype_native_outline_controls();
    assert(FT_Done_FreeType(library) == 0);
}
