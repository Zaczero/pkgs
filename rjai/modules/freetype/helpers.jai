#scope_export

FT_LOAD_TARGET_ :: inline (render_mode: FT_Render_Mode) -> s32 {
    return (cast(s32) render_mode & 15) << 16;
}

// SDF is a render mode, not a hinting target.
FT_Load_Target :: enum s32 {
    NORMAL :: #run FT_LOAD_TARGET_(.NORMAL);
    LIGHT  :: #run FT_LOAD_TARGET_(.LIGHT);
    MONO   :: #run FT_LOAD_TARGET_(.MONO);
    LCD    :: #run FT_LOAD_TARGET_(.LCD);
    LCD_V  :: #run FT_LOAD_TARGET_(.LCD_V);
}

FT_LOAD_TARGET_MODE :: inline (x: FT_Int32) -> FT_Render_Mode {
    return cast(FT_Render_Mode) ((x >> 16) & 15);
}

FT_MAKE_TAG :: inline (_x1: u8, _x2: u8, _x3: u8, _x4: u8) -> FT_Tag {
    return (cast(FT_Tag) _x1 << 24) | (cast(FT_Tag) _x2 << 16)
         | (cast(FT_Tag) _x3 << 8) | cast(FT_Tag) _x4;
}

FT_CURVE_TAG :: inline (flag: u8) -> u8 { return flag & 3; }
FT_IS_EMPTY :: inline (list: FT_ListRec) -> bool { return list.head == null; }
FT_BOOL :: inline (x: $T) -> FT_Bool { return ifx x then 1 else 0; }
FT_ERROR_BASE :: inline (x: FT_Error) -> FT_Error { return x & 0xff; }
FT_ERROR_MODULE :: inline (x: FT_Error) -> FT_UInt { return cast(FT_UInt) (x & 0xff00); }
FT_ERR_EQ :: inline (x: FT_Error, e: FT_Err) -> bool {
    return FT_ERROR_BASE(x) == FT_ERROR_BASE(cast(FT_Error) e);
}
FT_ERR_NEQ :: inline (x: FT_Error, e: FT_Err) -> bool {
    return !FT_ERR_EQ(x, e);
}

FT_HAS_HORIZONTAL :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_HORIZONTAL) != 0; }
FT_HAS_VERTICAL :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_VERTICAL) != 0; }
FT_HAS_KERNING :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_KERNING) != 0; }
FT_IS_SCALABLE :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_SCALABLE) != 0; }
FT_IS_SFNT :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_SFNT) != 0; }
FT_IS_FIXED_WIDTH :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_FIXED_WIDTH) != 0; }
FT_HAS_FIXED_SIZES :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_FIXED_SIZES) != 0; }
FT_HAS_FAST_GLYPHS :: inline (face: FT_Face) -> bool { return false; }
FT_HAS_GLYPH_NAMES :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_GLYPH_NAMES) != 0; }
FT_HAS_MULTIPLE_MASTERS :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_MULTIPLE_MASTERS) != 0; }
FT_IS_NAMED_INSTANCE :: inline (face: FT_Face) -> bool { return (face.face_index & 0x7fff0000) != 0; }
FT_IS_VARIATION :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_VARIATION) != 0; }
FT_IS_CID_KEYED :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_CID_KEYED) != 0; }
FT_IS_TRICKY :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_TRICKY) != 0; }
FT_HAS_COLOR :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_COLOR) != 0; }
FT_HAS_SVG :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_SVG) != 0; }
FT_HAS_SBIX :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_SBIX) != 0; }
FT_HAS_SBIX_OVERLAY :: inline (face: FT_Face) -> bool { return (face.face_flags & FT_FACE_FLAG_SBIX_OVERLAY) != 0; }

FT_FACE_DRIVER_NAME :: inline (face: FT_Face) -> *u8 {
    return cast(*u8) (cast(**FT_Module_Class) face.driver).*.module_name;
}
