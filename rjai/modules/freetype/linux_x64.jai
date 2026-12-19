// FreeType 2.14.3 bindings. Regenerate with generate.jai; do not edit.

/**************************************************************************
*
* The size in bytes of the render pool used by the scan-line converter to
* do all of its work.
*/
FT_RENDER_POOL_SIZE :: cast(s64) 16384;

/**************************************************************************
*
* FT_MAX_MODULES
*
*   The maximum number of modules that can be registered in a single
*   FreeType library object.  32~is the default.
*/
FT_MAX_MODULES :: cast(s32) 32;

TT_CONFIG_OPTION_MAX_RUNNABLE_OPCODES :: cast(s64) 1000000;

/**************************************************************************
*
* `T1_MAX_DICT_DEPTH` is the maximum depth of nest dictionaries and arrays
* in the Type~1 stream (see `t1load.c`).  A minimum of~4 is required.
*/
T1_MAX_DICT_DEPTH :: cast(s32) 5;

/**************************************************************************
*
* `T1_MAX_SUBRS_CALLS` details the maximum number of nested sub-routine
* calls during glyph loading.
*/
T1_MAX_SUBRS_CALLS :: cast(s32) 16;

/**************************************************************************
*
* `T1_MAX_CHARSTRING_OPERANDS` is the charstring stack's capacity.  A
* minimum of~16 is required.
*
* The Chinese font 'MingTiEG-Medium' (covering the CNS 11643 character
* set) needs 256.
*/
T1_MAX_CHARSTRINGS_OPERANDS :: cast(s32) 256;

/**************************************************************************
*
* Using `CFF_CONFIG_OPTION_DARKENING_PARAMETER_{X,Y}{1,2,3,4}` it is
* possible to set up the default values of the four control points that
* define the stem darkening behaviour of the (new) CFF engine.  For more
* details please read the documentation of the `darkening-parameters`
* property (file `ftdriver.h`), which allows the control at run-time.
*
* Do **not** undefine these macros!
*/
CFF_CONFIG_OPTION_DARKENING_PARAMETER_X1 :: cast(s32) 500;
CFF_CONFIG_OPTION_DARKENING_PARAMETER_Y1 :: cast(s32) 400;

CFF_CONFIG_OPTION_DARKENING_PARAMETER_X2 :: cast(s32) 1000;
CFF_CONFIG_OPTION_DARKENING_PARAMETER_Y2 :: cast(s32) 275;

CFF_CONFIG_OPTION_DARKENING_PARAMETER_X3 :: cast(s32) 1667;
CFF_CONFIG_OPTION_DARKENING_PARAMETER_Y3 :: cast(s32) 275;

CFF_CONFIG_OPTION_DARKENING_PARAMETER_X4 :: cast(s32) 2333;
CFF_CONFIG_OPTION_DARKENING_PARAMETER_Y4 :: cast(s32) 0;

HAVE_UNISTD_H :: cast(s32) 1;
HAVE_FCNTL_H :: cast(s32) 1;

FT_INT64_ZERO :: cast(s32) 0;

/* these constants are deprecated; use the corresponding `FT_Pixel_Mode` */
/* values instead.                                                       */
ft_pixel_mode_none :: FT_Pixel_Mode_.NONE;
ft_pixel_mode_mono :: FT_Pixel_Mode_.MONO;
ft_pixel_mode_grays :: FT_Pixel_Mode_.GRAY;
ft_pixel_mode_pal2 :: FT_Pixel_Mode_.GRAY2;
ft_pixel_mode_pal4 :: FT_Pixel_Mode_.GRAY4;

/**************************************************************************
*
* @enum:
*   FT_OUTLINE_XXX
*
* @description:
*   A list of bit-field constants used for the flags in an outline's
*   `flags` field.
*
* @values:
*   FT_OUTLINE_NONE ::
*     Value~0 is reserved.
*
*   FT_OUTLINE_OWNER ::
*     If set, this flag indicates that the outline's field arrays (i.e.,
*     `points`, `flags`, and `contours`) are 'owned' by the outline
*     object, and should thus be freed when it is destroyed.
*
*   FT_OUTLINE_EVEN_ODD_FILL ::
*     By default, outlines are filled using the non-zero winding rule.  If
*     set to 1, the outline will be filled using the even-odd fill rule
*     (only works with the smooth rasterizer).
*
*   FT_OUTLINE_REVERSE_FILL ::
*     By default, outside contours of an outline are oriented in
*     clock-wise direction, as defined in the TrueType specification.
*     This flag is set if the outline uses the opposite direction
*     (typically for Type~1 fonts).  This flag is ignored by the scan
*     converter.
*
*   FT_OUTLINE_IGNORE_DROPOUTS ::
*     By default, the scan converter will try to detect drop-outs in an
*     outline and correct the glyph bitmap to ensure consistent shape
*     continuity.  If set, this flag hints the scan-line converter to
*     ignore such cases.  See below for more information.
*
*   FT_OUTLINE_SMART_DROPOUTS ::
*     Select smart dropout control.  If unset, use simple dropout control.
*     Ignored if @FT_OUTLINE_IGNORE_DROPOUTS is set.  See below for more
*     information.
*
*   FT_OUTLINE_INCLUDE_STUBS ::
*     If set, turn pixels on for 'stubs', otherwise exclude them.  Ignored
*     if @FT_OUTLINE_IGNORE_DROPOUTS is set.  See below for more
*     information.
*
*   FT_OUTLINE_OVERLAP ::
*     [Since 2.10.3] This flag indicates that this outline contains
*     overlapping contours and the anti-aliased renderer should perform
*     oversampling to mitigate possible artifacts.  This flag should _not_
*     be set for well designed glyphs without overlaps because it quadruples
*     the rendering time.
*
*   FT_OUTLINE_HIGH_PRECISION ::
*     This flag indicates that the scan-line converter should try to
*     convert this outline to bitmaps with the highest possible quality.
*     It is typically set for small character sizes.  Note that this is
*     only a hint that might be completely ignored by a given
*     scan-converter.
*
*   FT_OUTLINE_SINGLE_PASS ::
*     This flag is set to force a given scan-converter to only use a
*     single pass over the outline to render a bitmap glyph image.
*     Normally, it is set for very large character sizes.  It is only a
*     hint that might be completely ignored by a given scan-converter.
*
* @note:
*   The flags @FT_OUTLINE_IGNORE_DROPOUTS, @FT_OUTLINE_SMART_DROPOUTS, and
*   @FT_OUTLINE_INCLUDE_STUBS are ignored by the smooth rasterizer.
*
*   There exists a second mechanism to pass the drop-out mode to the B/W
*   rasterizer; see the `tags` field in @FT_Outline.
*
*   Please refer to the description of the 'SCANTYPE' instruction in the
*   [OpenType specification](https://learn.microsoft.com/typography/opentype/spec/tt_instructions#scantype)
*   how simple drop-outs, smart drop-outs, and stubs are defined.
*/
FT_OUTLINE_NONE :: cast(s32) 0;
FT_OUTLINE_OWNER :: cast(s32) 1;
FT_OUTLINE_EVEN_ODD_FILL :: cast(s32) 2;
FT_OUTLINE_REVERSE_FILL :: cast(s32) 4;
FT_OUTLINE_IGNORE_DROPOUTS :: cast(s32) 8;
FT_OUTLINE_SMART_DROPOUTS :: cast(s32) 16;
FT_OUTLINE_INCLUDE_STUBS :: cast(s32) 32;
FT_OUTLINE_OVERLAP :: cast(s32) 64;

FT_OUTLINE_HIGH_PRECISION :: cast(s32) 256;
FT_OUTLINE_SINGLE_PASS :: cast(s32) 512;

/* these constants are deprecated; use the corresponding */
/* `FT_OUTLINE_XXX` values instead                       */
ft_outline_none :: FT_OUTLINE_NONE;
ft_outline_owner :: FT_OUTLINE_OWNER;
ft_outline_even_odd_fill :: FT_OUTLINE_EVEN_ODD_FILL;
ft_outline_reverse_fill :: FT_OUTLINE_REVERSE_FILL;
ft_outline_ignore_dropouts :: FT_OUTLINE_IGNORE_DROPOUTS;
ft_outline_high_precision :: FT_OUTLINE_HIGH_PRECISION;
ft_outline_single_pass :: FT_OUTLINE_SINGLE_PASS;

/* see the `tags` field in `FT_Outline` for a description of the values */
FT_CURVE_TAG_ON :: cast(s32) 1;
FT_CURVE_TAG_CONIC :: cast(s32) 0;
FT_CURVE_TAG_CUBIC :: cast(s32) 2;

FT_CURVE_TAG_HAS_SCANMODE :: cast(s32) 4;

/* reserved for TrueType hinter */
FT_CURVE_TAG_TOUCH_X :: cast(s32) 8;

/* reserved for TrueType hinter */
FT_CURVE_TAG_TOUCH_Y :: cast(s32) 16;

FT_CURVE_TAG_TOUCH_BOTH :: cast(s32) 24;

/* these constants are deprecated; use the corresponding */
/* `FT_CURVE_TAG_XXX` values instead                     */
FT_Curve_Tag_On :: FT_CURVE_TAG_ON;
FT_Curve_Tag_Conic :: FT_CURVE_TAG_CONIC;
FT_Curve_Tag_Cubic :: FT_CURVE_TAG_CUBIC;
FT_Curve_Tag_Touch_X :: FT_CURVE_TAG_TOUCH_X;
FT_Curve_Tag_Touch_Y :: FT_CURVE_TAG_TOUCH_Y;

FT_Outline_MoveTo_Func :: FT_Outline_MoveToFunc;

FT_Outline_LineTo_Func :: FT_Outline_LineToFunc;

FT_Outline_ConicTo_Func :: FT_Outline_ConicToFunc;

FT_Outline_CubicTo_Func :: FT_Outline_CubicToFunc;

/* these constants are deprecated; use the corresponding */
/* `FT_Glyph_Format` values instead.                     */
ft_glyph_format_none :: FT_Glyph_Format_.NONE;
ft_glyph_format_composite :: FT_Glyph_Format_.COMPOSITE;
ft_glyph_format_bitmap :: FT_Glyph_Format_.BITMAP;
ft_glyph_format_outline :: FT_Glyph_Format_.OUTLINE;
ft_glyph_format_plotter :: FT_Glyph_Format_.PLOTTER;

FT_Raster_Span_Func :: FT_SpanFunc;

/**************************************************************************
*
* @enum:
*   FT_RASTER_FLAG_XXX
*
* @description:
*   A list of bit flag constants as used in the `flags` field of a
*   @FT_Raster_Params structure.
*
* @values:
*   FT_RASTER_FLAG_DEFAULT ::
*     This value is 0.
*
*   FT_RASTER_FLAG_AA ::
*     This flag is set to indicate that an anti-aliased glyph image should
*     be generated.  Otherwise, it will be monochrome (1-bit).
*
*   FT_RASTER_FLAG_DIRECT ::
*     This flag is set to indicate direct rendering.  In this mode, client
*     applications must provide their own span callback.  This lets them
*     directly draw or compose over an existing bitmap.  If this bit is
*     _not_ set, the target pixmap's buffer _must_ be zeroed before
*     rendering and the output will be clipped to its size.
*
*     Direct rendering is only possible with anti-aliased glyphs.
*
*   FT_RASTER_FLAG_CLIP ::
*     This flag is only used in direct rendering mode.  If set, the output
*     will be clipped to a box specified in the `clip_box` field of the
*     @FT_Raster_Params structure.  Otherwise, the `clip_box` is
*     effectively set to the bounding box and all spans are generated.
*
*   FT_RASTER_FLAG_SDF ::
*     This flag is set to indicate that a signed distance field glyph
*     image should be generated.  This is only used while rendering with
*     the @FT_RENDER_MODE_SDF render mode.
*/
FT_RASTER_FLAG_DEFAULT :: cast(s32) 0;
FT_RASTER_FLAG_AA :: cast(s32) 1;
FT_RASTER_FLAG_DIRECT :: cast(s32) 2;
FT_RASTER_FLAG_CLIP :: cast(s32) 4;
FT_RASTER_FLAG_SDF :: cast(s32) 8;

/* these constants are deprecated; use the corresponding */
/* `FT_RASTER_FLAG_XXX` values instead                   */
ft_raster_flag_default :: FT_RASTER_FLAG_DEFAULT;
ft_raster_flag_aa :: FT_RASTER_FLAG_AA;
ft_raster_flag_direct :: FT_RASTER_FLAG_DIRECT;
ft_raster_flag_clip :: FT_RASTER_FLAG_CLIP;

FT_Raster_New_Func :: FT_Raster_NewFunc;

FT_Raster_Done_Func :: FT_Raster_DoneFunc;

FT_Raster_Reset_Func :: FT_Raster_ResetFunc;

FT_Raster_Set_Mode_Func :: FT_Raster_SetModeFunc;

FT_Raster_Render_Func :: FT_Raster_RenderFunc;

/* these constants are deprecated; use the corresponding `FT_Encoding` */
/* values instead                                                      */
ft_encoding_none :: FT_Encoding_.NONE;
ft_encoding_unicode :: FT_Encoding_.UNICODE;
ft_encoding_symbol :: FT_Encoding_.MS_SYMBOL;
ft_encoding_latin_1 :: FT_Encoding_.ADOBE_LATIN_1;
ft_encoding_latin_2 :: FT_Encoding_.OLD_LATIN_2;
ft_encoding_sjis :: FT_Encoding_.SJIS;
ft_encoding_gb2312 :: FT_Encoding_.PRC;
ft_encoding_big5 :: FT_Encoding_.BIG5;
ft_encoding_wansung :: FT_Encoding_.WANSUNG;
ft_encoding_johab :: FT_Encoding_.JOHAB;

ft_encoding_adobe_standard :: FT_Encoding_.ADOBE_STANDARD;
ft_encoding_adobe_expert :: FT_Encoding_.ADOBE_EXPERT;
ft_encoding_adobe_custom :: FT_Encoding_.ADOBE_CUSTOM;
ft_encoding_apple_roman :: FT_Encoding_.APPLE_ROMAN;

/**************************************************************************
*
* @enum:
*   FT_FACE_FLAG_XXX
*
* @description:
*   A list of bit flags used in the `face_flags` field of the @FT_FaceRec
*   structure.  They inform client applications of properties of the
*   corresponding face.
*
* @values:
*   FT_FACE_FLAG_SCALABLE ::
*     The face contains outline glyphs.  Note that a face can contain
*     bitmap strikes also, i.e., a face can have both this flag and
*     @FT_FACE_FLAG_FIXED_SIZES set.
*
*   FT_FACE_FLAG_FIXED_SIZES ::
*     The face contains bitmap strikes.  See also the `num_fixed_sizes`
*     and `available_sizes` fields of @FT_FaceRec.
*
*   FT_FACE_FLAG_FIXED_WIDTH ::
*     The face contains fixed-width characters (like Courier, Lucida,
*     MonoType, etc.).
*
*   FT_FACE_FLAG_SFNT ::
*     The face uses the SFNT storage scheme.  For now, this means TrueType
*     and OpenType.
*
*   FT_FACE_FLAG_HORIZONTAL ::
*     The face contains horizontal glyph metrics.  This should be set for
*     all common formats.
*
*   FT_FACE_FLAG_VERTICAL ::
*     The face contains vertical glyph metrics.  This is only available in
*     some formats, not all of them.
*
*   FT_FACE_FLAG_KERNING ::
*     The face contains kerning information.  If set, the kerning distance
*     can be retrieved using the function @FT_Get_Kerning.  Otherwise the
*     function always returns the vector (0,0).
*
*     Note that for TrueType fonts only, FreeType supports both the 'kern'
*     table and the basic, pair-wise kerning feature from the 'GPOS' table
*     (with `TT_CONFIG_OPTION_GPOS_KERNING` enabled), though FreeType does
*     not support the more advanced GPOS layout features; use a library
*     like HarfBuzz for those instead.
*
*   FT_FACE_FLAG_FAST_GLYPHS ::
*     THIS FLAG IS DEPRECATED.  DO NOT USE OR TEST IT.
*
*   FT_FACE_FLAG_MULTIPLE_MASTERS ::
*     The face contains multiple masters and is capable of interpolating
*     between them.  Supported formats are Adobe MM, TrueType GX, and
*     OpenType Font Variations.
*
*     See section @multiple_masters for API details.
*
*   FT_FACE_FLAG_GLYPH_NAMES ::
*     The face contains glyph names, which can be retrieved using
*     @FT_Get_Glyph_Name.  Note that some TrueType fonts contain broken
*     glyph name tables.  Use the function @FT_Has_PS_Glyph_Names when
*     needed.
*
*   FT_FACE_FLAG_EXTERNAL_STREAM ::
*     Used internally by FreeType to indicate that a face's stream was
*     provided by the client application and should not be destroyed when
*     @FT_Done_Face is called.  Don't read or test this flag.
*
*   FT_FACE_FLAG_HINTER ::
*     The font driver has a hinting machine of its own.  For example, with
*     TrueType fonts, it makes sense to use data from the SFNT 'gasp'
*     table only if the native TrueType hinting engine (with the bytecode
*     interpreter) is available and active.
*
*   FT_FACE_FLAG_CID_KEYED ::
*     The face is CID-keyed.  In that case, the face is not accessed by
*     glyph indices but by CID values.  For subsetted CID-keyed fonts this
*     has the consequence that not all index values are a valid argument
*     to @FT_Load_Glyph.  Only the CID values for which corresponding
*     glyphs in the subsetted font exist make `FT_Load_Glyph` return
*     successfully; in all other cases you get an
*     `FT_Err_Invalid_Argument` error.
*
*     Note that CID-keyed fonts that are in an SFNT wrapper (that is, all
*     OpenType/CFF fonts) don't have this flag set since the glyphs are
*     accessed in the normal way (using contiguous indices); the
*     'CID-ness' isn't visible to the application.
*
*   FT_FACE_FLAG_TRICKY ::
*     The face is 'tricky', that is, it always needs the font format's
*     native hinting engine to get a reasonable result.  A typical example
*     is the old Chinese font `mingli.ttf` (but not `mingliu.ttc`) that
*     uses TrueType bytecode instructions to move and scale all of its
*     subglyphs.
*
*     It is not possible to auto-hint such fonts using
*     @FT_LOAD_FORCE_AUTOHINT; it will also ignore @FT_LOAD_NO_HINTING.
*     You have to set both @FT_LOAD_NO_HINTING and @FT_LOAD_NO_AUTOHINT to
*     really disable hinting; however, you probably never want this except
*     for demonstration purposes.
*
*     Currently, there are about a dozen TrueType fonts in the list of
*     tricky fonts; they are hard-coded in file `ttobjs.c`.
*
*   FT_FACE_FLAG_COLOR ::
*     [Since 2.5.1] The face has color glyph tables.  See @FT_LOAD_COLOR
*     for more information.
*
*   FT_FACE_FLAG_VARIATION ::
*     [Since 2.9] Set if the current face (or named instance) has been
*     altered with @FT_Set_MM_Design_Coordinates,
*     @FT_Set_Var_Design_Coordinates, @FT_Set_Var_Blend_Coordinates, or
*     @FT_Set_MM_WeightVector to select a non-default instance.
*
*   FT_FACE_FLAG_SVG ::
*     [Since 2.12] The face has an 'SVG~' OpenType table.
*
*   FT_FACE_FLAG_SBIX ::
*     [Since 2.12] The face has an 'sbix' OpenType table *and* outlines.
*     For such fonts, @FT_FACE_FLAG_SCALABLE is not set by default to
*     retain backward compatibility.
*
*   FT_FACE_FLAG_SBIX_OVERLAY ::
*     [Since 2.12] The face has an 'sbix' OpenType table where outlines
*     should be drawn on top of bitmap strikes.
*
*/
FT_FACE_FLAG_SCALABLE :: cast(s64) 1;
FT_FACE_FLAG_FIXED_SIZES :: cast(s64) 2;
FT_FACE_FLAG_FIXED_WIDTH :: cast(s64) 4;
FT_FACE_FLAG_SFNT :: cast(s64) 8;
FT_FACE_FLAG_HORIZONTAL :: cast(s64) 16;
FT_FACE_FLAG_VERTICAL :: cast(s64) 32;
FT_FACE_FLAG_KERNING :: cast(s64) 64;
FT_FACE_FLAG_FAST_GLYPHS :: cast(s64) 128;
FT_FACE_FLAG_MULTIPLE_MASTERS :: cast(s64) 256;
FT_FACE_FLAG_GLYPH_NAMES :: cast(s64) 512;
FT_FACE_FLAG_EXTERNAL_STREAM :: cast(s64) 1024;
FT_FACE_FLAG_HINTER :: cast(s64) 2048;
FT_FACE_FLAG_CID_KEYED :: cast(s64) 4096;
FT_FACE_FLAG_TRICKY :: cast(s64) 8192;
FT_FACE_FLAG_COLOR :: cast(s64) 16384;
FT_FACE_FLAG_VARIATION :: cast(s64) 32768;
FT_FACE_FLAG_SVG :: cast(s64) 65536;
FT_FACE_FLAG_SBIX :: cast(s64) 131072;
FT_FACE_FLAG_SBIX_OVERLAY :: cast(s64) 262144;

/**************************************************************************
*
* @enum:
*   FT_STYLE_FLAG_XXX
*
* @description:
*   A list of bit flags to indicate the style of a given face.  These are
*   used in the `style_flags` field of @FT_FaceRec.
*
* @values:
*   FT_STYLE_FLAG_ITALIC ::
*     The face style is italic or oblique.
*
*   FT_STYLE_FLAG_BOLD ::
*     The face is bold.
*
* @note:
*   The style information as provided by FreeType is very basic.  More
*   details are beyond the scope and should be done on a higher level (for
*   example, by analyzing various fields of the 'OS/2' table in SFNT based
*   fonts).
*/
FT_STYLE_FLAG_ITALIC :: cast(s32) 1;
FT_STYLE_FLAG_BOLD :: cast(s32) 2;

/**************************************************************************
*
* @enum:
*   FT_OPEN_XXX
*
* @description:
*   A list of bit field constants used within the `flags` field of the
*   @FT_Open_Args structure.
*
* @values:
*   FT_OPEN_MEMORY ::
*     This is a memory-based stream.
*
*   FT_OPEN_STREAM ::
*     Copy the stream from the `stream` field.
*
*   FT_OPEN_PATHNAME ::
*     Create a new input stream from a C~path name.
*
*   FT_OPEN_DRIVER ::
*     Use the `driver` field.
*
*   FT_OPEN_PARAMS ::
*     Use the `num_params` and `params` fields.
*
* @note:
*   The `FT_OPEN_MEMORY`, `FT_OPEN_STREAM`, and `FT_OPEN_PATHNAME` flags
*   are mutually exclusive.
*/
FT_OPEN_MEMORY :: cast(s32) 1;
FT_OPEN_STREAM :: cast(s32) 2;
FT_OPEN_PATHNAME :: cast(s32) 4;
FT_OPEN_DRIVER :: cast(s32) 8;
FT_OPEN_PARAMS :: cast(s32) 16;

/* these constants are deprecated; use the corresponding `FT_OPEN_XXX` */
/* values instead                                                      */
ft_open_memory :: FT_OPEN_MEMORY;
ft_open_stream :: FT_OPEN_STREAM;
ft_open_pathname :: FT_OPEN_PATHNAME;
ft_open_driver :: FT_OPEN_DRIVER;
ft_open_params :: FT_OPEN_PARAMS;

/**************************************************************************
*
* @enum:
*   FT_LOAD_XXX
*
* @description:
*   A list of bit field constants for @FT_Load_Glyph to indicate what kind
*   of operations to perform during glyph loading.
*
* @values:
*   FT_LOAD_DEFAULT ::
*     Corresponding to~0, this value is used as the default glyph load
*     operation.  In this case, the following happens:
*
*     1. FreeType looks for a bitmap for the glyph corresponding to the
*     face's current size.  If one is found, the function returns.  The
*     bitmap data can be accessed from the glyph slot (see note below).
*
*     2. If no embedded bitmap is searched for or found, FreeType looks
*     for a scalable outline.  If one is found, it is loaded from the font
*     file, scaled to device pixels, then 'hinted' to the pixel grid in
*     order to optimize it.  The outline data can be accessed from the
*     glyph slot (see note below).
*
*     Note that by default the glyph loader doesn't render outlines into
*     bitmaps.  The following flags are used to modify this default
*     behaviour to more specific and useful cases.
*
*   FT_LOAD_NO_SCALE ::
*     Don't scale the loaded outline glyph but keep it in font units.
*     This flag is also assumed if @FT_Size owned by the face was not
*     properly initialized.
*
*     This flag implies @FT_LOAD_NO_HINTING and @FT_LOAD_NO_BITMAP, and
*     unsets @FT_LOAD_RENDER.
*
*     If the font is 'tricky' (see @FT_FACE_FLAG_TRICKY for more), using
*     `FT_LOAD_NO_SCALE` usually yields meaningless outlines because the
*     subglyphs must be scaled and positioned with hinting instructions.
*     This can be solved by loading the font without `FT_LOAD_NO_SCALE`
*     and setting the character size to `font->units_per_EM`.
*
*   FT_LOAD_NO_HINTING ::
*     Disable hinting.  This generally generates 'blurrier' bitmap glyphs
*     when the glyphs are rendered in any of the anti-aliased modes.  See
*     also the note below.
*
*     This flag is implied by @FT_LOAD_NO_SCALE.
*
*   FT_LOAD_RENDER ::
*     Call @FT_Render_Glyph after the glyph is loaded.  By default, the
*     glyph is rendered in @FT_RENDER_MODE_NORMAL mode.  This can be
*     overridden by @FT_LOAD_TARGET_XXX or @FT_LOAD_MONOCHROME.
*
*     This flag is unset by @FT_LOAD_NO_SCALE.
*
*   FT_LOAD_NO_BITMAP ::
*     Ignore bitmap strikes when loading.  Bitmap-only fonts ignore this
*     flag.
*
*     @FT_LOAD_NO_SCALE always sets this flag.
*
*   FT_LOAD_SBITS_ONLY ::
*     [Since 2.12] This is the opposite of @FT_LOAD_NO_BITMAP, more or
*     less: @FT_Load_Glyph returns `FT_Err_Invalid_Argument` if the face
*     contains a bitmap strike for the given size (or the strike selected
*     by @FT_Select_Size) but there is no glyph in the strike.
*
*     Note that this load flag was part of FreeType since version 2.0.6
*     but previously tagged as internal.
*
*   FT_LOAD_VERTICAL_LAYOUT ::
*     Load the glyph for vertical text layout.  In particular, the
*     `advance` value in the @FT_GlyphSlotRec structure is set to the
*     `vertAdvance` value of the `metrics` field.
*
*     In case @FT_HAS_VERTICAL doesn't return true, you shouldn't use this
*     flag currently.  Reason is that in this case vertical metrics get
*     synthesized, and those values are not always consistent across
*     various font formats.
*
*   FT_LOAD_FORCE_AUTOHINT ::
*     Prefer the auto-hinter over the font's native hinter.  See also the
*     note below.
*
*   FT_LOAD_PEDANTIC ::
*     Make the font driver perform pedantic verifications during glyph
*     loading and hinting.  This is mostly used to detect broken glyphs in
*     fonts.  By default, FreeType tries to handle broken fonts also.
*
*     In particular, errors from the TrueType bytecode engine are not
*     passed to the application if this flag is not set; this might result
*     in partially hinted or distorted glyphs in case a glyph's bytecode
*     is buggy.
*
*   FT_LOAD_NO_RECURSE ::
*     Don't load composite glyphs recursively.  Instead, the font driver
*     fills the `num_subglyph` and `subglyphs` values of the glyph slot;
*     it also sets `glyph->format` to @FT_GLYPH_FORMAT_COMPOSITE.  The
*     description of subglyphs can then be accessed with
*     @FT_Get_SubGlyph_Info.
*
*     Don't use this flag for retrieving metrics information since some
*     font drivers only return rudimentary data.
*
*     This flag implies @FT_LOAD_NO_SCALE and @FT_LOAD_IGNORE_TRANSFORM.
*
*   FT_LOAD_IGNORE_TRANSFORM ::
*     Ignore the transform matrix set by @FT_Set_Transform.
*
*   FT_LOAD_MONOCHROME ::
*     This flag is used with @FT_LOAD_RENDER to indicate that you want to
*     render an outline glyph to a 1-bit monochrome bitmap glyph, with
*     8~pixels packed into each byte of the bitmap data.
*
*     Note that this has no effect on the hinting algorithm used.  You
*     should rather use @FT_LOAD_TARGET_MONO so that the
*     monochrome-optimized hinting algorithm is used.
*
*   FT_LOAD_LINEAR_DESIGN ::
*     Keep `linearHoriAdvance` and `linearVertAdvance` fields of
*     @FT_GlyphSlotRec in font units.  See @FT_GlyphSlotRec for details.
*
*   FT_LOAD_NO_AUTOHINT ::
*     Disable the auto-hinter.  See also the note below.
*
*   FT_LOAD_COLOR ::
*     Load colored glyphs.  FreeType searches in the following order;
*     there are slight differences depending on the font format.
*
*     [Since 2.5] Load embedded color bitmap images (provided
*     @FT_LOAD_NO_BITMAP is not set).  The resulting color bitmaps, if
*     available, have the @FT_PIXEL_MODE_BGRA format, with pre-multiplied
*     color channels.  If the flag is not set and color bitmaps are found,
*     they are converted to 256-level gray bitmaps, using the
*     @FT_PIXEL_MODE_GRAY format.
*
*     [Since 2.12] If the glyph index maps to an entry in the face's
*     'SVG~' table, load the associated SVG document from this table and
*     set the `format` field of @FT_GlyphSlotRec to @FT_GLYPH_FORMAT_SVG
*     ([since 2.13.1] provided @FT_LOAD_NO_SVG is not set).  Note that
*     FreeType itself can't render SVG documents; however, the library
*     provides hooks to seamlessly integrate an external renderer.  See
*     sections @ot_svg_driver and @svg_fonts for more.
*
*     [Since 2.10, experimental] If the glyph index maps to an entry in
*     the face's 'COLR' table with a 'CPAL' palette table (as defined in
*     the OpenType specification), make @FT_Render_Glyph provide a default
*     blending of the color glyph layers associated with the glyph index,
*     using the same bitmap format as embedded color bitmap images.  This
*     is mainly for convenience and works only for glyphs in 'COLR' v0
*     tables.  **There is no rendering support for 'COLR' v1** (with the
*     exception of v1 tables that exclusively use v0 features)!  You need
*     a graphics library like Skia or Cairo to interpret the graphics
*     commands stored in v1 tables.  For full control of color layers use
*     @FT_Get_Color_Glyph_Layer and FreeType's color functions like
*     @FT_Palette_Select instead of setting @FT_LOAD_COLOR for rendering
*     so that the client application can handle blending by itself.
*
*   FT_LOAD_NO_SVG ::
*     [Since 2.13.1] Ignore SVG glyph data when loading.
*
*   FT_LOAD_COMPUTE_METRICS ::
*     [Since 2.6.1] Compute glyph metrics from the glyph data, without the
*     use of bundled metrics tables (for example, the 'hdmx' table in
*     TrueType fonts).  This flag is mainly used by font validating or
*     font editing applications, which need to ignore, verify, or edit
*     those tables.
*
*     Currently, this flag is only implemented for TrueType fonts.
*
*   FT_LOAD_BITMAP_METRICS_ONLY ::
*     [Since 2.7.1] Request loading of the metrics and bitmap image
*     information of a (possibly embedded) bitmap glyph without allocating
*     or copying the bitmap image data itself.  No effect if the target
*     glyph is not a bitmap image.
*
*     This flag unsets @FT_LOAD_RENDER.
*
*   FT_LOAD_CROP_BITMAP ::
*     Ignored.  Deprecated.
*
*   FT_LOAD_IGNORE_GLOBAL_ADVANCE_WIDTH ::
*     Ignored.  Deprecated.
*
* @note:
*   By default, hinting is enabled and the font's native hinter (see
*   @FT_FACE_FLAG_HINTER) is preferred over the auto-hinter.  You can
*   disable hinting by setting @FT_LOAD_NO_HINTING or change the
*   precedence by setting @FT_LOAD_FORCE_AUTOHINT.  You can also set
*   @FT_LOAD_NO_AUTOHINT in case you don't want the auto-hinter to be used
*   at all.
*
*   See the description of @FT_FACE_FLAG_TRICKY for a special exception
*   (affecting only a handful of Asian fonts).
*
*   Besides deciding which hinter to use, you can also decide which
*   hinting algorithm to use.  See @FT_LOAD_TARGET_XXX for details.
*
*   Note that the auto-hinter needs a valid Unicode cmap (either a native
*   one or synthesized by FreeType) for producing correct results.  If a
*   font provides an incorrect mapping (for example, assigning the
*   character code U+005A, LATIN CAPITAL LETTER~Z, to a glyph depicting a
*   mathematical integral sign), the auto-hinter might produce useless
*   results.
*
*/
FT_LOAD_DEFAULT :: cast(s32) 0;
FT_LOAD_NO_SCALE :: cast(s64) 1;
FT_LOAD_NO_HINTING :: cast(s64) 2;
FT_LOAD_RENDER :: cast(s64) 4;
FT_LOAD_NO_BITMAP :: cast(s64) 8;
FT_LOAD_VERTICAL_LAYOUT :: cast(s64) 16;
FT_LOAD_FORCE_AUTOHINT :: cast(s64) 32;
FT_LOAD_CROP_BITMAP :: cast(s64) 64;
FT_LOAD_PEDANTIC :: cast(s64) 128;
FT_LOAD_IGNORE_GLOBAL_ADVANCE_WIDTH :: cast(s64) 512;
FT_LOAD_NO_RECURSE :: cast(s64) 1024;
FT_LOAD_IGNORE_TRANSFORM :: cast(s64) 2048;
FT_LOAD_MONOCHROME :: cast(s64) 4096;
FT_LOAD_LINEAR_DESIGN :: cast(s64) 8192;
FT_LOAD_SBITS_ONLY :: cast(s64) 16384;
FT_LOAD_NO_AUTOHINT :: cast(s64) 32768;

/* Bits 16-19 are used by `FT_LOAD_TARGET_` */
FT_LOAD_COLOR :: cast(s64) 1048576;
FT_LOAD_COMPUTE_METRICS :: cast(s64) 2097152;
FT_LOAD_BITMAP_METRICS_ONLY :: cast(s64) 4194304;
FT_LOAD_NO_SVG :: cast(s64) 16777216;

/* used internally only by certain font drivers */
FT_LOAD_ADVANCE_ONLY :: cast(s64) 256;
FT_LOAD_SVG_ONLY :: cast(s64) 8388608;

/* these constants are deprecated; use the corresponding */
/* `FT_Render_Mode` values instead                       */
ft_render_mode_normal :: FT_Render_Mode_.NORMAL;
ft_render_mode_mono :: FT_Render_Mode_.MONO;

/* these constants are deprecated; use the corresponding */
/* `FT_Kerning_Mode` values instead                      */
ft_kerning_default :: FT_Kerning_Mode_.DEFAULT;
ft_kerning_unfitted :: FT_Kerning_Mode_.UNFITTED;
ft_kerning_unscaled :: FT_Kerning_Mode_.UNSCALED;

/**************************************************************************
*
* @enum:
*   FT_SUBGLYPH_FLAG_XXX
*
* @description:
*   A list of constants describing subglyphs.  Please refer to the 'glyf'
*   table description in the OpenType specification for the meaning of the
*   various flags (which get synthesized for non-OpenType subglyphs).
*
*     https://learn.microsoft.com/typography/opentype/spec/glyf#composite-glyph-description
*
* @values:
*   FT_SUBGLYPH_FLAG_ARGS_ARE_WORDS ::
*   FT_SUBGLYPH_FLAG_ARGS_ARE_XY_VALUES ::
*   FT_SUBGLYPH_FLAG_ROUND_XY_TO_GRID ::
*   FT_SUBGLYPH_FLAG_SCALE ::
*   FT_SUBGLYPH_FLAG_XY_SCALE ::
*   FT_SUBGLYPH_FLAG_2X2 ::
*   FT_SUBGLYPH_FLAG_USE_MY_METRICS ::
*
*/
FT_SUBGLYPH_FLAG_ARGS_ARE_WORDS :: cast(s32) 1;
FT_SUBGLYPH_FLAG_ARGS_ARE_XY_VALUES :: cast(s32) 2;
FT_SUBGLYPH_FLAG_ROUND_XY_TO_GRID :: cast(s32) 4;
FT_SUBGLYPH_FLAG_SCALE :: cast(s32) 8;
FT_SUBGLYPH_FLAG_XY_SCALE :: cast(s32) 64;
FT_SUBGLYPH_FLAG_2X2 :: cast(s32) 128;
FT_SUBGLYPH_FLAG_USE_MY_METRICS :: cast(s32) 512;

/**************************************************************************
*
* @enum:
*   FT_FSTYPE_XXX
*
* @description:
*   A list of bit flags used in the `fsType` field of the OS/2 table in a
*   TrueType or OpenType font and the `FSType` entry in a PostScript font.
*   These bit flags are returned by @FT_Get_FSType_Flags; they inform
*   client applications of embedding and subsetting restrictions
*   associated with a font.
*
*   See
*   https://adobe-type-tools.github.io/font-tech-notes/pdfs/AcrobatDC_FontPolicies.pdf
*   for more details.
*
* @values:
*   FT_FSTYPE_INSTALLABLE_EMBEDDING ::
*     Fonts with no fsType bit set may be embedded and permanently
*     installed on the remote system by an application.
*
*   FT_FSTYPE_RESTRICTED_LICENSE_EMBEDDING ::
*     Fonts that have only this bit set must not be modified, embedded or
*     exchanged in any manner without first obtaining permission of the
*     font software copyright owner.
*
*   FT_FSTYPE_PREVIEW_AND_PRINT_EMBEDDING ::
*     The font may be embedded and temporarily loaded on the remote
*     system.  Documents containing Preview & Print fonts must be opened
*     'read-only'; no edits can be applied to the document.
*
*   FT_FSTYPE_EDITABLE_EMBEDDING ::
*     The font may be embedded but must only be installed temporarily on
*     other systems.  In contrast to Preview & Print fonts, documents
*     containing editable fonts may be opened for reading, editing is
*     permitted, and changes may be saved.
*
*   FT_FSTYPE_NO_SUBSETTING ::
*     The font may not be subsetted prior to embedding.
*
*   FT_FSTYPE_BITMAP_EMBEDDING_ONLY ::
*     Only bitmaps contained in the font may be embedded; no outline data
*     may be embedded.  If there are no bitmaps available in the font,
*     then the font is unembeddable.
*
* @note:
*   The flags are ORed together, thus more than a single value can be
*   returned.
*
*   While the `fsType` flags can indicate that a font may be embedded, a
*   license with the font vendor may be separately required to use the
*   font in this way.
*/
FT_FSTYPE_INSTALLABLE_EMBEDDING :: cast(s32) 0;
FT_FSTYPE_RESTRICTED_LICENSE_EMBEDDING :: cast(s32) 2;
FT_FSTYPE_PREVIEW_AND_PRINT_EMBEDDING :: cast(s32) 4;
FT_FSTYPE_EDITABLE_EMBEDDING :: cast(s32) 8;
FT_FSTYPE_NO_SUBSETTING :: cast(s32) 256;
FT_FSTYPE_BITMAP_EMBEDDING_ONLY :: cast(s32) 512;

/**************************************************************************
*
* @enum:
*   FREETYPE_XXX
*
* @description:
*   These three macros identify the FreeType source code version.  Use
*   @FT_Library_Version to access them at runtime.
*
* @values:
*   FREETYPE_MAJOR ::
*     The major version number.
*   FREETYPE_MINOR ::
*     The minor version number.
*   FREETYPE_PATCH ::
*     The patch level.
*
* @note:
*   The version number of FreeType if built as a dynamic link library with
*   the 'libtool' package is _not_ controlled by these three macros.
*
*/
FREETYPE_MAJOR :: cast(s32) 2;
FREETYPE_MINOR :: cast(s32) 14;
FREETYPE_PATCH :: cast(s32) 3;

/* these constants are deprecated; use the corresponding `FT_Sfnt_Tag` */
/* values instead                                                      */
ft_sfnt_head :: FT_Sfnt_Tag_.HEAD;
ft_sfnt_maxp :: FT_Sfnt_Tag_.MAXP;
ft_sfnt_os2 :: FT_Sfnt_Tag_.OS2;
ft_sfnt_hhea :: FT_Sfnt_Tag_.HHEA;
ft_sfnt_vhea :: FT_Sfnt_Tag_.VHEA;
ft_sfnt_post :: FT_Sfnt_Tag_.POST;
ft_sfnt_pclt :: FT_Sfnt_Tag_.PCLT;

/**************************************************************************
*
* @type:
*   FT_LcdFiveTapFilter
*
* @description:
*   A typedef for passing the five LCD filter weights to
*   @FT_Face_Properties within an @FT_Parameter structure.
*
* @since:
*   2.8
*
*/
FT_LCD_FILTER_FIVE_TAPS :: cast(s32) 5;

/* these constants are deprecated; use the corresponding */
/* `FT_Glyph_BBox_Mode` values instead                   */
ft_glyph_bbox_unscaled :: FT_Glyph_BBox_Mode_.UNSCALED;
ft_glyph_bbox_subpixels :: FT_Glyph_BBox_Mode_.SUBPIXELS;
ft_glyph_bbox_gridfit :: FT_Glyph_BBox_Mode_.GRIDFIT;
ft_glyph_bbox_truncate :: FT_Glyph_BBox_Mode_.TRUNCATE;
ft_glyph_bbox_pixels :: FT_Glyph_BBox_Mode_.PIXELS;

FT_LOAD_TARGET_NORMAL :: cast(FT_Int32) cast(s32) 0;

FT_LOAD_TARGET_LIGHT :: cast(FT_Int32) cast(s32) 65536;

FT_LOAD_TARGET_MONO :: cast(FT_Int32) cast(s32) 131072;

FT_LOAD_TARGET_LCD :: cast(FT_Int32) cast(s32) 196608;

FT_LOAD_TARGET_LCD_V :: cast(FT_Int32) cast(s32) 262144;

FT_PARAM_TAG_IGNORE_TYPOGRAPHIC_FAMILY :: cast(FT_Tag) cast(s32) 1768386662;

FT_PARAM_TAG_IGNORE_PREFERRED_FAMILY :: cast(FT_Tag) cast(s32) 1768386662;

FT_PARAM_TAG_IGNORE_TYPOGRAPHIC_SUBFAMILY :: cast(FT_Tag) cast(s32) 1768386675;

FT_PARAM_TAG_IGNORE_PREFERRED_SUBFAMILY :: cast(FT_Tag) cast(s32) 1768386675;

FT_PARAM_TAG_INCREMENTAL :: cast(FT_Tag) cast(s32) 1768842098;

FT_PARAM_TAG_IGNORE_SBIX :: cast(FT_Tag) cast(s32) 1769169528;

FT_PARAM_TAG_LCD_FILTER_WEIGHTS :: cast(FT_Tag) cast(s32) 1818453094;

FT_PARAM_TAG_RANDOM_SEED :: cast(FT_Tag) cast(s32) 1936024932;

FT_PARAM_TAG_STEM_DARKENING :: cast(FT_Tag) cast(s32) 1684107883;

FT_PARAM_TAG_UNPATENTED_HINTING :: cast(FT_Tag) cast(s32) 1970172001;

FT_OUTLINE_CONTOURS_MAX :: cast(s32) cast(s32) 65535;

FT_OUTLINE_POINTS_MAX :: cast(s32) cast(s32) 65535;

FT_CHAR_BIT :: cast(s32) cast(s32) 8;

FT_USHORT_MAX :: cast(s32) cast(s32) 65535;

FT_INT_MAX :: cast(s32) cast(s32) 2147483647;

FT_INT_MIN :: cast(s32) cast(s32) -2147483648;

FT_UINT_MAX :: cast(u32) cast(u32) 0xffffffff;

FT_LONG_MIN :: cast(s64) cast(s64) (-9223372036854775807 - 1);

FT_LONG_MAX :: cast(s64) cast(u64) 0x7fffffffffffffff;

FT_ULONG_MAX :: cast(u64) cast(u64) 0xffffffffffffffff;

FT_LLONG_MAX :: cast(s64) cast(u64) 0x7fffffffffffffff;

FT_LLONG_MIN :: cast(s64) cast(s64) (-9223372036854775807 - 1);

FT_ULLONG_MAX :: cast(u64) cast(u64) 0xffffffffffffffff;

FT_SIZEOF_INT :: cast(s32) cast(s32) 4;

FT_SIZEOF_LONG :: cast(s32) cast(s32) 8;

FT_SIZEOF_LONG_LONG :: cast(s32) cast(s32) 8;

FT_MODULE_FONT_DRIVER :: cast(s32) cast(s32) 1;

FT_MODULE_RENDERER :: cast(s32) cast(s32) 2;

FT_MODULE_HINTER :: cast(s32) cast(s32) 4;

FT_MODULE_STYLER :: cast(s32) cast(s32) 8;

FT_MODULE_DRIVER_SCALABLE :: cast(s32) cast(s32) 256;

FT_MODULE_DRIVER_NO_OUTLINES :: cast(s32) cast(s32) 512;

FT_MODULE_DRIVER_HAS_HINTER :: cast(s32) cast(s32) 1024;

FT_MODULE_DRIVER_HINTS_LIGHTLY :: cast(s32) cast(s32) 2048;

ft_module_font_driver :: cast(s32) cast(s32) 1;

ft_module_renderer :: cast(s32) cast(s32) 2;

ft_module_hinter :: cast(s32) cast(s32) 4;

ft_module_styler :: cast(s32) cast(s32) 8;

ft_module_driver_scalable :: cast(s32) cast(s32) 256;

ft_module_driver_no_outlines :: cast(s32) cast(s32) 512;

ft_module_driver_has_hinter :: cast(s32) cast(s32) 1024;

ft_module_driver_hints_lightly :: cast(s32) cast(s32) 2048;

FT_DEBUG_HOOK_TRUETYPE :: cast(s32) cast(s32) 0;

T1_MAX_MM_AXIS :: cast(s32) cast(s32) 4;

T1_MAX_MM_DESIGNS :: cast(s32) cast(s32) 16;

T1_MAX_MM_MAP_POINTS :: cast(s32) cast(s32) 20;

FT_VAR_AXIS_FLAG_HIDDEN :: cast(s32) cast(s32) 1;

FT_PALETTE_FOR_LIGHT_BACKGROUND :: cast(s32) cast(s32) 1;

FT_PALETTE_FOR_DARK_BACKGROUND :: cast(s32) cast(s32) 2;

/**************************************************************************
*
* @type:
*   FT_Int16
*
* @description:
*   A typedef for a 16bit signed integer type.
*/
FT_Int16 :: s16;

/**************************************************************************
*
* @type:
*   FT_UInt16
*
* @description:
*   A typedef for a 16bit unsigned integer type.
*/
FT_UInt16 :: u16;

FT_Int32 :: s32;
FT_UInt32 :: u32;

FT_Fast :: s32;
FT_UFast :: u32;

FT_Int64 :: s64;
FT_UInt64 :: u64;

/**************************************************************************
*
* @type:
*   FT_Memory
*
* @description:
*   A handle to a given memory manager object, defined with an
*   @FT_MemoryRec structure.
*
*/
FT_Memory :: *FT_MemoryRec_;

/**************************************************************************
*
* @functype:
*   FT_Alloc_Func
*
* @description:
*   A function used to allocate `size` bytes from `memory`.
*
* @input:
*   memory ::
*     A handle to the source memory manager.
*
*   size ::
*     The size in bytes to allocate.
*
* @return:
*   Address of new memory block.  0~in case of failure.
*
*/
FT_Alloc_Func :: #type (memory: FT_Memory, size: s64) -> *void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Free_Func
*
* @description:
*   A function used to release a given block of memory.
*
* @input:
*   memory ::
*     A handle to the source memory manager.
*
*   block ::
*     The address of the target memory block.
*
*/
FT_Free_Func :: #type (memory: FT_Memory, block: *void) -> void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Realloc_Func
*
* @description:
*   A function used to re-allocate a given block of memory.
*
* @input:
*   memory ::
*     A handle to the source memory manager.
*
*   cur_size ::
*     The block's current size in bytes.
*
*   new_size ::
*     The block's requested new size.
*
*   block ::
*     The block's current address.
*
* @return:
*   New block address.  0~in case of memory shortage.
*
* @note:
*   In case of error, the old block must still be available.
*
*/
FT_Realloc_Func :: #type (memory: FT_Memory, cur_size: s64, new_size: s64, block: *void) -> *void #c_call;

/**************************************************************************
*
* @struct:
*   FT_MemoryRec
*
* @description:
*   A structure used to describe a given memory manager to FreeType~2.
*
* @fields:
*   user ::
*     A generic typeless pointer for user data.
*
*   alloc ::
*     A pointer type to an allocation function.
*
*   free ::
*     A pointer type to an memory freeing function.
*
*   realloc ::
*     A pointer type to a reallocation function.
*
*/
FT_MemoryRec_ :: struct {
    user:    *void;
    alloc:   FT_Alloc_Func;
    free:    FT_Free_Func;
    realloc: FT_Realloc_Func;
}

/**************************************************************************
*
* @type:
*   FT_Stream
*
* @description:
*   A handle to an input stream.
*
* @also:
*   See @FT_StreamRec for the publicly accessible fields of a given stream
*   object.
*
*/
FT_Stream :: *FT_StreamRec_;

/**************************************************************************
*
* @struct:
*   FT_StreamDesc
*
* @description:
*   A union type used to store either a long or a pointer.  This is used
*   to store a file descriptor or a `FILE*` in an input stream.
*
*/
FT_StreamDesc_ :: union {
    value:   s64;
    pointer: *void;
}

FT_StreamDesc :: FT_StreamDesc_;

/**************************************************************************
*
* @functype:
*   FT_Stream_IoFunc
*
* @description:
*   A function used to seek and read data from a given input stream.
*
* @input:
*   stream ::
*     A handle to the source stream.
*
*   offset ::
*     The offset from the start of the stream to seek to.
*
*   buffer ::
*     The address of the read buffer.
*
*   count ::
*     The number of bytes to read from the stream.
*
* @return:
*   If count >~0, return the number of bytes effectively read by the
*   stream (after seeking to `offset`).  If count ==~0, return the status
*   of the seek operation (non-zero indicates an error).
*
*/
FT_Stream_IoFunc :: #type (stream: FT_Stream, offset: u64, buffer: *u8, count: u64) -> u64 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Stream_CloseFunc
*
* @description:
*   A function used to close a given input stream.
*
* @input:
*  stream ::
*    A handle to the target stream.
*
*/
FT_Stream_CloseFunc :: #type (stream: FT_Stream) -> void #c_call;

/**************************************************************************
*
* @struct:
*   FT_StreamRec
*
* @description:
*   A structure used to describe an input stream.
*
* @input:
*   base ::
*     For memory-based streams, this is the address of the first stream
*     byte in memory.  This field should always be set to `NULL` for
*     disk-based streams.
*
*   size ::
*     The stream size in bytes.
*
*     In case of compressed streams where the size is unknown before
*     actually doing the decompression, the value is set to 0x7FFFFFFF.
*     (Note that this size value can occur for normal streams also; it is
*     thus just a hint.)
*
*   pos ::
*     The current position within the stream.
*
*   descriptor ::
*     This field is a union that can hold an integer or a pointer.  It is
*     used by stream implementations to store file descriptors or `FILE*`
*     pointers.
*
*   pathname ::
*     This field is completely ignored by FreeType.  However, it is often
*     useful during debugging to use it to store the stream's filename
*     (where available).
*
*   read ::
*     The stream's input function.
*
*   close ::
*     The stream's close function.
*
*   memory ::
*     The memory manager to use to preload frames.  This is set internally
*     by FreeType and shouldn't be touched by stream implementations.
*
*   cursor ::
*     This field is set and used internally by FreeType when parsing
*     frames.  In particular, the `FT_GET_XXX` macros use this instead of
*     the `pos` field.
*
*   limit ::
*     This field is set and used internally by FreeType when parsing
*     frames.
*
*/
FT_StreamRec_ :: struct {
    base:       *u8;
    size:       u64;
    pos:        u64;

    descriptor: FT_StreamDesc;
    pathname:   FT_StreamDesc;
    read:       FT_Stream_IoFunc;
    close:      FT_Stream_CloseFunc;

    memory:     FT_Memory;
    cursor:     *u8;
    limit:      *u8;
}

FT_StreamRec :: FT_StreamRec_;

/**************************************************************************
*
* @type:
*   FT_Pos
*
* @description:
*   The type FT_Pos is used to store vectorial coordinates.  Depending on
*   the context, these can represent distances in integer font units, or
*   16.16, or 26.6 fixed-point pixel coordinates.
*/
FT_Pos :: s64;

/**************************************************************************
*
* @struct:
*   FT_Vector
*
* @description:
*   A simple structure used to store a 2D vector; coordinates are of the
*   FT_Pos type.
*
* @fields:
*   x ::
*     The horizontal coordinate.
*   y ::
*     The vertical coordinate.
*/
FT_Vector_ :: struct {
    x: FT_Pos;
    y: FT_Pos;
}

FT_Vector :: FT_Vector_;

/**************************************************************************
*
* @struct:
*   FT_BBox
*
* @description:
*   A structure used to hold an outline's bounding box, i.e., the
*   coordinates of its extrema in the horizontal and vertical directions.
*
* @fields:
*   xMin ::
*     The horizontal minimum (left-most).
*
*   yMin ::
*     The vertical minimum (bottom-most).
*
*   xMax ::
*     The horizontal maximum (right-most).
*
*   yMax ::
*     The vertical maximum (top-most).
*
* @note:
*   The bounding box is specified with the coordinates of the lower left
*   and the upper right corner.  In PostScript, those values are often
*   called (llx,lly) and (urx,ury), respectively.
*
*   If `yMin` is negative, this value gives the glyph's descender.
*   Otherwise, the glyph doesn't descend below the baseline.  Similarly,
*   if `ymax` is positive, this value gives the glyph's ascender.
*
*   `xMin` gives the horizontal distance from the glyph's origin to the
*   left edge of the glyph's bounding box.  If `xMin` is negative, the
*   glyph extends to the left of the origin.
*/
FT_BBox_ :: struct {
    xMin: FT_Pos;
    yMin: FT_Pos;
    xMax: FT_Pos;
    yMax: FT_Pos;
}

FT_BBox :: FT_BBox_;

/**************************************************************************
*
* @enum:
*   FT_Pixel_Mode
*
* @description:
*   An enumeration type used to describe the format of pixels in a given
*   bitmap.  Note that additional formats may be added in the future.
*
* @values:
*   FT_PIXEL_MODE_NONE ::
*     Value~0 is reserved.
*
*   FT_PIXEL_MODE_MONO ::
*     A monochrome bitmap, using 1~bit per pixel.  Note that pixels are
*     stored in most-significant order (MSB), which means that the
*     left-most pixel in a byte has value 128.
*
*   FT_PIXEL_MODE_GRAY ::
*     An 8-bit bitmap, generally used to represent anti-aliased glyph
*     images.  Each pixel is stored in one byte.  Note that the number of
*     'gray' levels is stored in the `num_grays` field of the @FT_Bitmap
*     structure (it generally is 256).
*
*   FT_PIXEL_MODE_GRAY2 ::
*     A 2-bit per pixel bitmap, used to represent embedded anti-aliased
*     bitmaps in font files according to the OpenType specification.  We
*     haven't found a single font using this format, however.
*
*   FT_PIXEL_MODE_GRAY4 ::
*     A 4-bit per pixel bitmap, representing embedded anti-aliased bitmaps
*     in font files according to the OpenType specification.  We haven't
*     found a single font using this format, however.
*
*   FT_PIXEL_MODE_LCD ::
*     An 8-bit bitmap, representing RGB or BGR decimated glyph images used
*     for display on LCD displays; the bitmap is three times wider than
*     the original glyph image.  See also @FT_RENDER_MODE_LCD.
*
*   FT_PIXEL_MODE_LCD_V ::
*     An 8-bit bitmap, representing RGB or BGR decimated glyph images used
*     for display on rotated LCD displays; the bitmap is three times
*     taller than the original glyph image.  See also
*     @FT_RENDER_MODE_LCD_V.
*
*   FT_PIXEL_MODE_BGRA ::
*     [Since 2.5] An image with four 8-bit channels per pixel,
*     representing a color image (such as emoticons) with alpha channel.
*     For each pixel, the format is BGRA, which means, the blue channel
*     comes first in memory.  The color channels are pre-multiplied and in
*     the sRGB colorspace.  For example, full red at half-translucent
*     opacity will be represented as '00,00,80,80', not '00,00,FF,80'.
*     See also @FT_LOAD_COLOR.
*/
FT_Pixel_Mode_ :: enum u32 {
    NONE  :: 0;
    MONO  :: 1;
    GRAY  :: 2;
    GRAY2 :: 3;
    GRAY4 :: 4;
    LCD   :: 5;
    LCD_V :: 6;
    BGRA  :: 7;

    MAX   :: 8;

    FT_PIXEL_MODE_NONE  :: NONE;
    FT_PIXEL_MODE_MONO  :: MONO;
    FT_PIXEL_MODE_GRAY  :: GRAY;
    FT_PIXEL_MODE_GRAY2 :: GRAY2;
    FT_PIXEL_MODE_GRAY4 :: GRAY4;
    FT_PIXEL_MODE_LCD   :: LCD;
    FT_PIXEL_MODE_LCD_V :: LCD_V;
    FT_PIXEL_MODE_BGRA  :: BGRA;

    FT_PIXEL_MODE_MAX   :: MAX;
}

FT_Pixel_Mode :: FT_Pixel_Mode_;

/**************************************************************************
*
* @struct:
*   FT_Bitmap
*
* @description:
*   A structure used to describe a bitmap or pixmap to the raster.  Note
*   that we now manage pixmaps of various depths through the `pixel_mode`
*   field.
*
* @fields:
*   rows ::
*     The number of bitmap rows.
*
*   width ::
*     The number of pixels in bitmap row.
*
*   pitch ::
*     The pitch's absolute value is the number of bytes taken by one
*     bitmap row, including padding.  However, the pitch is positive when
*     the bitmap has a 'down' flow, and negative when it has an 'up' flow.
*     In all cases, the pitch is an offset to add to a bitmap pointer in
*     order to go down one row.
*
*     Note that 'padding' means the alignment of a bitmap to a byte
*     border, and FreeType functions normally align to the smallest
*     possible integer value.
*
*     For the B/W rasterizer, `pitch` is always an even number.
*
*     To change the pitch of a bitmap (say, to make it a multiple of 4),
*     use @FT_Bitmap_Convert.  Alternatively, you might use callback
*     functions to directly render to the application's surface; see the
*     file `example2.cpp` in the tutorial for a demonstration.
*
*   buffer ::
*     A typeless pointer to the bitmap buffer.  This value should be
*     aligned on 32-bit boundaries in most cases.
*
*   num_grays ::
*     This field is only used with @FT_PIXEL_MODE_GRAY; it gives the
*     number of gray levels used in the bitmap.
*
*   pixel_mode ::
*     The pixel mode, i.e., how pixel bits are stored.  See @FT_Pixel_Mode
*     for possible values.
*
*   palette_mode ::
*     This field is intended for paletted pixel modes; it indicates how
*     the palette is stored.  Not used currently.
*
*   palette ::
*     A typeless pointer to the bitmap palette; this field is intended for
*     paletted pixel modes.  Not used currently.
*
* @note:
*   `width` and `rows` refer to the *physical* size of the bitmap, not the
*   *logical* one.  For example, if @FT_Pixel_Mode is set to
*   `FT_PIXEL_MODE_LCD`, the logical width is a just a third of the
*   physical one.
*
*   An empty bitmap with a NULL `buffer` is valid, with `rows` and/or
*   `pitch` also set to 0.  Such bitmaps might be produced while rendering
*   empty or degenerate outlines.
*/
FT_Bitmap_ :: struct {
    rows:         u32;
    width:        u32;
    pitch:        s32;
    buffer:       *u8;
    num_grays:    u16;
    pixel_mode:   u8;
    palette_mode: u8;
    palette:      *void;
}

FT_Bitmap :: FT_Bitmap_;

/**************************************************************************
*
* @struct:
*   FT_Outline
*
* @description:
*   This structure is used to describe an outline to the scan-line
*   converter.
*
* @fields:
*   n_contours ::
*     The number of contours in the outline.
*
*   n_points ::
*     The number of points in the outline.
*
*   points ::
*     A pointer to an array of `n_points` @FT_Vector elements, giving the
*     outline's point coordinates.
*
*   tags ::
*     A pointer to an array of `n_points` chars, giving each outline
*     point's type.
*
*     If bit~0 is unset, the point is 'off' the curve, i.e., a Bezier
*     control point, while it is 'on' if set.
*
*     Bit~1 is meaningful for 'off' points only.  If set, it indicates a
*     third-order Bezier arc control point; and a second-order control
*     point if unset.
*
*     If bit~2 is set, bits 5-7 contain the drop-out mode (as defined in
*     the OpenType specification; the value is the same as the argument to
*     the 'SCANTYPE' instruction).
*
*     Bits 3 and~4 are reserved for internal purposes.
*
*   contours ::
*     An array of `n_contours` shorts, giving the end point of each
*     contour within the outline.  For example, the first contour is
*     defined by the points '0' to `contours[0]`, the second one is
*     defined by the points `contours[0]+1` to `contours[1]`, etc.
*
*   flags ::
*     A set of bit flags used to characterize the outline and give hints
*     to the scan-converter and hinter on how to convert/grid-fit it.  See
*     @FT_OUTLINE_XXX.
*
* @note:
*   The B/W rasterizer only checks bit~2 in the `tags` array for the first
*   point of each contour.  The drop-out mode as given with
*   @FT_OUTLINE_IGNORE_DROPOUTS, @FT_OUTLINE_SMART_DROPOUTS, and
*   @FT_OUTLINE_INCLUDE_STUBS in `flags` is then overridden.
*/
FT_Outline_ :: struct {
    n_contours: u16; /* number of contours in glyph        */
    n_points:   u16; /* number of points in the glyph      */

    points:     *FT_Vector; /* the outline's points               */
    tags:       *u8; /* the points flags                   */
    contours:   *u16; /* the contour end points             */

    flags:      s32; /* outline masks                      */

    #scope_module
    _:          [0] u8 #align 8; // Force FT_Outline_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_Outline :: FT_Outline_;

/**************************************************************************
*
* @functype:
*   FT_Outline_MoveToFunc
*
* @description:
*   A function pointer type used to describe the signature of a 'move to'
*   function during outline walking/decomposition.
*
*   A 'move to' is emitted to start a new contour in an outline.
*
* @input:
*   to ::
*     A pointer to the target point of the 'move to'.
*
*   user ::
*     A typeless pointer, which is passed from the caller of the
*     decomposition function.
*
* @return:
*   Error code.  0~means success.
*/
FT_Outline_MoveToFunc :: #type (to: *FT_Vector, user: *void) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Outline_LineToFunc
*
* @description:
*   A function pointer type used to describe the signature of a 'line to'
*   function during outline walking/decomposition.
*
*   A 'line to' is emitted to indicate a segment in the outline.
*
* @input:
*   to ::
*     A pointer to the target point of the 'line to'.
*
*   user ::
*     A typeless pointer, which is passed from the caller of the
*     decomposition function.
*
* @return:
*   Error code.  0~means success.
*/
FT_Outline_LineToFunc :: #type (to: *FT_Vector, user: *void) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Outline_ConicToFunc
*
* @description:
*   A function pointer type used to describe the signature of a 'conic to'
*   function during outline walking or decomposition.
*
*   A 'conic to' is emitted to indicate a second-order Bezier arc in the
*   outline.
*
* @input:
*   control ::
*     An intermediate control point between the last position and the new
*     target in `to`.
*
*   to ::
*     A pointer to the target end point of the conic arc.
*
*   user ::
*     A typeless pointer, which is passed from the caller of the
*     decomposition function.
*
* @return:
*   Error code.  0~means success.
*/
FT_Outline_ConicToFunc :: #type (control: *FT_Vector, to: *FT_Vector, user: *void) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Outline_CubicToFunc
*
* @description:
*   A function pointer type used to describe the signature of a 'cubic to'
*   function during outline walking or decomposition.
*
*   A 'cubic to' is emitted to indicate a third-order Bezier arc.
*
* @input:
*   control1 ::
*     A pointer to the first Bezier control point.
*
*   control2 ::
*     A pointer to the second Bezier control point.
*
*   to ::
*     A pointer to the target end point.
*
*   user ::
*     A typeless pointer, which is passed from the caller of the
*     decomposition function.
*
* @return:
*   Error code.  0~means success.
*/
FT_Outline_CubicToFunc :: #type (control1: *FT_Vector, control2: *FT_Vector, to: *FT_Vector, user: *void) -> s32 #c_call;

/**************************************************************************
*
* @struct:
*   FT_Outline_Funcs
*
* @description:
*   A structure to hold various function pointers used during outline
*   decomposition in order to emit segments, conic, and cubic Beziers.
*
* @fields:
*   move_to ::
*     The 'move to' emitter.
*
*   line_to ::
*     The segment emitter.
*
*   conic_to ::
*     The second-order Bezier arc emitter.
*
*   cubic_to ::
*     The third-order Bezier arc emitter.
*
*   shift ::
*     The shift that is applied to coordinates before they are sent to the
*     emitter.
*
*   delta ::
*     The delta that is applied to coordinates before they are sent to the
*     emitter, but after the shift.
*
* @note:
*   The point coordinates sent to the emitters are the transformed version
*   of the original coordinates (this is important for high accuracy
*   during scan-conversion).  The transformation is simple:
*
*   ```
*     x' = (x << shift) - delta
*     y' = (y << shift) - delta
*   ```
*
*   Set the values of `shift` and `delta` to~0 to get the original point
*   coordinates.
*/
FT_Outline_Funcs_ :: struct {
    move_to:  FT_Outline_MoveToFunc;
    line_to:  FT_Outline_LineToFunc;
    conic_to: FT_Outline_ConicToFunc;
    cubic_to: FT_Outline_CubicToFunc;

    shift:    s32;
    delta:    FT_Pos;
}

FT_Outline_Funcs :: FT_Outline_Funcs_;

/**************************************************************************
*
* @enum:
*   FT_Glyph_Format
*
* @description:
*   An enumeration type used to describe the format of a given glyph
*   image.  Note that this version of FreeType only supports two image
*   formats, even though future font drivers will be able to register
*   their own format.
*
* @values:
*   FT_GLYPH_FORMAT_NONE ::
*     The value~0 is reserved.
*
*   FT_GLYPH_FORMAT_COMPOSITE ::
*     The glyph image is a composite of several other images.  This format
*     is _only_ used with @FT_LOAD_NO_RECURSE, and is used to report
*     compound glyphs (like accented characters).
*
*   FT_GLYPH_FORMAT_BITMAP ::
*     The glyph image is a bitmap, and can be described as an @FT_Bitmap.
*     You generally need to access the `bitmap` field of the
*     @FT_GlyphSlotRec structure to read it.
*
*   FT_GLYPH_FORMAT_OUTLINE ::
*     The glyph image is a vectorial outline made of line segments and
*     Bezier arcs; it can be described as an @FT_Outline; you generally
*     want to access the `outline` field of the @FT_GlyphSlotRec structure
*     to read it.
*
*   FT_GLYPH_FORMAT_PLOTTER ::
*     The glyph image is a vectorial path with no inside and outside
*     contours.  Some Type~1 fonts, like those in the Hershey family,
*     contain glyphs in this format.  These are described as @FT_Outline,
*     but FreeType isn't currently capable of rendering them correctly.
*
*   FT_GLYPH_FORMAT_SVG ::
*     [Since 2.12] The glyph is represented by an SVG document in the
*     'SVG~' table.
*/
FT_Glyph_Format_ :: enum u32 {
    NONE      :: 0;

    COMPOSITE :: 1668246896;
    BITMAP    :: 1651078259;
    OUTLINE   :: 1869968492;
    PLOTTER   :: 1886154612;
    SVG       :: 1398163232;

    FT_GLYPH_FORMAT_NONE      :: NONE;

    FT_GLYPH_FORMAT_COMPOSITE :: COMPOSITE;
    FT_GLYPH_FORMAT_BITMAP    :: BITMAP;
    FT_GLYPH_FORMAT_OUTLINE   :: OUTLINE;
    FT_GLYPH_FORMAT_PLOTTER   :: PLOTTER;
    FT_GLYPH_FORMAT_SVG       :: SVG;
}

FT_Glyph_Format :: FT_Glyph_Format_;

/**************************************************************************
*
* @struct:
*   FT_Span
*
* @description:
*   A structure to model a single span of consecutive pixels when
*   rendering an anti-aliased bitmap.
*
* @fields:
*   x ::
*     The span's horizontal start position.
*
*   len ::
*     The span's length in pixels.
*
*   coverage ::
*     The span color/coverage, ranging from 0 (background) to 255
*     (foreground).
*
* @note:
*   This structure is used by the span drawing callback type named
*   @FT_SpanFunc that takes the y~coordinate of the span as a parameter.
*
*   The anti-aliased rasterizer produces coverage values from 0 to 255,
*   that is, from completely transparent to completely opaque.
*/
FT_Span_ :: struct {
    x:        u16;
    len:      u16;
    coverage: u8;

    #scope_module
    _:        [0] u8 #align 2; // Force FT_Span_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_Span :: FT_Span_;

/**************************************************************************
*
* @functype:
*   FT_SpanFunc
*
* @description:
*   A function used as a call-back by the anti-aliased renderer in order
*   to let client applications draw themselves the pixel spans on each
*   scan line.
*
* @input:
*   y ::
*     The scanline's upward y~coordinate.
*
*   count ::
*     The number of spans to draw on this scanline.
*
*   spans ::
*     A table of `count` spans to draw on the scanline.
*
*   user ::
*     User-supplied data that is passed to the callback.
*
* @note:
*   This callback allows client applications to directly render the spans
*   of the anti-aliased bitmap to any kind of surfaces.
*
*   This can be used to write anti-aliased outlines directly to a given
*   background bitmap using alpha compositing.  It can also be used for
*   oversampling and averaging.
*/
FT_SpanFunc :: #type (y: s32, count: s32, spans: *FT_Span, user: *void) -> void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_BitTest_Func
*
* @description:
*   Deprecated, unimplemented.
*/
FT_Raster_BitTest_Func :: #type (y: s32, x: s32, user: *void) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_BitSet_Func
*
* @description:
*   Deprecated, unimplemented.
*/
FT_Raster_BitSet_Func :: #type (y: s32, x: s32, user: *void) -> void #c_call;

/**************************************************************************
*
* @struct:
*   FT_Raster_Params
*
* @description:
*   A structure to hold the parameters used by a raster's render function,
*   passed as an argument to @FT_Outline_Render.
*
* @fields:
*   target ::
*     The target bitmap.
*
*   source ::
*     A pointer to the source glyph image (e.g., an @FT_Outline).
*
*   flags ::
*     The rendering flags.
*
*   gray_spans ::
*     The gray span drawing callback.
*
*   black_spans ::
*     Unused.
*
*   bit_test ::
*     Unused.
*
*   bit_set ::
*     Unused.
*
*   user ::
*     User-supplied data that is passed to each drawing callback.
*
*   clip_box ::
*     An optional span clipping box expressed in _integer_ pixels
*     (not in 26.6 fixed-point units).
*
* @note:
*   The @FT_RASTER_FLAG_AA bit flag must be set in the `flags` to
*   generate an anti-aliased glyph bitmap, otherwise a monochrome bitmap
*   is generated.  The `target` should have appropriate pixel mode and its
*   dimensions define the clipping region.
*
*   If both @FT_RASTER_FLAG_AA and @FT_RASTER_FLAG_DIRECT bit flags
*   are set in `flags`, the raster calls an @FT_SpanFunc callback
*   `gray_spans` with `user` data as an argument ignoring `target`.  This
*   allows direct composition over a pre-existing user surface to perform
*   the span drawing and composition.  To optionally clip the spans, set
*   the @FT_RASTER_FLAG_CLIP flag and `clip_box`.  The monochrome raster
*   does not support the direct mode.
*
*   The gray-level rasterizer always uses 256 gray levels.  If you want
*   fewer gray levels, you have to use @FT_RASTER_FLAG_DIRECT and reduce
*   the levels in the callback function.
*/
FT_Raster_Params_ :: struct {
    target:      *FT_Bitmap;
    source:      *void;
    flags:       s32;
    gray_spans:  FT_SpanFunc;
    black_spans: FT_SpanFunc; /* unused */
    bit_test:    FT_Raster_BitTest_Func; /* unused */
    bit_set:     FT_Raster_BitSet_Func; /* unused */
    user:        *void;
    clip_box:    FT_BBox;
}

FT_Raster_Params :: FT_Raster_Params_;

FT_RasterRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Raster
*
* @description:
*   An opaque handle (pointer) to a raster object.  Each object can be
*   used independently to convert an outline into a bitmap or pixmap.
*
* @note:
*   In FreeType 2, all rasters are now encapsulated within specific
*   @FT_Renderer modules and only used in their context.
*
*/
FT_Raster :: *FT_RasterRec_;

/**************************************************************************
*
* @functype:
*   FT_Raster_NewFunc
*
* @description:
*   A function used to create a new raster object.
*
* @input:
*   memory ::
*     A handle to the memory allocator.
*
* @output:
*   raster ::
*     A handle to the new raster object.
*
* @return:
*   Error code.  0~means success.
*
* @note:
*   The `memory` parameter is a typeless pointer in order to avoid
*   un-wanted dependencies on the rest of the FreeType code.  In practice,
*   it is an @FT_Memory object, i.e., a handle to the standard FreeType
*   memory allocator.  However, this field can be completely ignored by a
*   given raster implementation.
*/
FT_Raster_NewFunc :: #type (memory: *void, raster: *FT_Raster) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_DoneFunc
*
* @description:
*   A function used to destroy a given raster object.
*
* @input:
*   raster ::
*     A handle to the raster object.
*/
FT_Raster_DoneFunc :: #type (raster: FT_Raster) -> void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_ResetFunc
*
* @description:
*   FreeType used to provide an area of memory called the 'render pool'
*   available to all registered rasterizers.  This was not thread safe,
*   however, and now FreeType never allocates this pool.
*
*   This function is called after a new raster object is created.
*
* @input:
*   raster ::
*     A handle to the new raster object.
*
*   pool_base ::
*     Previously, the address in memory of the render pool.  Set this to
*     `NULL`.
*
*   pool_size ::
*     Previously, the size in bytes of the render pool.  Set this to 0.
*
* @note:
*   Rasterizers should rely on dynamic or stack allocation if they want to
*   (a handle to the memory allocator is passed to the rasterizer
*   constructor).
*/
FT_Raster_ResetFunc :: #type (raster: FT_Raster, pool_base: *u8, pool_size: u64) -> void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_SetModeFunc
*
* @description:
*   This function is a generic facility to change modes or attributes in a
*   given raster.  This can be used for debugging purposes, or simply to
*   allow implementation-specific 'features' in a given raster module.
*
* @input:
*   raster ::
*     A handle to the new raster object.
*
*   mode ::
*     A 4-byte tag used to name the mode or property.
*
*   args ::
*     A pointer to the new mode/property to use.
*/
FT_Raster_SetModeFunc :: #type (raster: FT_Raster, mode: u64, args: *void) -> s32 #c_call;

/**************************************************************************
*
* @functype:
*   FT_Raster_RenderFunc
*
* @description:
*   Invoke a given raster to scan-convert a given glyph image into a
*   target bitmap.
*
* @input:
*   raster ::
*     A handle to the raster object.
*
*   params ::
*     A pointer to an @FT_Raster_Params structure used to store the
*     rendering parameters.
*
* @return:
*   Error code.  0~means success.
*
* @note:
*   The exact format of the source image depends on the raster's glyph
*   format defined in its @FT_Raster_Funcs structure.  It can be an
*   @FT_Outline or anything else in order to support a large array of
*   glyph formats.
*
*   Note also that the render function can fail and return a
*   `FT_Err_Unimplemented_Feature` error code if the raster used does not
*   support direct composition.
*/
FT_Raster_RenderFunc :: #type (raster: FT_Raster, params: *FT_Raster_Params) -> s32 #c_call;

/**************************************************************************
*
* @struct:
*   FT_Raster_Funcs
*
* @description:
*  A structure used to describe a given raster class to the library.
*
* @fields:
*   glyph_format ::
*     The supported glyph format for this raster.
*
*   raster_new ::
*     The raster constructor.
*
*   raster_reset ::
*     Used to reset the render pool within the raster.
*
*   raster_render ::
*     A function to render a glyph into a given bitmap.
*
*   raster_done ::
*     The raster destructor.
*/
FT_Raster_Funcs_ :: struct {
    glyph_format:    FT_Glyph_Format;

    raster_new:      FT_Raster_NewFunc;
    raster_reset:    FT_Raster_ResetFunc;
    raster_set_mode: FT_Raster_SetModeFunc;
    raster_render:   FT_Raster_RenderFunc;
    raster_done:     FT_Raster_DoneFunc;
}

FT_Raster_Funcs :: FT_Raster_Funcs_;

/**************************************************************************
*
* @type:
*   FT_Bool
*
* @description:
*   A typedef of unsigned char, used for simple booleans.  As usual,
*   values 1 and~0 represent true and false, respectively.
*/
FT_Bool :: u8;

/**************************************************************************
*
* @type:
*   FT_FWord
*
* @description:
*   A signed 16-bit integer used to store a distance in original font
*   units.
*/
FT_FWord :: s16;

/**************************************************************************
*
* @type:
*   FT_UFWord
*
* @description:
*   An unsigned 16-bit integer used to store a distance in original font
*   units.
*/
FT_UFWord :: u16;

/**************************************************************************
*
* @type:
*   FT_Char
*
* @description:
*   A simple typedef for the _signed_ char type.
*/
FT_Char :: s8;

/**************************************************************************
*
* @type:
*   FT_Byte
*
* @description:
*   A simple typedef for the _unsigned_ char type.
*/
FT_Byte :: u8;

/**************************************************************************
*
* @type:
*   FT_Bytes
*
* @description:
*   A typedef for constant memory areas.
*/
FT_Bytes :: *FT_Byte;

/**************************************************************************
*
* @type:
*   FT_Tag
*
* @description:
*   A typedef for 32-bit tags (as used in the SFNT format).
*/
FT_Tag :: FT_UInt32;

/**************************************************************************
*
* @type:
*   FT_String
*
* @description:
*   A simple typedef for the char type, usually used for strings.
*/
FT_String :: s8;

/**************************************************************************
*
* @type:
*   FT_Short
*
* @description:
*   A typedef for signed short.
*/
FT_Short :: s16;

/**************************************************************************
*
* @type:
*   FT_UShort
*
* @description:
*   A typedef for unsigned short.
*/
FT_UShort :: u16;

/**************************************************************************
*
* @type:
*   FT_Int
*
* @description:
*   A typedef for the int type.
*/
FT_Int :: s32;

/**************************************************************************
*
* @type:
*   FT_UInt
*
* @description:
*   A typedef for the unsigned int type.
*/
FT_UInt :: u32;

/**************************************************************************
*
* @type:
*   FT_Long
*
* @description:
*   A typedef for signed long.
*/
FT_Long :: s64;

/**************************************************************************
*
* @type:
*   FT_ULong
*
* @description:
*   A typedef for unsigned long.
*/
FT_ULong :: u64;

/**************************************************************************
*
* @type:
*   FT_F2Dot14
*
* @description:
*   A signed 2.14 fixed-point type used for unit vectors.
*/
FT_F2Dot14 :: s16;

/**************************************************************************
*
* @type:
*   FT_F26Dot6
*
* @description:
*   A signed 26.6 fixed-point type used for vectorial pixel coordinates.
*/
FT_F26Dot6 :: s64;

/**************************************************************************
*
* @type:
*   FT_Fixed
*
* @description:
*   This type is used to store 16.16 fixed-point values, like scaling
*   values or matrix coefficients.
*/
FT_Fixed :: s64;

/**************************************************************************
*
* @type:
*   FT_Error
*
* @description:
*   The FreeType error code type.  A value of~0 is always interpreted as a
*   successful operation.
*/
FT_Error :: s32;

/**************************************************************************
*
* @type:
*   FT_Pointer
*
* @description:
*   A simple typedef for a typeless pointer.
*/
FT_Pointer :: *void;

/**************************************************************************
*
* @type:
*   FT_Offset
*
* @description:
*   This is equivalent to the ANSI~C `size_t` type, i.e., the largest
*   _unsigned_ integer type used to express a file size or position, or a
*   memory block size.
*/
FT_Offset :: u64;

/**************************************************************************
*
* @type:
*   FT_PtrDist
*
* @description:
*   This is equivalent to the ANSI~C `ptrdiff_t` type, i.e., the largest
*   _signed_ integer type used to express the distance between two
*   pointers.
*/
FT_PtrDist :: s64;

/**************************************************************************
*
* @struct:
*   FT_UnitVector
*
* @description:
*   A simple structure used to store a 2D vector unit vector.  Uses
*   FT_F2Dot14 types.
*
* @fields:
*   x ::
*     Horizontal coordinate.
*
*   y ::
*     Vertical coordinate.
*/
FT_UnitVector_ :: struct {
    x: FT_F2Dot14;
    y: FT_F2Dot14;
}

FT_UnitVector :: FT_UnitVector_;

/**************************************************************************
*
* @struct:
*   FT_Matrix
*
* @description:
*   A simple structure used to store a 2x2 matrix.  Coefficients are in
*   16.16 fixed-point format.  The computation performed is:
*
*   ```
*     x' = x*xx + y*xy
*     y' = x*yx + y*yy
*   ```
*
* @fields:
*   xx ::
*     Matrix coefficient.
*
*   xy ::
*     Matrix coefficient.
*
*   yx ::
*     Matrix coefficient.
*
*   yy ::
*     Matrix coefficient.
*/
FT_Matrix_ :: struct {
    _xx: FT_Fixed;
    xy:  FT_Fixed;
    yx:  FT_Fixed;
    yy:  FT_Fixed;
}

FT_Matrix :: FT_Matrix_;

/**************************************************************************
*
* @struct:
*   FT_Data
*
* @description:
*   Read-only binary data represented as a pointer and a length.
*
* @fields:
*   pointer ::
*     The data.
*
*   length ::
*     The length of the data in bytes.
*/
FT_Data_ :: struct {
    pointer: *FT_Byte;
    length:  FT_UInt;

    #scope_module
    _:       [0] u8 #align 8; // Force FT_Data_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_Data :: FT_Data_;

/**************************************************************************
*
* @functype:
*   FT_Generic_Finalizer
*
* @description:
*   Describe a function used to destroy the 'client' data of any FreeType
*   object.  See the description of the @FT_Generic type for details of
*   usage.
*
* @input:
*   The address of the FreeType object that is under finalization.  Its
*   client data is accessed through its `generic` field.
*/
FT_Generic_Finalizer :: #type (object: *void) -> void #c_call;

/**************************************************************************
*
* @struct:
*   FT_Generic
*
* @description:
*   Client applications often need to associate their own data to a
*   variety of FreeType core objects.  For example, a text layout API
*   might want to associate a glyph cache to a given size object.
*
*   Some FreeType object contains a `generic` field, of type `FT_Generic`,
*   which usage is left to client applications and font servers.
*
*   It can be used to store a pointer to client-specific data, as well as
*   the address of a 'finalizer' function, which will be called by
*   FreeType when the object is destroyed (for example, the previous
*   client example would put the address of the glyph cache destructor in
*   the `finalizer` field).
*
* @fields:
*   data ::
*     A typeless pointer to any client-specified data. This field is
*     completely ignored by the FreeType library.
*
*   finalizer ::
*     A pointer to a 'generic finalizer' function, which will be called
*     when the object is destroyed.  If this field is set to `NULL`, no
*     code will be called.
*/
FT_Generic_ :: struct {
    data:      *void;
    finalizer: FT_Generic_Finalizer;
}

FT_Generic :: FT_Generic_;

/**************************************************************************
*
* @type:
*   FT_ListNode
*
* @description:
*    Many elements and objects in FreeType are listed through an @FT_List
*    record (see @FT_ListRec).  As its name suggests, an FT_ListNode is a
*    handle to a single list element.
*/
FT_ListNode :: *FT_ListNodeRec_;

/**************************************************************************
*
* @type:
*   FT_List
*
* @description:
*   A handle to a list record (see @FT_ListRec).
*/
FT_List :: *FT_ListRec_;

/**************************************************************************
*
* @struct:
*   FT_ListNodeRec
*
* @description:
*   A structure used to hold a single list element.
*
* @fields:
*   prev ::
*     The previous element in the list.  `NULL` if first.
*
*   next ::
*     The next element in the list.  `NULL` if last.
*
*   data ::
*     A typeless pointer to the listed object.
*/
FT_ListNodeRec_ :: struct {
    prev: FT_ListNode;
    next: FT_ListNode;
    data: *void;
}

FT_ListNodeRec :: FT_ListNodeRec_;

/**************************************************************************
*
* @struct:
*   FT_ListRec
*
* @description:
*   A structure used to hold a simple doubly-linked list.  These are used
*   in many parts of FreeType.
*
* @fields:
*   head ::
*     The head (first element) of doubly-linked list.
*
*   tail ::
*     The tail (last element) of doubly-linked list.
*/
FT_ListRec_ :: struct {
    head: FT_ListNode;
    tail: FT_ListNode;
}

FT_ListRec :: FT_ListRec_;

FT_Mod_Err :: enum u32 {
    Base     :: 0;
    Autofit  :: 0;
    BDF      :: 0;
    Bzip2    :: 0;
    Cache    :: 0;
    CFF      :: 0;
    CID      :: 0;
    Gzip     :: 0;
    LZW      :: 0;
    OTvalid  :: 0;
    PCF      :: 0;
    PFR      :: 0;
    PSaux    :: 0;
    PShinter :: 0;
    PSnames  :: 0;
    Raster   :: 0;
    SFNT     :: 0;
    Smooth   :: 0;
    TrueType :: 0;
    Type1    :: 0;
    Type42   :: 0;
    Winfonts :: 0;
    GXvalid  :: 0;
    Sdf      :: 0;

    Max      :: 1;

    FT_Mod_Err_Base     :: Base;
    FT_Mod_Err_Autofit  :: Autofit;
    FT_Mod_Err_BDF      :: BDF;
    FT_Mod_Err_Bzip2    :: Bzip2;
    FT_Mod_Err_Cache    :: Cache;
    FT_Mod_Err_CFF      :: CFF;
    FT_Mod_Err_CID      :: CID;
    FT_Mod_Err_Gzip     :: Gzip;
    FT_Mod_Err_LZW      :: LZW;
    FT_Mod_Err_OTvalid  :: OTvalid;
    FT_Mod_Err_PCF      :: PCF;
    FT_Mod_Err_PFR      :: PFR;
    FT_Mod_Err_PSaux    :: PSaux;
    FT_Mod_Err_PShinter :: PShinter;
    FT_Mod_Err_PSnames  :: PSnames;
    FT_Mod_Err_Raster   :: Raster;
    FT_Mod_Err_SFNT     :: SFNT;
    FT_Mod_Err_Smooth   :: Smooth;
    FT_Mod_Err_TrueType :: TrueType;
    FT_Mod_Err_Type1    :: Type1;
    FT_Mod_Err_Type42   :: Type42;
    FT_Mod_Err_Winfonts :: Winfonts;
    FT_Mod_Err_GXvalid  :: GXvalid;
    FT_Mod_Err_Sdf      :: Sdf;

    FT_Mod_Err_Max      :: Max;
}

FT_Err :: enum u32 {
    Ok                            :: 0;

    Cannot_Open_Resource          :: 1;

    Unknown_File_Format           :: 2;

    Invalid_File_Format           :: 3;

    Invalid_Version               :: 4;

    Lower_Module_Version          :: 5;

    Invalid_Argument              :: 6;

    Unimplemented_Feature         :: 7;

    Invalid_Table                 :: 8;

    Invalid_Offset                :: 9;

    Array_Too_Large               :: 10;

    Missing_Module                :: 11;

    Missing_Property              :: 12;

    Invalid_Glyph_Index           :: 16;

    Invalid_Character_Code        :: 17;

    Invalid_Glyph_Format          :: 18;

    Cannot_Render_Glyph           :: 19;

    Invalid_Outline               :: 20;

    Invalid_Composite             :: 21;

    Too_Many_Hints                :: 22;

    Invalid_Pixel_Size            :: 23;

    Invalid_SVG_Document          :: 24;

    Invalid_Handle                :: 32;

    Invalid_Library_Handle        :: 33;

    Invalid_Driver_Handle         :: 34;

    Invalid_Face_Handle           :: 35;

    Invalid_Size_Handle           :: 36;

    Invalid_Slot_Handle           :: 37;

    Invalid_CharMap_Handle        :: 38;

    Invalid_Cache_Handle          :: 39;

    Invalid_Stream_Handle         :: 40;

    Too_Many_Drivers              :: 48;

    Too_Many_Extensions           :: 49;

    Out_Of_Memory                 :: 64;

    Unlisted_Object               :: 65;

    Cannot_Open_Stream            :: 81;

    Invalid_Stream_Seek           :: 82;

    Invalid_Stream_Skip           :: 83;

    Invalid_Stream_Read           :: 84;

    Invalid_Stream_Operation      :: 85;

    Invalid_Frame_Operation       :: 86;

    Nested_Frame_Access           :: 87;

    Invalid_Frame_Read            :: 88;

    Raster_Uninitialized          :: 96;

    Raster_Corrupted              :: 97;

    Raster_Overflow               :: 98;

    Raster_Negative_Height        :: 99;

    Too_Many_Caches               :: 112;

    Invalid_Opcode                :: 128;

    Too_Few_Arguments             :: 129;

    Stack_Overflow                :: 130;

    Code_Overflow                 :: 131;

    Bad_Argument                  :: 132;

    Divide_By_Zero                :: 133;

    Invalid_Reference             :: 134;

    Debug_OpCode                  :: 135;

    ENDF_In_Exec_Stream           :: 136;

    Nested_DEFS                   :: 137;

    Invalid_CodeRange             :: 138;

    Execution_Too_Long            :: 139;

    Too_Many_Function_Defs        :: 140;

    Too_Many_Instruction_Defs     :: 141;

    Table_Missing                 :: 142;

    Horiz_Header_Missing          :: 143;

    Locations_Missing             :: 144;

    Name_Table_Missing            :: 145;

    CMap_Table_Missing            :: 146;

    Hmtx_Table_Missing            :: 147;

    Post_Table_Missing            :: 148;

    Invalid_Horiz_Metrics         :: 149;

    Invalid_CharMap_Format        :: 150;

    Invalid_PPem                  :: 151;

    Invalid_Vert_Metrics          :: 152;

    Could_Not_Find_Context        :: 153;

    Invalid_Post_Table_Format     :: 154;

    Invalid_Post_Table            :: 155;

    DEF_In_Glyf_Bytecode          :: 156;

    Missing_Bitmap                :: 157;

    Missing_SVG_Hooks             :: 158;

    Syntax_Error                  :: 160;

    Stack_Underflow               :: 161;

    Ignore                        :: 162;

    No_Unicode_Glyph_Name         :: 163;

    Glyph_Too_Big                 :: 164;

    Missing_Startfont_Field       :: 176;

    Missing_Font_Field            :: 177;

    Missing_Size_Field            :: 178;

    Missing_Fontboundingbox_Field :: 179;

    Missing_Chars_Field           :: 180;

    Missing_Startchar_Field       :: 181;

    Missing_Encoding_Field        :: 182;

    Missing_Bbx_Field             :: 183;

    Bbx_Too_Big                   :: 184;

    Corrupted_Font_Header         :: 185;

    Corrupted_Font_Glyphs         :: 186;
    Max                           :: 187;

    FT_Err_Ok                            :: Ok;

    FT_Err_Cannot_Open_Resource          :: Cannot_Open_Resource;

    FT_Err_Unknown_File_Format           :: Unknown_File_Format;

    FT_Err_Invalid_File_Format           :: Invalid_File_Format;

    FT_Err_Invalid_Version               :: Invalid_Version;

    FT_Err_Lower_Module_Version          :: Lower_Module_Version;

    FT_Err_Invalid_Argument              :: Invalid_Argument;

    FT_Err_Unimplemented_Feature         :: Unimplemented_Feature;

    FT_Err_Invalid_Table                 :: Invalid_Table;

    FT_Err_Invalid_Offset                :: Invalid_Offset;

    FT_Err_Array_Too_Large               :: Array_Too_Large;

    FT_Err_Missing_Module                :: Missing_Module;

    FT_Err_Missing_Property              :: Missing_Property;

    FT_Err_Invalid_Glyph_Index           :: Invalid_Glyph_Index;

    FT_Err_Invalid_Character_Code        :: Invalid_Character_Code;

    FT_Err_Invalid_Glyph_Format          :: Invalid_Glyph_Format;

    FT_Err_Cannot_Render_Glyph           :: Cannot_Render_Glyph;

    FT_Err_Invalid_Outline               :: Invalid_Outline;

    FT_Err_Invalid_Composite             :: Invalid_Composite;

    FT_Err_Too_Many_Hints                :: Too_Many_Hints;

    FT_Err_Invalid_Pixel_Size            :: Invalid_Pixel_Size;

    FT_Err_Invalid_SVG_Document          :: Invalid_SVG_Document;

    FT_Err_Invalid_Handle                :: Invalid_Handle;

    FT_Err_Invalid_Library_Handle        :: Invalid_Library_Handle;

    FT_Err_Invalid_Driver_Handle         :: Invalid_Driver_Handle;

    FT_Err_Invalid_Face_Handle           :: Invalid_Face_Handle;

    FT_Err_Invalid_Size_Handle           :: Invalid_Size_Handle;

    FT_Err_Invalid_Slot_Handle           :: Invalid_Slot_Handle;

    FT_Err_Invalid_CharMap_Handle        :: Invalid_CharMap_Handle;

    FT_Err_Invalid_Cache_Handle          :: Invalid_Cache_Handle;

    FT_Err_Invalid_Stream_Handle         :: Invalid_Stream_Handle;

    FT_Err_Too_Many_Drivers              :: Too_Many_Drivers;

    FT_Err_Too_Many_Extensions           :: Too_Many_Extensions;

    FT_Err_Out_Of_Memory                 :: Out_Of_Memory;

    FT_Err_Unlisted_Object               :: Unlisted_Object;

    FT_Err_Cannot_Open_Stream            :: Cannot_Open_Stream;

    FT_Err_Invalid_Stream_Seek           :: Invalid_Stream_Seek;

    FT_Err_Invalid_Stream_Skip           :: Invalid_Stream_Skip;

    FT_Err_Invalid_Stream_Read           :: Invalid_Stream_Read;

    FT_Err_Invalid_Stream_Operation      :: Invalid_Stream_Operation;

    FT_Err_Invalid_Frame_Operation       :: Invalid_Frame_Operation;

    FT_Err_Nested_Frame_Access           :: Nested_Frame_Access;

    FT_Err_Invalid_Frame_Read            :: Invalid_Frame_Read;

    FT_Err_Raster_Uninitialized          :: Raster_Uninitialized;

    FT_Err_Raster_Corrupted              :: Raster_Corrupted;

    FT_Err_Raster_Overflow               :: Raster_Overflow;

    FT_Err_Raster_Negative_Height        :: Raster_Negative_Height;

    FT_Err_Too_Many_Caches               :: Too_Many_Caches;

    FT_Err_Invalid_Opcode                :: Invalid_Opcode;

    FT_Err_Too_Few_Arguments             :: Too_Few_Arguments;

    FT_Err_Stack_Overflow                :: Stack_Overflow;

    FT_Err_Code_Overflow                 :: Code_Overflow;

    FT_Err_Bad_Argument                  :: Bad_Argument;

    FT_Err_Divide_By_Zero                :: Divide_By_Zero;

    FT_Err_Invalid_Reference             :: Invalid_Reference;

    FT_Err_Debug_OpCode                  :: Debug_OpCode;

    FT_Err_ENDF_In_Exec_Stream           :: ENDF_In_Exec_Stream;

    FT_Err_Nested_DEFS                   :: Nested_DEFS;

    FT_Err_Invalid_CodeRange             :: Invalid_CodeRange;

    FT_Err_Execution_Too_Long            :: Execution_Too_Long;

    FT_Err_Too_Many_Function_Defs        :: Too_Many_Function_Defs;

    FT_Err_Too_Many_Instruction_Defs     :: Too_Many_Instruction_Defs;

    FT_Err_Table_Missing                 :: Table_Missing;

    FT_Err_Horiz_Header_Missing          :: Horiz_Header_Missing;

    FT_Err_Locations_Missing             :: Locations_Missing;

    FT_Err_Name_Table_Missing            :: Name_Table_Missing;

    FT_Err_CMap_Table_Missing            :: CMap_Table_Missing;

    FT_Err_Hmtx_Table_Missing            :: Hmtx_Table_Missing;

    FT_Err_Post_Table_Missing            :: Post_Table_Missing;

    FT_Err_Invalid_Horiz_Metrics         :: Invalid_Horiz_Metrics;

    FT_Err_Invalid_CharMap_Format        :: Invalid_CharMap_Format;

    FT_Err_Invalid_PPem                  :: Invalid_PPem;

    FT_Err_Invalid_Vert_Metrics          :: Invalid_Vert_Metrics;

    FT_Err_Could_Not_Find_Context        :: Could_Not_Find_Context;

    FT_Err_Invalid_Post_Table_Format     :: Invalid_Post_Table_Format;

    FT_Err_Invalid_Post_Table            :: Invalid_Post_Table;

    FT_Err_DEF_In_Glyf_Bytecode          :: DEF_In_Glyf_Bytecode;

    FT_Err_Missing_Bitmap                :: Missing_Bitmap;

    FT_Err_Missing_SVG_Hooks             :: Missing_SVG_Hooks;

    FT_Err_Syntax_Error                  :: Syntax_Error;

    FT_Err_Stack_Underflow               :: Stack_Underflow;

    FT_Err_Ignore                        :: Ignore;

    FT_Err_No_Unicode_Glyph_Name         :: No_Unicode_Glyph_Name;

    FT_Err_Glyph_Too_Big                 :: Glyph_Too_Big;

    FT_Err_Missing_Startfont_Field       :: Missing_Startfont_Field;

    FT_Err_Missing_Font_Field            :: Missing_Font_Field;

    FT_Err_Missing_Size_Field            :: Missing_Size_Field;

    FT_Err_Missing_Fontboundingbox_Field :: Missing_Fontboundingbox_Field;

    FT_Err_Missing_Chars_Field           :: Missing_Chars_Field;

    FT_Err_Missing_Startchar_Field       :: Missing_Startchar_Field;

    FT_Err_Missing_Encoding_Field        :: Missing_Encoding_Field;

    FT_Err_Missing_Bbx_Field             :: Missing_Bbx_Field;

    FT_Err_Bbx_Too_Big                   :: Bbx_Too_Big;

    FT_Err_Corrupted_Font_Header         :: Corrupted_Font_Header;

    FT_Err_Corrupted_Font_Glyphs         :: Corrupted_Font_Glyphs;
    FT_Err_Max                           :: Max;
}

/**************************************************************************
*
* @function:
*   FT_Error_String
*
* @description:
*   Retrieve the description of a valid FreeType error code.
*
* @input:
*   error_code ::
*     A valid FreeType error code.
*
* @return:
*   A C~string or `NULL`, if any error occurred.
*
* @note:
*   FreeType has to be compiled with `FT_CONFIG_OPTION_ERROR_STRINGS` or
*   `FT_DEBUG_LEVEL_ERROR` to get meaningful descriptions.
*   'error_string' will be `NULL` otherwise.
*
*   Module identification will be ignored:
*
*   ```c
*     strcmp( FT_Error_String(  FT_Err_Unknown_File_Format ),
*             FT_Error_String( BDF_Err_Unknown_File_Format ) ) == 0;
*   ```
*/
FT_Error_String :: (error_code: FT_Error) -> *s8 #foreign freetype;

/**************************************************************************
*
* @struct:
*   FT_Glyph_Metrics
*
* @description:
*   A structure to model the metrics of a single glyph.  The values are
*   expressed in 26.6 fractional pixel format; if the flag
*   @FT_LOAD_NO_SCALE has been used while loading the glyph, values are
*   expressed in font units instead.
*
* @fields:
*   width ::
*     The glyph's width.
*
*   height ::
*     The glyph's height.
*
*   horiBearingX ::
*     Left side bearing for horizontal layout.
*
*   horiBearingY ::
*     Top side bearing for horizontal layout.
*
*   horiAdvance ::
*     Advance width for horizontal layout.
*
*   vertBearingX ::
*     Left side bearing for vertical layout.
*
*   vertBearingY ::
*     Top side bearing for vertical layout.  Larger positive values mean
*     further below the vertical glyph origin.
*
*   vertAdvance ::
*     Advance height for vertical layout.  Positive values mean the glyph
*     has a positive advance downward.
*
* @note:
*   If not disabled with @FT_LOAD_NO_HINTING, the values represent
*   dimensions of the hinted glyph (in case hinting is applicable).
*
*   Stroking a glyph with an outside border does not increase
*   `horiAdvance` or `vertAdvance`; you have to manually adjust these
*   values to account for the added width and height.
*
*   FreeType doesn't use the 'VORG' table data for CFF fonts because it
*   doesn't have an interface to quickly retrieve the glyph height.  The
*   y~coordinate of the vertical origin can be simply computed as
*   `vertBearingY + height` after loading a glyph.
*/
FT_Glyph_Metrics_ :: struct {
    width:        FT_Pos;
    height:       FT_Pos;

    horiBearingX: FT_Pos;
    horiBearingY: FT_Pos;
    horiAdvance:  FT_Pos;

    vertBearingX: FT_Pos;
    vertBearingY: FT_Pos;
    vertAdvance:  FT_Pos;
}

FT_Glyph_Metrics :: FT_Glyph_Metrics_;

/**************************************************************************
*
* @struct:
*   FT_Bitmap_Size
*
* @description:
*   This structure models the metrics of a bitmap strike (i.e., a set of
*   glyphs for a given point size and resolution) in a bitmap font.  It is
*   used for the `available_sizes` field of @FT_Face.
*
* @fields:
*   height ::
*     The vertical distance, in pixels, between two consecutive baselines.
*     It is always positive.
*
*   width ::
*     The average width, in pixels, of all glyphs in the strike.
*
*   size ::
*     The nominal size of the strike in 26.6 fractional points.  This
*     field is not very useful.
*
*   x_ppem ::
*     The horizontal ppem (nominal width) in 26.6 fractional pixels.
*
*   y_ppem ::
*     The vertical ppem (nominal height) in 26.6 fractional pixels.
*
* @note:
*   Windows FNT:
*     The nominal size given in a FNT font is not reliable.  If the driver
*     finds it incorrect, it sets `size` to some calculated values, and
*     `x_ppem` and `y_ppem` to the pixel width and height given in the
*     font, respectively.
*
*   TrueType embedded bitmaps:
*     `size`, `width`, and `height` values are not contained in the bitmap
*     strike itself.  They are computed from the global font parameters.
*/
FT_Bitmap_Size_ :: struct {
    height: FT_Short;
    width:  FT_Short;

    size:   FT_Pos;

    x_ppem: FT_Pos;
    y_ppem: FT_Pos;
}

FT_Bitmap_Size :: FT_Bitmap_Size_;

FT_LibraryRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Library
*
* @description:
*   A handle to a FreeType library instance.  Each 'library' is completely
*   independent from the others; it is the 'root' of a set of objects like
*   fonts, faces, sizes, etc.
*
*   It also embeds a memory manager (see @FT_Memory), as well as a
*   scan-line converter object (see @FT_Raster).
*
*   [Since 2.5.6] In multi-threaded applications it is easiest to use one
*   `FT_Library` object per thread.  In case this is too cumbersome, a
*   single `FT_Library` object across threads is possible also, as long as
*   a mutex lock is used around @FT_New_Face and @FT_Done_Face.
*
* @note:
*   Library objects are normally created by @FT_Init_FreeType, and
*   destroyed with @FT_Done_FreeType.  If you need reference-counting
*   (cf. @FT_Reference_Library), use @FT_New_Library and @FT_Done_Library.
*/
FT_Library :: *FT_LibraryRec_;

FT_ModuleRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Module
*
* @description:
*   A handle to a given FreeType module object.  A module can be a font
*   driver, a renderer, or anything else that provides services to the
*   former.
*/
FT_Module :: *FT_ModuleRec_;

FT_DriverRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Driver
*
* @description:
*   A handle to a given FreeType font driver object.  A font driver is a
*   module capable of creating faces from font files.
*/
FT_Driver :: *FT_DriverRec_;

FT_RendererRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Renderer
*
* @description:
*   A handle to a given FreeType renderer.  A renderer is a module in
*   charge of converting a glyph's outline image to a bitmap.  It supports
*   a single glyph image format, and one or more target surface depths.
*/
FT_Renderer :: *FT_RendererRec_;

/**************************************************************************
*
* @type:
*   FT_Face
*
* @description:
*   A handle to a typographic face object.  A face object models a given
*   typeface, in a given style.
*
* @note:
*   A face object also owns a single @FT_GlyphSlot object, as well as one
*   or more @FT_Size objects.
*
*   Use @FT_New_Face or @FT_Open_Face to create a new face object from a
*   given filepath or a custom input stream.
*
*   Use @FT_Done_Face to destroy it (along with its slot and sizes).
*
*   An `FT_Face` object can only be safely used from one thread at a time.
*   Similarly, creation and destruction of `FT_Face` with the same
*   @FT_Library object can only be done from one thread at a time.  On the
*   other hand, functions like @FT_Load_Glyph and its siblings are
*   thread-safe and do not need the lock to be held as long as the same
*   `FT_Face` object is not used from multiple threads at the same time.
*
* @also:
*   See @FT_FaceRec for the publicly accessible fields of a given face
*   object.
*/
FT_Face :: *FT_FaceRec_;

/**************************************************************************
*
* @type:
*   FT_Size
*
* @description:
*   A handle to an object that models a face scaled to a given character
*   size.
*
* @note:
*   An @FT_Face has one _active_ `FT_Size` object that is used by
*   functions like @FT_Load_Glyph to determine the scaling transformation
*   that in turn is used to load and hint glyphs and metrics.
*
*   A newly created `FT_Size` object contains only meaningless zero values.
*   You must use @FT_Set_Char_Size, @FT_Set_Pixel_Sizes, @FT_Request_Size
*   or even @FT_Select_Size to change the content (i.e., the scaling
*   values) of the active `FT_Size`.  Otherwise, the scaling and hinting
*   will not be performed.
*
*   You can use @FT_New_Size to create additional size objects for a given
*   @FT_Face, but they won't be used by other functions until you activate
*   it through @FT_Activate_Size.  Only one size can be activated at any
*   given time per face.
*
* @also:
*   See @FT_SizeRec for the publicly accessible fields of a given size
*   object.
*/
FT_Size :: *FT_SizeRec_;

/**************************************************************************
*
* @type:
*   FT_GlyphSlot
*
* @description:
*   A handle to a given 'glyph slot'.  A slot is a container that can hold
*   any of the glyphs contained in its parent face.
*
*   In other words, each time you call @FT_Load_Glyph or @FT_Load_Char,
*   the slot's content is erased by the new glyph data, i.e., the glyph's
*   metrics, its image (bitmap or outline), and other control information.
*
* @also:
*   See @FT_GlyphSlotRec for the publicly accessible glyph fields.
*/
FT_GlyphSlot :: *FT_GlyphSlotRec_;

/**************************************************************************
*
* @type:
*   FT_CharMap
*
* @description:
*   A handle to a character map (usually abbreviated to 'charmap').  A
*   charmap is used to translate character codes in a given encoding into
*   glyph indexes for its parent's face.  Some font formats may provide
*   several charmaps per font.
*
*   Each face object owns zero or more charmaps, but only one of them can
*   be 'active', providing the data used by @FT_Get_Char_Index or
*   @FT_Load_Char.
*
*   The list of available charmaps in a face is available through the
*   `face->num_charmaps` and `face->charmaps` fields of @FT_FaceRec.
*
*   The currently active charmap is available as `face->charmap`.  You
*   should call @FT_Set_Charmap to change it.
*
* @note:
*   When a new face is created (either through @FT_New_Face or
*   @FT_Open_Face), the library looks for a Unicode charmap within the
*   list and automatically activates it.  If there is no Unicode charmap,
*   FreeType doesn't set an 'active' charmap.
*
* @also:
*   See @FT_CharMapRec for the publicly accessible fields of a given
*   character map.
*/
FT_CharMap :: *FT_CharMapRec_;

/**************************************************************************
*
* @enum:
*   FT_Encoding
*
* @description:
*   An enumeration to specify character sets supported by charmaps.  Used
*   in the @FT_Select_Charmap API function.
*
* @note:
*   Despite the name, this enumeration lists specific character
*   repertoires (i.e., charsets), and not text encoding methods (e.g.,
*   UTF-8, UTF-16, etc.).
*
*   Other encodings might be defined in the future.
*
* @values:
*   FT_ENCODING_NONE ::
*     The encoding value~0 is reserved for all formats except BDF, PCF,
*     and Windows FNT; see below for more information.
*
*   FT_ENCODING_UNICODE ::
*     The Unicode character set.  This value covers all versions of the
*     Unicode repertoire, including ASCII and Latin-1.  Most fonts include
*     a Unicode charmap, but not all of them.
*
*     For example, if you want to access Unicode value U+1F028 (and the
*     font contains it), use value 0x1F028 as the input value for
*     @FT_Get_Char_Index.
*
*   FT_ENCODING_MS_SYMBOL ::
*     Microsoft Symbol encoding, used to encode mathematical symbols and
*     wingdings.  For more information, see
*     'https://learn.microsoft.com/typography/opentype/spec/recom#non-standard-symbol-fonts',
*     'http://www.kostis.net/charsets/symbol.htm', and
*     'http://www.kostis.net/charsets/wingding.htm'.
*
*     This encoding uses character codes from the PUA (Private Unicode
*     Area) in the range U+F020-U+F0FF.
*
*   FT_ENCODING_SJIS ::
*     Shift JIS encoding for Japanese.  More info at
*     'https://en.wikipedia.org/wiki/Shift_JIS'.  See note on multi-byte
*     encodings below.
*
*   FT_ENCODING_PRC ::
*     Corresponds to encoding systems mainly for Simplified Chinese as
*     used in People's Republic of China (PRC).  The encoding layout is
*     based on GB~2312 and its supersets GBK and GB~18030.
*
*   FT_ENCODING_BIG5 ::
*     Corresponds to an encoding system for Traditional Chinese as used in
*     Taiwan and Hong Kong.
*
*   FT_ENCODING_WANSUNG ::
*     Corresponds to the Korean encoding system known as Extended Wansung
*     (MS Windows code page 949).  For more information see
*     'https://www.unicode.org/Public/MAPPINGS/VENDORS/MICSFT/WindowsBestFit/bestfit949.txt'.
*
*   FT_ENCODING_JOHAB ::
*     The Korean standard character set (KS~C 5601-1992), which
*     corresponds to MS Windows code page 1361.  This character set
*     includes all possible Hangul character combinations.
*
*   FT_ENCODING_ADOBE_LATIN_1 ::
*     Corresponds to a Latin-1 encoding as defined in a Type~1 PostScript
*     font.  It is limited to 256 character codes.
*
*   FT_ENCODING_ADOBE_STANDARD ::
*     Adobe Standard encoding, as found in Type~1, CFF, and OpenType/CFF
*     fonts.  It is limited to 256 character codes.
*
*   FT_ENCODING_ADOBE_EXPERT ::
*     Adobe Expert encoding, as found in Type~1, CFF, and OpenType/CFF
*     fonts.  It is limited to 256 character codes.
*
*   FT_ENCODING_ADOBE_CUSTOM ::
*     Corresponds to a custom encoding, as found in Type~1, CFF, and
*     OpenType/CFF fonts.  It is limited to 256 character codes.
*
*   FT_ENCODING_APPLE_ROMAN ::
*     Apple roman encoding.  Many TrueType and OpenType fonts contain a
*     charmap for this 8-bit encoding, since older versions of Mac OS are
*     able to use it.
*
*   FT_ENCODING_OLD_LATIN_2 ::
*     This value is deprecated and was neither used nor reported by
*     FreeType.  Don't use or test for it.
*
*   FT_ENCODING_MS_SJIS ::
*     Same as FT_ENCODING_SJIS.  Deprecated.
*
*   FT_ENCODING_MS_GB2312 ::
*     Same as FT_ENCODING_PRC.  Deprecated.
*
*   FT_ENCODING_MS_BIG5 ::
*     Same as FT_ENCODING_BIG5.  Deprecated.
*
*   FT_ENCODING_MS_WANSUNG ::
*     Same as FT_ENCODING_WANSUNG.  Deprecated.
*
*   FT_ENCODING_MS_JOHAB ::
*     Same as FT_ENCODING_JOHAB.  Deprecated.
*
* @note:
*   When loading a font, FreeType makes a Unicode charmap active if
*   possible (either if the font provides such a charmap, or if FreeType
*   can synthesize one from PostScript glyph name dictionaries; in either
*   case, the charmap is tagged with `FT_ENCODING_UNICODE`).  If such a
*   charmap is synthesized, it is placed at the first position of the
*   charmap array.
*
*   All other encodings are considered legacy and tagged only if
*   explicitly defined in the font file.  Otherwise, `FT_ENCODING_NONE` is
*   used.
*
*   `FT_ENCODING_NONE` is set by the BDF and PCF drivers if the charmap is
*   neither Unicode nor ISO-8859-1 (otherwise it is set to
*   `FT_ENCODING_UNICODE`).  Use @FT_Get_BDF_Charset_ID to find out which
*   encoding is really present.  If, for example, the `cs_registry` field
*   is 'KOI8' and the `cs_encoding` field is 'R', the font is encoded in
*   KOI8-R.
*
*   `FT_ENCODING_NONE` is always set (with a single exception) by the
*   winfonts driver.  Use @FT_Get_WinFNT_Header and examine the `charset`
*   field of the @FT_WinFNT_HeaderRec structure to find out which encoding
*   is really present.  For example, @FT_WinFNT_ID_CP1251 (204) means
*   Windows code page 1251 (for Russian).
*
*   `FT_ENCODING_NONE` is set if `platform_id` is @TT_PLATFORM_MACINTOSH
*   and `encoding_id` is not `TT_MAC_ID_ROMAN` (otherwise it is set to
*   `FT_ENCODING_APPLE_ROMAN`).
*
*   If `platform_id` is @TT_PLATFORM_MACINTOSH, use the function
*   @FT_Get_CMap_Language_ID to query the Mac language ID that may be
*   needed to be able to distinguish Apple encoding variants.  See
*
*     https://www.unicode.org/Public/MAPPINGS/VENDORS/APPLE/Readme.txt
*
*   to get an idea how to do that.  Basically, if the language ID is~0,
*   don't use it, otherwise subtract 1 from the language ID.  Then examine
*   `encoding_id`.  If, for example, `encoding_id` is `TT_MAC_ID_ROMAN`
*   and the language ID (minus~1) is `TT_MAC_LANGID_GREEK`, it is the
*   Greek encoding, not Roman.  `TT_MAC_ID_ARABIC` with
*   `TT_MAC_LANGID_FARSI` means the Farsi variant of the Arabic encoding.
*/
FT_Encoding_ :: enum u32 {
    NONE           :: 0;

    MS_SYMBOL      :: 1937337698;
    UNICODE        :: 1970170211;

    SJIS           :: 1936353651;
    PRC            :: 1734484000;
    BIG5           :: 1651074869;
    WANSUNG        :: 2002873971;
    JOHAB          :: 1785686113;

    GB2312         :: 1734484000;
    MS_SJIS        :: 1936353651;
    MS_GB2312      :: 1734484000;
    MS_BIG5        :: 1651074869;
    MS_WANSUNG     :: 2002873971;
    MS_JOHAB       :: 1785686113;

    ADOBE_STANDARD :: 1094995778;
    ADOBE_EXPERT   :: 1094992453;
    ADOBE_CUSTOM   :: 1094992451;
    ADOBE_LATIN_1  :: 1818326065;

    OLD_LATIN_2    :: 1818326066;

    APPLE_ROMAN    :: 1634889070;

    FT_ENCODING_NONE           :: NONE;

    FT_ENCODING_MS_SYMBOL      :: MS_SYMBOL;
    FT_ENCODING_UNICODE        :: UNICODE;

    FT_ENCODING_SJIS           :: SJIS;
    FT_ENCODING_PRC            :: PRC;
    FT_ENCODING_BIG5           :: BIG5;
    FT_ENCODING_WANSUNG        :: WANSUNG;
    FT_ENCODING_JOHAB          :: JOHAB;

    FT_ENCODING_GB2312         :: GB2312;
    FT_ENCODING_MS_SJIS        :: MS_SJIS;
    FT_ENCODING_MS_GB2312      :: MS_GB2312;
    FT_ENCODING_MS_BIG5        :: MS_BIG5;
    FT_ENCODING_MS_WANSUNG     :: MS_WANSUNG;
    FT_ENCODING_MS_JOHAB       :: MS_JOHAB;

    FT_ENCODING_ADOBE_STANDARD :: ADOBE_STANDARD;
    FT_ENCODING_ADOBE_EXPERT   :: ADOBE_EXPERT;
    FT_ENCODING_ADOBE_CUSTOM   :: ADOBE_CUSTOM;
    FT_ENCODING_ADOBE_LATIN_1  :: ADOBE_LATIN_1;

    FT_ENCODING_OLD_LATIN_2    :: OLD_LATIN_2;

    FT_ENCODING_APPLE_ROMAN    :: APPLE_ROMAN;
}

FT_Encoding :: FT_Encoding_;

/**************************************************************************
*
* @struct:
*   FT_CharMapRec
*
* @description:
*   The base charmap structure.
*
* @fields:
*   face ::
*     A handle to the parent face object.
*
*   encoding ::
*     An @FT_Encoding tag identifying the charmap.  Use this with
*     @FT_Select_Charmap.
*
*   platform_id ::
*     An ID number describing the platform for the following encoding ID.
*     This comes directly from the TrueType specification and gets
*     emulated for other formats.
*
*   encoding_id ::
*     A platform-specific encoding number.  This also comes from the
*     TrueType specification and gets emulated similarly.
*/
FT_CharMapRec_ :: struct {
    face:        FT_Face;
    encoding:    FT_Encoding;
    platform_id: FT_UShort;
    encoding_id: FT_UShort;
}

FT_CharMapRec :: FT_CharMapRec_;

FT_Face_InternalRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Face_Internal
*
* @description:
*   An opaque handle to an `FT_Face_InternalRec` structure that models the
*   private data of a given @FT_Face object.
*
*   This structure might change between releases of FreeType~2 and is not
*   generally available to client applications.
*/
FT_Face_Internal :: *FT_Face_InternalRec_;

/**************************************************************************
*
* @struct:
*   FT_FaceRec
*
* @description:
*   FreeType root face class structure.  A face object models a typeface
*   in a font file.
*
* @fields:
*   num_faces ::
*     The number of faces in the font file.  Some font formats can have
*     multiple faces in a single font file.
*
*   face_index ::
*     This field holds two different values.  Bits 0-15 are the index of
*     the face in the font file (starting with value~0).  They are set
*     to~0 if there is only one face in the font file.
*
*     [Since 2.6.1] Bits 16-30 are relevant to TrueType GX and OpenType
*     Font Variations only, holding the named instance index for the
*     current face index (starting with value~1; value~0 indicates font
*     access without a named instance).  For non-variation fonts, bits
*     16-30 are ignored.  If we have the third named instance of face~4,
*     say, `face_index` is set to 0x00030004.
*
*     Bit 31 is always zero (that is, `face_index` is always a positive
*     value).
*
*     [Since 2.9] Changing the design coordinates with
*     @FT_Set_Var_Design_Coordinates or @FT_Set_Var_Blend_Coordinates does
*     not influence the named instance index value (only
*     @FT_Set_Named_Instance does that).
*
*   face_flags ::
*     A set of bit flags that give important information about the face;
*     see @FT_FACE_FLAG_XXX for the details.
*
*   style_flags ::
*     The lower 16~bits contain a set of bit flags indicating the style of
*     the face; see @FT_STYLE_FLAG_XXX for the details.
*
*     [Since 2.6.1] Bits 16-30 hold the number of named instances
*     available for the current face if we have a TrueType GX or OpenType
*     Font Variation.  Bit 31 is always zero (that is, `style_flags` is
*     always a positive value).  Note that a variation font has always at
*     least one named instance, namely the default instance.
*
*   num_glyphs ::
*     The number of glyphs in the face.  If the face is scalable and has
*     sbits (see `num_fixed_sizes`), it is set to the number of outline
*     glyphs.
*
*     For CID-keyed fonts (not in an SFNT wrapper) this value gives the
*     highest CID used in the font.
*
*   family_name ::
*     The face's family name.  This is an ASCII string, usually in
*     English, that describes the typeface's family (like 'Times New
*     Roman', 'Bodoni', 'Garamond', etc).  This is a least common
*     denominator used to list fonts.  Some formats (TrueType & OpenType)
*     provide localized and Unicode versions of this string.  Applications
*     should use the format-specific interface to access them.  Can be
*     `NULL` (e.g., in fonts embedded in a PDF file).
*
*     In case the font doesn't provide a specific family name entry,
*     FreeType tries to synthesize one, deriving it from other name
*     entries.
*
*   style_name ::
*     The face's style name.  This is an ASCII string, usually in English,
*     that describes the typeface's style (like 'Italic', 'Bold',
*     'Condensed', etc).  Not all font formats provide a style name, so
*     this field is optional, and can be set to `NULL`.  As for
*     `family_name`, some formats provide localized and Unicode versions
*     of this string.  Applications should use the format-specific
*     interface to access them.
*
*   num_fixed_sizes ::
*     The number of bitmap strikes in the face.  Even if the face is
*     scalable, there might still be bitmap strikes, which are called
*     'sbits' in that case.
*
*   available_sizes ::
*     An array of @FT_Bitmap_Size for all bitmap strikes in the face.  It
*     is set to `NULL` if there is no bitmap strike.
*
*     Note that FreeType tries to sanitize the strike data since they are
*     sometimes sloppy or incorrect, but this can easily fail.
*
*   num_charmaps ::
*     The number of charmaps in the face.
*
*   charmaps ::
*     An array of the charmaps of the face.
*
*   generic ::
*     A field reserved for client uses.  See the @FT_Generic type
*     description.
*
*   bbox ::
*     The font bounding box.  Coordinates are expressed in font units (see
*     `units_per_EM`).  The box is large enough to contain any glyph from
*     the font.  Thus, `bbox.yMax` can be seen as the 'maximum ascender',
*     and `bbox.yMin` as the 'minimum descender'.  Only relevant for
*     scalable formats.
*
*     Note that the bounding box might be off by (at least) one pixel for
*     hinted fonts.  See @FT_Size_Metrics for further discussion.
*
*     Note that the bounding box does not vary in OpenType Font Variations
*     and should only be used in relation to the default instance.
*
*   units_per_EM ::
*     The number of font units per EM square for this face.  This is
*     typically 2048 for TrueType fonts, and 1000 for Type~1 fonts.  Only
*     relevant for scalable formats.
*
*   ascender ::
*     The typographic ascender of the face, expressed in font units.  For
*     font formats not having this information, it is set to `bbox.yMax`.
*     Only relevant for scalable formats.
*
*   descender ::
*     The typographic descender of the face, expressed in font units.  For
*     font formats not having this information, it is set to `bbox.yMin`.
*     Note that this field is negative for values below the baseline.
*     Only relevant for scalable formats.
*
*   height ::
*     This value is the vertical distance between two consecutive
*     baselines, expressed in font units.  It is always positive.  Only
*     relevant for scalable formats.
*
*     If you want the global glyph height, use `ascender - descender`.
*
*   max_advance_width ::
*     The maximum advance width, in font units, for all glyphs in this
*     face.  This can be used to make word wrapping computations faster.
*     Only relevant for scalable formats.
*
*   max_advance_height ::
*     The maximum advance height, in font units, for all glyphs in this
*     face.  This is only relevant for vertical layouts, and is set to
*     `height` for fonts that do not provide vertical metrics.  Only
*     relevant for scalable formats.
*
*   underline_position ::
*     The position, in font units, of the underline line for this face.
*     It is the center of the underlining stem.  Only relevant for
*     scalable formats.
*
*   underline_thickness ::
*     The thickness, in font units, of the underline for this face.  Only
*     relevant for scalable formats.
*
*   glyph ::
*     The face's associated glyph slot(s).
*
*   size ::
*     The current active size for this face.
*
*   charmap ::
*     The current active charmap for this face.
*
* @note:
*   Fields may be changed after a call to @FT_Attach_File or
*   @FT_Attach_Stream.
*
*   For OpenType Font Variations, the values of the following fields can
*   change after a call to @FT_Set_Var_Design_Coordinates (and friends) if
*   the font contains an 'MVAR' table: `ascender`, `descender`, `height`,
*   `underline_position`, and `underline_thickness`.
*
*   Especially for TrueType fonts see also the documentation for
*   @FT_Size_Metrics.
*/
FT_FaceRec_ :: struct {
    num_faces:           FT_Long;
    face_index:          FT_Long;

    face_flags:          FT_Long;
    style_flags:         FT_Long;

    num_glyphs:          FT_Long;

    family_name:         *FT_String;
    style_name:          *FT_String;

    num_fixed_sizes:     FT_Int;
    available_sizes:     *FT_Bitmap_Size;

    num_charmaps:        FT_Int;
    charmaps:            *FT_CharMap;

    generic:             FT_Generic;


    /* The following member variables (down to `underline_thickness`) */
    /* are only relevant to scalable outlines; cf. @FT_Bitmap_Size    */
    /* for bitmap fonts.                                              */
    bbox:                FT_BBox;

    units_per_EM:        FT_UShort;
    ascender:            FT_Short;
    descender:           FT_Short;
    height:              FT_Short;

    max_advance_width:   FT_Short;
    max_advance_height:  FT_Short;

    underline_position:  FT_Short;
    underline_thickness: FT_Short;

    glyph:               FT_GlyphSlot;
    size:                FT_Size;
    charmap:             FT_CharMap;


    /* private fields, internal to FreeType */
    driver:              FT_Driver;
    memory:              FT_Memory;
    stream:              FT_Stream;

    sizes_list:          FT_ListRec;

    autohint:            FT_Generic; /* face-specific auto-hinter data */
    extensions:          *void; /* unused                         */

    internal:            FT_Face_Internal;
}

FT_FaceRec :: FT_FaceRec_;

FT_Size_InternalRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Size_Internal
*
* @description:
*   An opaque handle to an `FT_Size_InternalRec` structure, used to model
*   private data of a given @FT_Size object.
*/
FT_Size_Internal :: *FT_Size_InternalRec_;

/**************************************************************************
*
* @struct:
*   FT_Size_Metrics
*
* @description:
*   The size metrics structure gives the metrics of a size object.
*
* @fields:
*   x_ppem ::
*     The width of the scaled EM square in pixels, hence the term 'ppem'
*     (pixels per EM).  It is also referred to as 'nominal width'.
*
*   y_ppem ::
*     The height of the scaled EM square in pixels, hence the term 'ppem'
*     (pixels per EM).  It is also referred to as 'nominal height'.
*
*   x_scale ::
*     A 16.16 fractional scaling value to convert horizontal metrics from
*     font units to 26.6 fractional pixels.  Only relevant for scalable
*     font formats.
*
*   y_scale ::
*     A 16.16 fractional scaling value to convert vertical metrics from
*     font units to 26.6 fractional pixels.  Only relevant for scalable
*     font formats.
*
*   ascender ::
*     The ascender in 26.6 fractional pixels, rounded up to an integer
*     value.  See @FT_FaceRec for the details.
*
*   descender ::
*     The descender in 26.6 fractional pixels, rounded down to an integer
*     value.  See @FT_FaceRec for the details.
*
*   height ::
*     The height in 26.6 fractional pixels, rounded to an integer value.
*     See @FT_FaceRec for the details.
*
*   max_advance ::
*     The maximum advance width in 26.6 fractional pixels, rounded to an
*     integer value.  See @FT_FaceRec for the details.
*
* @note:
*   The scaling values, if relevant, are determined first during a size
*   changing operation.  The remaining fields are then set by the driver.
*   For scalable formats, they are usually set to scaled values of the
*   corresponding fields in @FT_FaceRec.  Some values like ascender or
*   descender are rounded for historical reasons; more precise values (for
*   outline fonts) can be derived by scaling the corresponding @FT_FaceRec
*   values manually, with code similar to the following.
*
*   ```
*     scaled_ascender = FT_MulFix( face->ascender,
*                                  size_metrics->y_scale );
*   ```
*
*   Note that due to glyph hinting and the selected rendering mode these
*   values are usually not exact; consequently, they must be treated as
*   unreliable with an error margin of at least one pixel!
*
*   Indeed, the only way to get the exact metrics is to render _all_
*   glyphs.  As this would be a definite performance hit, it is up to
*   client applications to perform such computations.
*
*   The `FT_Size_Metrics` structure is valid for bitmap fonts also.
*
*
*   **TrueType fonts with native bytecode hinting**
*
*   All applications that handle TrueType fonts with native hinting must
*   be aware that TTFs expect different rounding of vertical font
*   dimensions.  The application has to cater for this, especially if it
*   wants to rely on a TTF's vertical data (for example, to properly align
*   box characters vertically).
*
*   Only the application knows _in advance_ that it is going to use native
*   hinting for TTFs!  FreeType, on the other hand, selects the hinting
*   mode not at the time of creating an @FT_Size object but much later,
*   namely while calling @FT_Load_Glyph.
*
*   Here is some pseudo code that illustrates a possible solution.
*
*   ```
*     font_format = FT_Get_Font_Format( face );
*
*     if ( !strcmp( font_format, "TrueType" ) &&
*          do_native_bytecode_hinting         )
*     {
*       ascender  = ROUND( FT_MulFix( face->ascender,
*                                     size_metrics->y_scale ) );
*       descender = ROUND( FT_MulFix( face->descender,
*                                     size_metrics->y_scale ) );
*     }
*     else
*     {
*       ascender  = size_metrics->ascender;
*       descender = size_metrics->descender;
*     }
*
*     height      = size_metrics->height;
*     max_advance = size_metrics->max_advance;
*   ```
*/
FT_Size_Metrics_ :: struct {
    x_ppem:      FT_UShort; /* horizontal pixels per EM               */
    y_ppem:      FT_UShort; /* vertical pixels per EM                 */

    x_scale:     FT_Fixed; /* scaling values used to convert font    */
    y_scale:     FT_Fixed; /* units to 26.6 fractional pixels        */

    ascender:    FT_Pos; /* ascender in 26.6 frac. pixels          */
    descender:   FT_Pos; /* descender in 26.6 frac. pixels         */
    height:      FT_Pos; /* text height in 26.6 frac. pixels       */
    max_advance: FT_Pos; /* max horizontal advance, in 26.6 pixels */
}

FT_Size_Metrics :: FT_Size_Metrics_;

/**************************************************************************
*
* @struct:
*   FT_SizeRec
*
* @description:
*   FreeType root size class structure.  A size object models a face
*   object at a given size.
*
* @fields:
*   face ::
*     Handle to the parent face object.
*
*   generic ::
*     A typeless pointer, unused by the FreeType library or any of its
*     drivers.  It can be used by client applications to link their own
*     data to each size object.
*
*   metrics ::
*     Metrics for this size object.  This field is read-only.
*/
FT_SizeRec_ :: struct {
    face:     FT_Face; /* parent face object              */
    generic:  FT_Generic; /* generic pointer for client uses */
    metrics:  FT_Size_Metrics; /* size metrics                    */
    internal: FT_Size_Internal;
}

FT_SizeRec :: FT_SizeRec_;

FT_SubGlyphRec_ :: struct {}

/**************************************************************************
*
* @struct:
*   FT_SubGlyph
*
* @description:
*   The subglyph structure is an internal object used to describe
*   subglyphs (for example, in the case of composites).
*
* @note:
*   The subglyph implementation is not part of the high-level API, hence
*   the forward structure declaration.
*
*   You can however retrieve subglyph information with
*   @FT_Get_SubGlyph_Info.
*/
FT_SubGlyph :: *FT_SubGlyphRec_;

FT_Slot_InternalRec_ :: struct {}

/**************************************************************************
*
* @type:
*   FT_Slot_Internal
*
* @description:
*   An opaque handle to an `FT_Slot_InternalRec` structure, used to model
*   private data of a given @FT_GlyphSlot object.
*/
FT_Slot_Internal :: *FT_Slot_InternalRec_;

/**************************************************************************
*
* @struct:
*   FT_GlyphSlotRec
*
* @description:
*   FreeType root glyph slot class structure.  A glyph slot is a container
*   where individual glyphs can be loaded, be they in outline or bitmap
*   format.
*
* @fields:
*   library ::
*     A handle to the FreeType library instance this slot belongs to.
*
*   face ::
*     A handle to the parent face object.
*
*   next ::
*     In some cases (like some font tools), several glyph slots per face
*     object can be a good thing.  As this is rare, the glyph slots are
*     listed through a direct, single-linked list using its `next` field.
*
*   glyph_index ::
*     [Since 2.10] The glyph index passed as an argument to @FT_Load_Glyph
*     while initializing the glyph slot.
*
*   generic ::
*     A typeless pointer unused by the FreeType library or any of its
*     drivers.  It can be used by client applications to link their own
*     data to each glyph slot object.
*
*   metrics ::
*     The metrics of the last loaded glyph in the slot.  The returned
*     values depend on the last load flags (see the @FT_Load_Glyph API
*     function) and can be expressed either in 26.6 fractional pixels or
*     font units.
*
*     Note that even when the glyph image is transformed, the metrics are
*     not.
*
*   linearHoriAdvance ::
*     The advance width of the unhinted glyph.  Its value is expressed in
*     16.16 fractional pixels, unless @FT_LOAD_LINEAR_DESIGN is set when
*     loading the glyph.  This field can be important to perform correct
*     WYSIWYG layout.  Only relevant for scalable glyphs.
*
*   linearVertAdvance ::
*     The advance height of the unhinted glyph.  Its value is expressed in
*     16.16 fractional pixels, unless @FT_LOAD_LINEAR_DESIGN is set when
*     loading the glyph.  This field can be important to perform correct
*     WYSIWYG layout.  Only relevant for scalable glyphs.
*
*   advance ::
*     This shorthand is, depending on @FT_LOAD_IGNORE_TRANSFORM, the
*     transformed (hinted) advance width for the glyph, in 26.6 fractional
*     pixel format.  As specified with @FT_LOAD_VERTICAL_LAYOUT, it uses
*     either the `horiAdvance` or the `vertAdvance` value of `metrics`
*     field.
*
*   format ::
*     This field indicates the format of the image contained in the glyph
*     slot.  Typically @FT_GLYPH_FORMAT_BITMAP, @FT_GLYPH_FORMAT_OUTLINE,
*     or @FT_GLYPH_FORMAT_COMPOSITE, but other values are possible.
*
*   bitmap ::
*     This field is used as a bitmap descriptor.  Note that the address
*     and content of the bitmap buffer can change between calls of
*     @FT_Load_Glyph and a few other functions.
*
*   bitmap_left ::
*     The bitmap's left bearing expressed in integer pixels.
*
*   bitmap_top ::
*     The bitmap's top bearing expressed in integer pixels.  This is the
*     distance from the baseline to the top-most glyph scanline, upwards
*     y~coordinates being **positive**.
*
*   outline ::
*     The outline descriptor for the current glyph image if its format is
*     @FT_GLYPH_FORMAT_OUTLINE.  Once a glyph is loaded, `outline` can be
*     transformed, distorted, emboldened, etc.  However, it must not be
*     freed.
*
*     [Since 2.10.1] If @FT_LOAD_NO_SCALE is set, outline coordinates of
*     OpenType Font Variations for a selected instance are internally
*     handled as 26.6 fractional font units but returned as (rounded)
*     integers, as expected.  To get unrounded font units, don't use
*     @FT_LOAD_NO_SCALE but load the glyph with @FT_LOAD_NO_HINTING and
*     scale it, using the font's `units_per_EM` value as the ppem.
*
*   num_subglyphs ::
*     The number of subglyphs in a composite glyph.  This field is only
*     valid for the composite glyph format that should normally only be
*     loaded with the @FT_LOAD_NO_RECURSE flag.
*
*   subglyphs ::
*     An array of subglyph descriptors for composite glyphs.  There are
*     `num_subglyphs` elements in there.  Currently internal to FreeType.
*
*   control_data ::
*     Certain font drivers can also return the control data for a given
*     glyph image (e.g.  TrueType bytecode, Type~1 charstrings, etc.).
*     This field is a pointer to such data; it is currently internal to
*     FreeType.
*
*   control_len ::
*     This is the length in bytes of the control data.  Currently internal
*     to FreeType.
*
*   other ::
*     Reserved.
*
*   lsb_delta ::
*     The difference between hinted and unhinted left side bearing while
*     auto-hinting is active.  Zero otherwise.
*
*   rsb_delta ::
*     The difference between hinted and unhinted right side bearing while
*     auto-hinting is active.  Zero otherwise.
*
* @note:
*   If @FT_Load_Glyph is called with default flags (see @FT_LOAD_DEFAULT)
*   the glyph image is loaded in the glyph slot in its native format
*   (e.g., an outline glyph for TrueType and Type~1 formats).  [Since 2.9]
*   The prospective bitmap metrics are calculated according to
*   @FT_LOAD_TARGET_XXX and other flags even for the outline glyph, even
*   if @FT_LOAD_RENDER is not set.
*
*   This image can later be converted into a bitmap by calling
*   @FT_Render_Glyph.  This function searches the current renderer for the
*   native image's format, then invokes it.
*
*   The renderer is in charge of transforming the native image through the
*   slot's face transformation fields, then converting it into a bitmap
*   that is returned in `slot->bitmap`.
*
*   Note that `slot->bitmap_left` and `slot->bitmap_top` are also used to
*   specify the position of the bitmap relative to the current pen
*   position (e.g., coordinates (0,0) on the baseline).  Of course,
*   `slot->format` is also changed to @FT_GLYPH_FORMAT_BITMAP.
*
*   Here is a small pseudo code fragment that shows how to use `lsb_delta`
*   and `rsb_delta` to do fractional positioning of glyphs:
*
*   ```
*     FT_GlyphSlot  slot     = face->glyph;
*     FT_Pos        origin_x = 0;
*
*
*     for all glyphs do
*       <load glyph with `FT_Load_Glyph'>
*
*       FT_Outline_Translate( slot->outline, origin_x & 63, 0 );
*
*       <save glyph image, or render glyph, or ...>
*
*       <compute kern between current and next glyph
*        and add it to `origin_x'>
*
*       origin_x += slot->advance.x;
*       origin_x += slot->lsb_delta - slot->rsb_delta;
*     endfor
*   ```
*
*   Here is another small pseudo code fragment that shows how to use
*   `lsb_delta` and `rsb_delta` to improve integer positioning of glyphs:
*
*   ```
*     FT_GlyphSlot  slot           = face->glyph;
*     FT_Pos        origin_x       = 0;
*     FT_Pos        prev_rsb_delta = 0;
*
*
*     for all glyphs do
*       <compute kern between current and previous glyph
*        and add it to `origin_x'>
*
*       <load glyph with `FT_Load_Glyph'>
*
*       if ( prev_rsb_delta - slot->lsb_delta >  32 )
*         origin_x -= 64;
*       else if ( prev_rsb_delta - slot->lsb_delta < -31 )
*         origin_x += 64;
*
*       prev_rsb_delta = slot->rsb_delta;
*
*       <save glyph image, or render glyph, or ...>
*
*       origin_x += slot->advance.x;
*     endfor
*   ```
*
*   If you use strong auto-hinting, you **must** apply these delta values!
*   Otherwise you will experience far too large inter-glyph spacing at
*   small rendering sizes in most cases.  Note that it doesn't harm to use
*   the above code for other hinting modes also, since the delta values
*   are zero then.
*/
FT_GlyphSlotRec_ :: struct {
    library:           FT_Library;
    face:              FT_Face;
    next:              FT_GlyphSlot;
    glyph_index:       FT_UInt; /* new in 2.10; was reserved previously */
    generic:           FT_Generic;

    metrics:           FT_Glyph_Metrics;
    linearHoriAdvance: FT_Fixed;
    linearVertAdvance: FT_Fixed;
    advance:           FT_Vector;

    format:            FT_Glyph_Format;

    bitmap:            FT_Bitmap;
    bitmap_left:       FT_Int;
    bitmap_top:        FT_Int;

    outline:           FT_Outline;

    num_subglyphs:     FT_UInt;
    subglyphs:         FT_SubGlyph;

    control_data:      *void;
    control_len:       s64;

    lsb_delta:         FT_Pos;
    rsb_delta:         FT_Pos;

    other:             *void;

    internal:          FT_Slot_Internal;
}

FT_GlyphSlotRec :: FT_GlyphSlotRec_;

/**************************************************************************
*
* @function:
*   FT_Init_FreeType
*
* @description:
*   Initialize a new FreeType library object.  The set of modules that are
*   registered by this function is determined at build time.
*
* @output:
*   alibrary ::
*     A handle to a new library object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   In case you want to provide your own memory allocating routines, use
*   @FT_New_Library instead, followed by a call to @FT_Add_Default_Modules
*   (or a series of calls to @FT_Add_Module) and
*   @FT_Set_Default_Properties.
*
*   See the documentation of @FT_Library and @FT_Face for multi-threading
*   issues.
*
*   If you need reference-counting (cf. @FT_Reference_Library), use
*   @FT_New_Library and @FT_Done_Library.
*
*   If compilation option `FT_CONFIG_OPTION_ENVIRONMENT_PROPERTIES` is
*   set, this function reads the `FREETYPE_PROPERTIES` environment
*   variable to control driver properties.  See section @properties for
*   more.
*/
FT_Init_FreeType :: (alibrary: *FT_Library) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Done_FreeType
*
* @description:
*   Destroy a given FreeType library object and all of its children,
*   including resources, drivers, faces, sizes, etc.
*
* @input:
*   library ::
*     A handle to the target library object.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Done_FreeType :: (library: FT_Library) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @struct:
*   FT_Parameter
*
* @description:
*   A simple structure to pass more or less generic parameters to
*   @FT_Open_Face and @FT_Face_Properties.
*
* @fields:
*   tag ::
*     A four-byte identification tag.
*
*   data ::
*     A pointer to the parameter data.
*
* @note:
*   The ID and function of parameters are driver-specific.  See section
*   @parameter_tags for more information.
*/
FT_Parameter_ :: struct {
    tag:  FT_ULong;
    data: FT_Pointer;
}

FT_Parameter :: FT_Parameter_;

/**************************************************************************
*
* @struct:
*   FT_Open_Args
*
* @description:
*   A structure to indicate how to open a new font file or stream.  A
*   pointer to such a structure can be used as a parameter for the
*   functions @FT_Open_Face and @FT_Attach_Stream.
*
* @fields:
*   flags ::
*     A set of bit flags indicating how to use the structure.
*
*   memory_base ::
*     The first byte of the file in memory.
*
*   memory_size ::
*     The size in bytes of the file in memory.
*
*   pathname ::
*     A pointer to an 8-bit file pathname, which must be a C~string (i.e.,
*     no null bytes except at the very end).  The pointer is not owned by
*     FreeType.
*
*   stream ::
*     A handle to a source stream object.
*
*   driver ::
*     This field is exclusively used by @FT_Open_Face; it simply specifies
*     the font driver to use for opening the face.  If set to `NULL`,
*     FreeType tries to load the face with each one of the drivers in its
*     list.
*
*   num_params ::
*     The number of extra parameters.
*
*   params ::
*     Extra parameters passed to the font driver when opening a new face.
*
* @note:
*   The stream type is determined by the contents of `flags`:
*
*   If the @FT_OPEN_MEMORY bit is set, assume that this is a memory file
*   of `memory_size` bytes, located at `memory_address`.  The data are not
*   copied, and the client is responsible for releasing and destroying
*   them _after_ the corresponding call to @FT_Done_Face.
*
*   Otherwise, if the @FT_OPEN_STREAM bit is set, assume that a custom
*   input stream `stream` is used.
*
*   Otherwise, if the @FT_OPEN_PATHNAME bit is set, assume that this is a
*   normal file and use `pathname` to open it.
*
*   If none of the above bits are set or if multiple are set at the same
*   time, the flags are invalid and @FT_Open_Face fails.
*
*   If the @FT_OPEN_DRIVER bit is set, @FT_Open_Face only tries to open
*   the file with the driver whose handler is in `driver`.
*
*   If the @FT_OPEN_PARAMS bit is set, the parameters given by
*   `num_params` and `params` is used.  They are ignored otherwise.
*
*   Ideally, both the `pathname` and `params` fields should be tagged as
*   'const'; this is missing for API backward compatibility.  In other
*   words, applications should treat them as read-only.
*/
FT_Open_Args_ :: struct {
    flags:       FT_UInt;
    memory_base: *FT_Byte;
    memory_size: FT_Long;
    pathname:    *FT_String;
    stream:      FT_Stream;
    driver:      FT_Module;
    num_params:  FT_Int;
    params:      *FT_Parameter;
}

FT_Open_Args :: FT_Open_Args_;

/**************************************************************************
*
* @function:
*   FT_New_Face
*
* @description:
*   Call @FT_Open_Face to open a font by its pathname.
*
* @inout:
*   library ::
*     A handle to the library resource.
*
* @input:
*   pathname ::
*     A path to the font file.
*
*   face_index ::
*     See @FT_Open_Face for a detailed description of this parameter.
*
* @output:
*   aface ::
*     A handle to a new face object.  If `face_index` is greater than or
*     equal to zero, it must be non-`NULL`.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The `pathname` string should be recognizable as such by a standard
*   `fopen` call on your system; in particular, this means that `pathname`
*   must not contain null bytes.  If that is not sufficient to address all
*   file name possibilities (for example, to handle wide character file
*   names on Windows in UTF-16 encoding) you might use @FT_Open_Face to
*   pass a memory array or a stream object instead.
*
*   Use @FT_Done_Face to destroy the created @FT_Face object (along with
*   its slot and sizes).
*/
FT_New_Face :: (library: FT_Library, filepathname: *s8, face_index: FT_Long, aface: *FT_Face) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_New_Memory_Face
*
* @description:
*   Call @FT_Open_Face to open a font that has been loaded into memory.
*
* @inout:
*   library ::
*     A handle to the library resource.
*
* @input:
*   file_base ::
*     A pointer to the beginning of the font data.
*
*   file_size ::
*     The size of the memory chunk used by the font data.
*
*   face_index ::
*     See @FT_Open_Face for a detailed description of this parameter.
*
* @output:
*   aface ::
*     A handle to a new face object.  If `face_index` is greater than or
*     equal to zero, it must be non-`NULL`.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   You must not deallocate the memory before calling @FT_Done_Face.
*/
FT_New_Memory_Face :: (library: FT_Library, file_base: *FT_Byte, file_size: FT_Long, face_index: FT_Long, aface: *FT_Face) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Open_Face
*
* @description:
*   Create a face object from a given resource described by @FT_Open_Args.
*
* @inout:
*   library ::
*     A handle to the library resource.
*
* @input:
*   args ::
*     A pointer to an `FT_Open_Args` structure that must be filled by the
*     caller.
*
*   face_index ::
*     This field holds two different values.  Bits 0-15 are the index of
*     the face in the font file (starting with value~0).  Set it to~0 if
*     there is only one face in the font file.
*
*     [Since 2.6.1] Bits 16-30 are relevant to TrueType GX and OpenType
*     Font Variations only, specifying the named instance index for the
*     current face index (starting with value~1; value~0 makes FreeType
*     ignore named instances).  For non-variation fonts, bits 16-30 are
*     ignored.  Assuming that you want to access the third named instance
*     in face~4, `face_index` should be set to 0x00030004.  If you want
*     to access face~4 without variation handling, simply set
*     `face_index` to value~4.
*
*     `FT_Open_Face` and its siblings can be used to quickly check whether
*     the font format of a given font resource is supported by FreeType.
*     In general, if the `face_index` argument is negative, the function's
*     return value is~0 if the font format is recognized, or non-zero
*     otherwise.  The function allocates a more or less empty face handle
*     in `*aface` (if `aface` isn't `NULL`); the only two useful fields in
*     this special case are `face->num_faces` and `face->style_flags`.
*     For any negative value of `face_index`, `face->num_faces` gives the
*     number of faces within the font file.  For the negative value
*     '-(N+1)' (with 'N' a non-negative 16-bit value), bits 16-30 in
*     `face->style_flags` give the number of named instances in face 'N'
*     if we have a variation font (or zero otherwise).  After examination,
*     the returned @FT_Face structure should be deallocated with a call to
*     @FT_Done_Face.
*
* @output:
*   aface ::
*     A handle to a new face object.  If `face_index` is greater than or
*     equal to zero, it must be non-`NULL`.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Unlike FreeType 1.x, this function automatically creates a glyph slot
*   for the face object that can be accessed directly through
*   `face->glyph`.
*
*   Each new face object created with this function also owns a default
*   @FT_Size object, accessible as `face->size`.
*
*   One @FT_Library instance can have multiple face objects, that is,
*   @FT_Open_Face and its siblings can be called multiple times using the
*   same `library` argument.
*
*   See the discussion of reference counters in the description of
*   @FT_Reference_Face.
*
*   If `FT_OPEN_STREAM` is set in `args->flags`, the stream in
*   `args->stream` is automatically closed before this function returns
*   any error (including `FT_Err_Invalid_Argument`).
*
* @example:
*   To loop over all faces, use code similar to the following snippet
*   (omitting the error handling).
*
*   ```
*     ...
*     FT_Face  face;
*     FT_Long  i, num_faces;
*
*
*     error = FT_Open_Face( library, args, -1, &face );
*     if ( error ) { ... }
*
*     num_faces = face->num_faces;
*     FT_Done_Face( face );
*
*     for ( i = 0; i < num_faces; i++ )
*     {
*       ...
*       error = FT_Open_Face( library, args, i, &face );
*       ...
*       FT_Done_Face( face );
*       ...
*     }
*   ```
*
*   To loop over all valid values for `face_index`, use something similar
*   to the following snippet, again without error handling.  The code
*   accesses all faces immediately (thus only a single call of
*   `FT_Open_Face` within the do-loop), with and without named instances.
*
*   ```
*     ...
*     FT_Face  face;
*
*     FT_Long  num_faces     = 0;
*     FT_Long  num_instances = 0;
*
*     FT_Long  face_idx     = 0;
*     FT_Long  instance_idx = 0;
*
*
*     do
*     {
*       FT_Long  id = ( instance_idx << 16 ) + face_idx;
*
*
*       error = FT_Open_Face( library, args, id, &face );
*       if ( error ) { ... }
*
*       num_faces     = face->num_faces;
*       num_instances = face->style_flags >> 16;
*
*       ...
*
*       FT_Done_Face( face );
*
*       if ( instance_idx < num_instances )
*         instance_idx++;
*       else
*       {
*         face_idx++;
*         instance_idx = 0;
*       }
*
*     } while ( face_idx < num_faces )
*   ```
*/
FT_Open_Face :: (library: FT_Library, args: *FT_Open_Args, face_index: FT_Long, aface: *FT_Face) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Attach_File
*
* @description:
*   Call @FT_Attach_Stream to attach a file.
*
* @inout:
*   face ::
*     The target face object.
*
* @input:
*   filepathname ::
*     The pathname.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Attach_File :: (face: FT_Face, filepathname: *s8) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Attach_Stream
*
* @description:
*   'Attach' data to a face object.  Normally, this is used to read
*   additional information for the face object.  For example, you can
*   attach an AFM file that comes with a Type~1 font to get the kerning
*   values and other metrics.
*
* @inout:
*   face ::
*     The target face object.
*
* @input:
*   parameters ::
*     A pointer to @FT_Open_Args that must be filled by the caller.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The meaning of the 'attach' (i.e., what really happens when the new
*   file is read) is not fixed by FreeType itself.  It really depends on
*   the font format (and thus the font driver).
*
*   Client applications are expected to know what they are doing when
*   invoking this function.  Most drivers simply do not implement file or
*   stream attachments.
*/
FT_Attach_Stream :: (face: FT_Face, parameters: *FT_Open_Args) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Reference_Face
*
* @description:
*   A counter gets initialized to~1 at the time an @FT_Face structure is
*   created.  This function increments the counter.  @FT_Done_Face then
*   only destroys a face if the counter is~1, otherwise it simply
*   decrements the counter.
*
*   This function helps in managing life-cycles of structures that
*   reference @FT_Face objects.
*
* @input:
*   face ::
*     A handle to a target face object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @since:
*   2.4.2
*
*/
FT_Reference_Face :: (face: FT_Face) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Done_Face
*
* @description:
*   Discard a given face object, as well as all of its child slots and
*   sizes.
*
* @input:
*   face ::
*     A handle to a target face object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   See the discussion of reference counters in the description of
*   @FT_Reference_Face.
*/
FT_Done_Face :: (face: FT_Face) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Select_Size
*
* @description:
*   Select a bitmap strike.  To be more precise, this function sets the
*   scaling factors of the active @FT_Size object in a face so that
*   bitmaps from this particular strike are taken by @FT_Load_Glyph and
*   friends.
*
* @inout:
*   face ::
*     A handle to a target face object.
*
* @input:
*   strike_index ::
*     The index of the bitmap strike in the `available_sizes` field of
*     @FT_FaceRec structure.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   For bitmaps embedded in outline fonts it is common that only a subset
*   of the available glyphs at a given ppem value is available.  FreeType
*   silently uses outlines if there is no bitmap for a given glyph index.
*
*   For TrueType GX and OpenType Font Variations, a bitmap strike makes
*   sense only if the default instance is active (that is, no glyph
*   variation takes place); otherwise, FreeType simply ignores bitmap
*   strikes.  The same is true for all named instances that are different
*   from the default instance.
*
*   Don't use this function if you are using the FreeType cache API.
*/
FT_Select_Size :: (face: FT_Face, strike_index: FT_Int) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_Size_Request_Type
*
* @description:
*   An enumeration type that lists the supported size request types, i.e.,
*   what input size (in font units) maps to the requested output size (in
*   pixels, as computed from the arguments of @FT_Size_Request).
*
* @values:
*   FT_SIZE_REQUEST_TYPE_NOMINAL ::
*     The nominal size.  The `units_per_EM` field of @FT_FaceRec is used
*     to determine both scaling values.
*
*     This is the standard scaling found in most applications.  In
*     particular, use this size request type for TrueType fonts if they
*     provide optical scaling or something similar.  Note, however, that
*     `units_per_EM` is a rather abstract value which bears no relation to
*     the actual size of the glyphs in a font.
*
*   FT_SIZE_REQUEST_TYPE_REAL_DIM ::
*     The real dimension.  The sum of the `ascender` and (minus of) the
*     `descender` fields of @FT_FaceRec is used to determine both scaling
*     values.
*
*   FT_SIZE_REQUEST_TYPE_BBOX ::
*     The font bounding box.  The width and height of the `bbox` field of
*     @FT_FaceRec are used to determine the horizontal and vertical
*     scaling value, respectively.
*
*   FT_SIZE_REQUEST_TYPE_CELL ::
*     The `max_advance_width` field of @FT_FaceRec is used to determine
*     the horizontal scaling value; the vertical scaling value is
*     determined the same way as @FT_SIZE_REQUEST_TYPE_REAL_DIM does.
*     Finally, both scaling values are set to the smaller one.  This type
*     is useful if you want to specify the font size for, say, a window of
*     a given dimension and 80x24 cells.
*
*   FT_SIZE_REQUEST_TYPE_SCALES ::
*     Specify the scaling values directly.
*
* @note:
*   The above descriptions only apply to scalable formats.  For bitmap
*   formats, the behaviour is up to the driver.
*
*   See the note section of @FT_Size_Metrics if you wonder how size
*   requesting relates to scaling values.
*/
FT_Size_Request_Type_ :: enum u32 {
    NOMINAL  :: 0;
    REAL_DIM :: 1;
    BBOX     :: 2;
    CELL     :: 3;
    SCALES   :: 4;

    MAX      :: 5;

    FT_SIZE_REQUEST_TYPE_NOMINAL  :: NOMINAL;
    FT_SIZE_REQUEST_TYPE_REAL_DIM :: REAL_DIM;
    FT_SIZE_REQUEST_TYPE_BBOX     :: BBOX;
    FT_SIZE_REQUEST_TYPE_CELL     :: CELL;
    FT_SIZE_REQUEST_TYPE_SCALES   :: SCALES;

    FT_SIZE_REQUEST_TYPE_MAX      :: MAX;
}

FT_Size_Request_Type :: FT_Size_Request_Type_;

/**************************************************************************
*
* @struct:
*   FT_Size_RequestRec
*
* @description:
*   A structure to model a size request.
*
* @fields:
*   type ::
*     See @FT_Size_Request_Type.
*
*   width ::
*     The desired width, given as a 26.6 fractional point value (with 72pt
*     = 1in).
*
*   height ::
*     The desired height, given as a 26.6 fractional point value (with
*     72pt = 1in).
*
*   horiResolution ::
*     The horizontal resolution (dpi, i.e., pixels per inch).  If set to
*     zero, `width` is treated as a 26.6 fractional **pixel** value, which
*     gets internally rounded to an integer.
*
*   vertResolution ::
*     The vertical resolution (dpi, i.e., pixels per inch).  If set to
*     zero, `height` is treated as a 26.6 fractional **pixel** value,
*     which gets internally rounded to an integer.
*
* @note:
*   If `width` is zero, the horizontal scaling value is set equal to the
*   vertical scaling value, and vice versa.
*
*   If `type` is `FT_SIZE_REQUEST_TYPE_SCALES`, `width` and `height` are
*   interpreted directly as 16.16 fractional scaling values, without any
*   further modification, and both `horiResolution` and `vertResolution`
*   are ignored.
*/
FT_Size_RequestRec_ :: struct {
    type:           FT_Size_Request_Type;
    width:          FT_Long;
    height:         FT_Long;
    horiResolution: FT_UInt;
    vertResolution: FT_UInt;
}

FT_Size_RequestRec :: FT_Size_RequestRec_;

/**************************************************************************
*
* @struct:
*   FT_Size_Request
*
* @description:
*   A handle to a size request structure.
*/
FT_Size_Request :: *FT_Size_RequestRec_;

/**************************************************************************
*
* @function:
*   FT_Request_Size
*
* @description:
*   Resize the scale of the active @FT_Size object in a face.
*
* @inout:
*   face ::
*     A handle to a target face object.
*
* @input:
*   req ::
*     A pointer to a @FT_Size_RequestRec.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Although drivers may select the bitmap strike matching the request,
*   you should not rely on this if you intend to select a particular
*   bitmap strike.  Use @FT_Select_Size instead in that case.
*
*   The relation between the requested size and the resulting glyph size
*   is dependent entirely on how the size is defined in the source face.
*   The font designer chooses the final size of each glyph relative to
*   this size.  For more information refer to
*   'https://freetype.org/freetype2/docs/glyphs/glyphs-2.html'.
*
*   Contrary to @FT_Set_Char_Size, this function doesn't have special code
*   to normalize zero-valued widths, heights, or resolutions, which are
*   treated as @FT_LOAD_NO_SCALE.
*
*   Don't use this function if you are using the FreeType cache API.
*/
FT_Request_Size :: (face: FT_Face, req: FT_Size_Request) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Char_Size
*
* @description:
*   Call @FT_Request_Size to request the nominal size (in points).
*
* @inout:
*   face ::
*     A handle to a target face object.
*
* @input:
*   char_width ::
*     The nominal width, in 26.6 fractional points.
*
*   char_height ::
*     The nominal height, in 26.6 fractional points.
*
*   horz_resolution ::
*     The horizontal resolution in dpi.
*
*   vert_resolution ::
*     The vertical resolution in dpi.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   While this function allows fractional points as input values, the
*   resulting ppem value for the given resolution is always rounded to the
*   nearest integer.
*
*   If either the character width or height is zero, it is set equal to
*   the other value.
*
*   If either the horizontal or vertical resolution is zero, it is set
*   equal to the other value.
*
*   A character width or height smaller than 1pt is set to 1pt; if both
*   resolution values are zero, they are set to 72dpi.
*
*   Don't use this function if you are using the FreeType cache API.
*/
FT_Set_Char_Size :: (face: FT_Face, char_width: FT_F26Dot6, char_height: FT_F26Dot6, horz_resolution: FT_UInt, vert_resolution: FT_UInt) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Pixel_Sizes
*
* @description:
*   Call @FT_Request_Size to request the nominal size (in pixels).
*
* @inout:
*   face ::
*     A handle to the target face object.
*
* @input:
*   pixel_width ::
*     The nominal width, in pixels.
*
*   pixel_height ::
*     The nominal height, in pixels.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   You should not rely on the resulting glyphs matching or being
*   constrained to this pixel size.  Refer to @FT_Request_Size to
*   understand how requested sizes relate to actual sizes.
*
*   Don't use this function if you are using the FreeType cache API.
*/
FT_Set_Pixel_Sizes :: (face: FT_Face, pixel_width: FT_UInt, pixel_height: FT_UInt) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Load_Glyph
*
* @description:
*   Load a glyph into the glyph slot of a face object.
*
* @inout:
*   face ::
*     A handle to the target face object where the glyph is loaded.
*
* @input:
*   glyph_index ::
*     The index of the glyph in the font file.  For CID-keyed fonts
*     (either in PS or in CFF format) this argument specifies the CID
*     value.
*
*   load_flags ::
*     A flag indicating what to load for this glyph.  The @FT_LOAD_XXX
*     flags can be used to control the glyph loading process (e.g.,
*     whether the outline should be scaled, whether to load bitmaps or
*     not, whether to hint the outline, etc).
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   For proper scaling and hinting, the active @FT_Size object owned by
*   the face has to be meaningfully initialized by calling
*   @FT_Set_Char_Size before this function, for example.  The loaded
*   glyph may be transformed.  See @FT_Set_Transform for the details.
*
*   For subsetted CID-keyed fonts, `FT_Err_Invalid_Argument` is returned
*   for invalid CID values (that is, for CID values that don't have a
*   corresponding glyph in the font).  See the discussion of the
*   @FT_FACE_FLAG_CID_KEYED flag for more details.
*
*   If you receive `FT_Err_Glyph_Too_Big`, try getting the glyph outline
*   at EM size, then scale it manually and fill it as a graphics
*   operation.
*/
FT_Load_Glyph :: (face: FT_Face, glyph_index: FT_UInt, load_flags: FT_Int32) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Load_Char
*
* @description:
*   Load a glyph into the glyph slot of a face object, accessed by its
*   character code.
*
* @inout:
*   face ::
*     A handle to a target face object where the glyph is loaded.
*
* @input:
*   char_code ::
*     The glyph's character code, according to the current charmap used in
*     the face.
*
*   load_flags ::
*     A flag indicating what to load for this glyph.  The @FT_LOAD_XXX
*     constants can be used to control the glyph loading process (e.g.,
*     whether the outline should be scaled, whether to load bitmaps or
*     not, whether to hint the outline, etc).
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function simply calls @FT_Get_Char_Index and @FT_Load_Glyph.
*
*   Many fonts contain glyphs that can't be loaded by this function since
*   its glyph indices are not listed in any of the font's charmaps.
*
*   If no active cmap is set up (i.e., `face->charmap` is zero), the call
*   to @FT_Get_Char_Index is omitted, and the function behaves identically
*   to @FT_Load_Glyph.
*/
FT_Load_Char :: (face: FT_Face, char_code: FT_ULong, load_flags: FT_Int32) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Transform
*
* @description:
*   Set the transformation that is applied to glyph images when they are
*   loaded into a glyph slot through @FT_Load_Glyph.
*
* @inout:
*   face ::
*     A handle to the source face object.
*
* @input:
*   matrix ::
*     A pointer to the transformation's 2x2 matrix.  Use `NULL` for the
*     identity matrix.
*   delta ::
*     A pointer to the translation vector.  Use `NULL` for the null
*     vector.
*
* @note:
*   This function is provided as a convenience, but keep in mind that
*   @FT_Matrix coefficients are only 16.16 fixed-point values, which can
*   limit the accuracy of the results.  Using floating-point computations
*   to perform the transform directly in client code instead will always
*   yield better numbers.
*
*   The transformation is only applied to scalable image formats after the
*   glyph has been loaded.  It means that hinting is unaltered by the
*   transformation and is performed on the character size given in the
*   last call to @FT_Set_Char_Size or @FT_Set_Pixel_Sizes.
*
*   Note that this also transforms the `face.glyph.advance` field, but
*   **not** the values in `face.glyph.metrics`.
*/
FT_Set_Transform :: (face: FT_Face, matrix: *FT_Matrix, delta: *FT_Vector) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Transform
*
* @description:
*   Return the transformation that is applied to glyph images when they
*   are loaded into a glyph slot through @FT_Load_Glyph.  See
*   @FT_Set_Transform for more details.
*
* @input:
*   face ::
*     A handle to the source face object.
*
* @output:
*   matrix ::
*     A pointer to a transformation's 2x2 matrix.  Set this to NULL if you
*     are not interested in the value.
*
*   delta ::
*     A pointer to a translation vector.  Set this to NULL if you are not
*     interested in the value.
*
* @since:
*   2.11
*
*/
FT_Get_Transform :: (face: FT_Face, matrix: *FT_Matrix, delta: *FT_Vector) #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_Render_Mode
*
* @description:
*   Render modes supported by FreeType~2.  Each mode corresponds to a
*   specific type of scanline conversion performed on the outline.
*
*   For bitmap fonts and embedded bitmaps the `bitmap->pixel_mode` field
*   in the @FT_GlyphSlotRec structure gives the format of the returned
*   bitmap.
*
*   All modes except @FT_RENDER_MODE_MONO use 256 levels of opacity,
*   indicating pixel coverage.  Use linear alpha blending and gamma
*   correction to correctly render non-monochrome glyph bitmaps onto a
*   surface; see @FT_Render_Glyph.
*
*   The @FT_RENDER_MODE_SDF is a special render mode that uses up to 256
*   distance values, indicating the signed distance from the grid position
*   to the nearest outline.
*
* @values:
*   FT_RENDER_MODE_NORMAL ::
*     Default render mode; it corresponds to 8-bit anti-aliased bitmaps.
*
*   FT_RENDER_MODE_LIGHT ::
*     This is equivalent to @FT_RENDER_MODE_NORMAL.  It is only defined as
*     a separate value because render modes are also used indirectly to
*     define hinting algorithm selectors.  See @FT_LOAD_TARGET_XXX for
*     details.
*
*   FT_RENDER_MODE_MONO ::
*     This mode corresponds to 1-bit bitmaps (with 2~levels of opacity).
*
*   FT_RENDER_MODE_LCD ::
*     This mode corresponds to horizontal RGB and BGR subpixel displays
*     like LCD screens.  It produces 8-bit bitmaps that are 3~times the
*     width of the original glyph outline in pixels, and which use the
*     @FT_PIXEL_MODE_LCD mode.
*
*   FT_RENDER_MODE_LCD_V ::
*     This mode corresponds to vertical RGB and BGR subpixel displays
*     (like PDA screens, rotated LCD displays, etc.).  It produces 8-bit
*     bitmaps that are 3~times the height of the original glyph outline in
*     pixels and use the @FT_PIXEL_MODE_LCD_V mode.
*
*   FT_RENDER_MODE_SDF ::
*     The positive (unsigned) 8-bit bitmap values can be converted to the
*     single-channel signed distance field (SDF) by subtracting 128, with
*     the positive and negative results corresponding to the inside and
*     the outside of a glyph contour, respectively.  The distance units are
*     arbitrarily determined by an adjustable @spread property.
*
* @note:
*   The selected render mode only affects scalable vector glyphs of a font.
*   Embedded bitmaps often have a different pixel mode like
*   @FT_PIXEL_MODE_MONO.  You can use @FT_Bitmap_Convert to transform them
*   into 8-bit pixmaps.
*
*/
FT_Render_Mode_ :: enum u32 {
    NORMAL :: 0;
    LIGHT  :: 1;
    MONO   :: 2;
    LCD    :: 3;
    LCD_V  :: 4;
    SDF    :: 5;

    MAX    :: 6;

    FT_RENDER_MODE_NORMAL :: NORMAL;
    FT_RENDER_MODE_LIGHT  :: LIGHT;
    FT_RENDER_MODE_MONO   :: MONO;
    FT_RENDER_MODE_LCD    :: LCD;
    FT_RENDER_MODE_LCD_V  :: LCD_V;
    FT_RENDER_MODE_SDF    :: SDF;

    FT_RENDER_MODE_MAX    :: MAX;
}

FT_Render_Mode :: FT_Render_Mode_;

/**************************************************************************
*
* @function:
*   FT_Render_Glyph
*
* @description:
*   Convert a given glyph image to a bitmap.  It does so by inspecting the
*   glyph image format, finding the relevant renderer, and invoking it.
*
* @inout:
*   slot ::
*     A handle to the glyph slot containing the image to convert.
*
* @input:
*   render_mode ::
*     The render mode used to render the glyph image into a bitmap.  See
*     @FT_Render_Mode for a list of possible values.
*
*     If @FT_RENDER_MODE_NORMAL is used, a previous call of @FT_Load_Glyph
*     with flag @FT_LOAD_COLOR makes `FT_Render_Glyph` provide a default
*     blending of colored glyph layers associated with the current glyph
*     slot (provided the font contains such layers) instead of rendering
*     the glyph slot's outline.  This is an experimental feature; see
*     @FT_LOAD_COLOR for more information.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   When FreeType outputs a bitmap of a glyph, it really outputs an alpha
*   coverage map.  If a pixel is completely covered by a filled-in
*   outline, the bitmap contains 0xFF at that pixel, meaning that
*   0xFF/0xFF fraction of that pixel is covered, meaning the pixel is 100%
*   black (or 0% bright).  If a pixel is only 50% covered (value 0x80),
*   the pixel is made 50% black (50% bright or a middle shade of grey).
*   0% covered means 0% black (100% bright or white).
*
*   On high-DPI screens like on smartphones and tablets, the pixels are so
*   small that their chance of being completely covered and therefore
*   completely black are fairly good.  On the low-DPI screens, however,
*   the situation is different.  The pixels are too large for most of the
*   details of a glyph and shades of gray are the norm rather than the
*   exception.
*
*   This is relevant because all our screens have a second problem: they
*   are not linear.  1~+~1 is not~2.  Twice the value does not result in
*   twice the brightness.  When a pixel is only 50% covered, the coverage
*   map says 50% black, and this translates to a pixel value of 128 when
*   you use 8~bits per channel (0-255).  However, this does not translate
*   to 50% brightness for that pixel on our sRGB and gamma~2.2 screens.
*   Due to their non-linearity, they dwell longer in the darks and only a
*   pixel value of about 186 results in 50% brightness -- 128 ends up too
*   dark on both bright and dark backgrounds.  The net result is that dark
*   text looks burnt-out, pixely and blotchy on bright background, bright
*   text too frail on dark backgrounds, and colored text on colored
*   background (for example, red on green) seems to have dark halos or
*   'dirt' around it.  The situation is especially ugly for diagonal stems
*   like in 'w' glyph shapes where the quality of FreeType's anti-aliasing
*   depends on the correct display of grays.  On high-DPI screens where
*   smaller, fully black pixels reign supreme, this doesn't matter, but on
*   our low-DPI screens with all the gray shades, it does.  0% and 100%
*   brightness are the same things in linear and non-linear space, just
*   all the shades in-between aren't.
*
*   The blending function for placing text over a background is
*
*   ```
*     dst = alpha * src + (1 - alpha) * dst    ,
*   ```
*
*   which is known as the OVER operator.
*
*   To correctly composite an anti-aliased pixel of a glyph onto a
*   surface,
*
*   1. take the foreground and background colors (e.g., in sRGB space)
*      and apply gamma to get them in a linear space,
*
*   2. use OVER to blend the two linear colors using the glyph pixel
*      as the alpha value (remember, the glyph bitmap is an alpha coverage
*      bitmap), and
*
*   3. apply inverse gamma to the blended pixel and write it back to
*      the image.
*
*   Internal testing at Adobe found that a target inverse gamma of~1.8 for
*   step~3 gives good results across a wide range of displays with an sRGB
*   gamma curve or a similar one.
*
*   This process can cost performance.  There is an approximation that
*   does not need to know about the background color; see
*   https://web.archive.org/web/20211019204945/https://bel.fi/alankila/lcd/
*   and
*   https://web.archive.org/web/20210211002939/https://bel.fi/alankila/lcd/alpcor.html
*   for details.
*
*   **ATTENTION**: Linear blending is even more important when dealing
*   with subpixel-rendered glyphs to prevent color-fringing!  A
*   subpixel-rendered glyph must first be filtered with a filter that
*   gives equal weight to the three color primaries and does not exceed a
*   sum of 0x100, see section @lcd_rendering.  Then the only difference to
*   gray linear blending is that subpixel-rendered linear blending is done
*   3~times per pixel: red foreground subpixel to red background subpixel
*   and so on for green and blue.
*/
FT_Render_Glyph :: (slot: FT_GlyphSlot, render_mode: FT_Render_Mode) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_Kerning_Mode
*
* @description:
*   An enumeration to specify the format of kerning values returned by
*   @FT_Get_Kerning.
*
* @values:
*   FT_KERNING_DEFAULT ::
*     Return grid-fitted kerning distances in 26.6 fractional pixels.
*
*   FT_KERNING_UNFITTED ::
*     Return un-grid-fitted kerning distances in 26.6 fractional pixels.
*
*   FT_KERNING_UNSCALED ::
*     Return the kerning vector in original font units.
*
* @note:
*   `FT_KERNING_DEFAULT` returns full pixel values; it also makes FreeType
*   heuristically scale down kerning distances at small ppem values so
*   that they don't become too big.
*
*   Both `FT_KERNING_DEFAULT` and `FT_KERNING_UNFITTED` use the current
*   horizontal scaling factor (as set e.g. with @FT_Set_Char_Size) to
*   convert font units to pixels.
*/
FT_Kerning_Mode_ :: enum u32 {
    DEFAULT  :: 0;
    UNFITTED :: 1;
    UNSCALED :: 2;

    FT_KERNING_DEFAULT  :: DEFAULT;
    FT_KERNING_UNFITTED :: UNFITTED;
    FT_KERNING_UNSCALED :: UNSCALED;
}

FT_Kerning_Mode :: FT_Kerning_Mode_;

/**************************************************************************
*
* @function:
*   FT_Get_Kerning
*
* @description:
*   Return the kerning vector between two glyphs of the same face.
*
* @input:
*   face ::
*     A handle to a source face object.
*
*   left_glyph ::
*     The index of the left glyph in the kern pair.
*
*   right_glyph ::
*     The index of the right glyph in the kern pair.
*
*   kern_mode ::
*     See @FT_Kerning_Mode for more information.  Determines the scale and
*     dimension of the returned kerning vector.
*
* @output:
*   akerning ::
*     The kerning vector.  This is either in font units, fractional pixels
*     (26.6 format), or pixels for scalable formats, and in pixels for
*     fixed-sizes formats.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Only horizontal layouts (left-to-right & right-to-left) are supported
*   by this method.  Other layouts, or more sophisticated kernings, are
*   out of the scope of this API function -- they can be implemented
*   through format-specific interfaces.
*
*   Note that, for TrueType and OpenType fonts only, this can extract data
*   from both the 'kern' table and the basic, pair-wise kerning feature
*   from the GPOS table (with `TT_CONFIG_OPTION_GPOS_KERNING` enabled),
*   though FreeType does not support the more advanced GPOS layout
*   features; use a library like HarfBuzz for those instead.  If a font
*   has both a 'kern' table and kern features of a GPOS table, the 'kern'
*   table will be used.
*
*   Also note for right-to-left scripts, the functionality may differ for
*   fonts with GPOS tables vs. 'kern' tables.  For GPOS, right-to-left
*   fonts typically use both a placement offset and an advance for pair
*   positioning, which this API does not support, so it would output
*   kerning values of zero; though if the right-to-left font used only
*   advances in GPOS pair positioning, then this API could output kerning
*   values for it, but it would use `left_glyph` to mean the first glyph
*   for that case.  Whereas 'kern' tables are always advance-only and
*   always store the left glyph first.
*
*   Use @FT_HAS_KERNING to find out whether a font has data that can be
*   extracted with `FT_Get_Kerning`.
*/
FT_Get_Kerning :: (face: FT_Face, left_glyph: FT_UInt, right_glyph: FT_UInt, kern_mode: FT_UInt, akerning: *FT_Vector) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Track_Kerning
*
* @description:
*   Return the track kerning for a given face object at a given size.
*
* @input:
*   face ::
*     A handle to a source face object.
*
*   point_size ::
*     The point size in 16.16 fractional points.
*
*   degree ::
*     The degree of tightness.  Increasingly negative values represent
*     tighter track kerning, while increasingly positive values represent
*     looser track kerning.  Value zero means no track kerning.
*
* @output:
*   akerning ::
*     The kerning in 16.16 fractional points, to be uniformly applied
*     between all glyphs.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Currently, only the Type~1 font driver supports track kerning, using
*   data from AFM files (if attached with @FT_Attach_File or
*   @FT_Attach_Stream).
*
*   Only very few AFM files come with track kerning data; please refer to
*   Adobe's AFM specification for more details.
*/
FT_Get_Track_Kerning :: (face: FT_Face, point_size: FT_Fixed, degree: FT_Int, akerning: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Select_Charmap
*
* @description:
*   Select a given charmap by its encoding tag (as listed in
*   `freetype.h`).
*
* @inout:
*   face ::
*     A handle to the source face object.
*
* @input:
*   encoding ::
*     A handle to the selected encoding.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function returns an error if no charmap in the face corresponds
*   to the encoding queried here.
*
*   Because many fonts contain more than a single cmap for Unicode
*   encoding, this function has some special code to select the one that
*   covers Unicode best ('best' in the sense that a UCS-4 cmap is
*   preferred to a UCS-2 cmap).  It is thus preferable to @FT_Set_Charmap
*   in this case.
*/
FT_Select_Charmap :: (face: FT_Face, encoding: FT_Encoding) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Charmap
*
* @description:
*   Select a given charmap for character code to glyph index mapping.
*
* @inout:
*   face ::
*     A handle to the source face object.
*
* @input:
*   charmap ::
*     A handle to the selected charmap.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function returns an error if the charmap is not part of the face
*   (i.e., if it is not listed in the `face->charmaps` table).
*
*   It also fails if an OpenType type~14 charmap is selected (which
*   doesn't map character codes to glyph indices at all).
*/
FT_Set_Charmap :: (face: FT_Face, charmap: FT_CharMap) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Charmap_Index
*
* @description:
*   Retrieve index of a given charmap.
*
* @input:
*   charmap ::
*     A handle to a charmap.
*
* @return:
*   The index into the array of character maps within the face to which
*   `charmap` belongs.  If an error occurs, -1 is returned.
*
*/
FT_Get_Charmap_Index :: (charmap: FT_CharMap) -> FT_Int #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Char_Index
*
* @description:
*   Return the glyph index of a given character code.  This function uses
*   the currently selected charmap to do the mapping.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   charcode ::
*     The character code.
*
* @return:
*   The glyph index.  0~means 'undefined character code'.
*
* @note:
*   If you use FreeType to manipulate the contents of font files directly,
*   be aware that the glyph index returned by this function doesn't always
*   correspond to the internal indices used within the file.  This is done
*   to ensure that value~0 always corresponds to the 'missing glyph'.  If
*   the first glyph is not named '.notdef', then for Type~1 and Type~42
*   fonts, '.notdef' will be moved into the glyph ID~0 position, and
*   whatever was there will be moved to the position '.notdef' had.  For
*   Type~1 fonts, if there is no '.notdef' glyph at all, then one will be
*   created at index~0 and whatever was there will be moved to the last
*   index -- Type~42 fonts are considered invalid under this condition.
*/
FT_Get_Char_Index :: (face: FT_Face, charcode: FT_ULong) -> FT_UInt #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_First_Char
*
* @description:
*   Return the first character code in the current charmap of a given
*   face, together with its corresponding glyph index.
*
* @input:
*   face ::
*     A handle to the source face object.
*
* @output:
*   agindex ::
*     Glyph index of first character code.  0~if charmap is empty.
*
* @return:
*   The charmap's first character code.
*
* @note:
*   You should use this function together with @FT_Get_Next_Char to parse
*   all character codes available in a given charmap.  The code should
*   look like this:
*
*   ```
*     FT_ULong  charcode;
*     FT_UInt   gindex;
*
*
*     charcode = FT_Get_First_Char( face, &gindex );
*     while ( gindex != 0 )
*     {
*       ... do something with (charcode,gindex) pair ...
*
*       charcode = FT_Get_Next_Char( face, charcode, &gindex );
*     }
*   ```
*
*   Be aware that character codes can have values up to 0xFFFFFFFF; this
*   might happen for non-Unicode or malformed cmaps.  However, even with
*   regular Unicode encoding, so-called 'last resort fonts' (using SFNT
*   cmap format 13, see function @FT_Get_CMap_Format) normally have
*   entries for all Unicode characters up to 0x1FFFFF, which can cause *a
*   lot* of iterations.
*
*   Note that `*agindex` is set to~0 if the charmap is empty.  The result
*   itself can be~0 in two cases: if the charmap is empty or if the
*   value~0 is the first valid character code.
*/
FT_Get_First_Char :: (face: FT_Face, agindex: *FT_UInt) -> FT_ULong #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Next_Char
*
* @description:
*   Return the next character code in the current charmap of a given face
*   following the value `char_code`, as well as the corresponding glyph
*   index.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   char_code ::
*     The starting character code.
*
* @output:
*   agindex ::
*     Glyph index of next character code.  0~if charmap is empty.
*
* @return:
*   The charmap's next character code.
*
* @note:
*   You should use this function with @FT_Get_First_Char to walk over all
*   character codes available in a given charmap.  See the note for that
*   function for a simple code example.
*
*   Note that `*agindex` is set to~0 when there are no more codes in the
*   charmap.
*/
FT_Get_Next_Char :: (face: FT_Face, char_code: FT_ULong, agindex: *FT_UInt) -> FT_ULong #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_Properties
*
* @description:
*   Set or override certain (library or module-wide) properties on a
*   face-by-face basis.  Useful for finer-grained control and avoiding
*   locks on shared structures (threads can modify their own faces as they
*   see fit).
*
*   Contrary to @FT_Property_Set, this function uses @FT_Parameter so that
*   you can pass multiple properties to the target face in one call.  Note
*   that only a subset of the available properties can be controlled.
*
*   * @FT_PARAM_TAG_STEM_DARKENING (stem darkening, corresponding to the
*     property `no-stem-darkening` provided by the 'autofit', 'cff',
*     'type1', and 't1cid' modules; see @no-stem-darkening).
*
*   * @FT_PARAM_TAG_RANDOM_SEED (seed value for the CFF, Type~1, and CID
*     'random' operator, corresponding to the `random-seed` property
*     provided by the 'cff', 'type1', and 't1cid' modules; see
*     @random-seed).
*
*   * @FT_PARAM_TAG_LCD_FILTER_WEIGHTS (no longer supported).
*
*   Pass `NULL` as `data` in @FT_Parameter for a given tag to reset the
*   option and use the library or module default again.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   num_properties ::
*     The number of properties that follow.
*
*   properties ::
*     A handle to an @FT_Parameter array with `num_properties` elements.
*
* @return:
*   FreeType error code.  0~means success.
*
* @example:
*   Here is an example that sets three properties.  You must define
*   `FT_CONFIG_OPTION_SUBPIXEL_RENDERING` to make the LCD filter examples
*   work.
*
*   ```
*     FT_Parameter         property1;
*     FT_Bool              darken_stems = 1;
*
*     FT_Parameter         property2;
*     FT_Int32             random_seed = 314159265;
*
*     FT_Parameter         properties[2] = { property1,
*                                            property2 };
*
*
*     property1.tag  = FT_PARAM_TAG_STEM_DARKENING;
*     property1.data = &darken_stems;
*
*     property2.tag  = FT_PARAM_TAG_RANDOM_SEED;
*     property2.data = &random_seed;
*
*     FT_Face_Properties( face, 3, properties );
*   ```
*
*   The next example resets a single property to its default value.
*
*   ```
*     FT_Parameter  property;
*
*
*     property.tag  = FT_PARAM_TAG_STEM_DARKENING;
*     property.data = NULL;
*
*     FT_Face_Properties( face, 1, &property );
*   ```
*
* @since:
*   2.8
*
*/
FT_Face_Properties :: (face: FT_Face, num_properties: FT_UInt, properties: *FT_Parameter) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Name_Index
*
* @description:
*   Return the glyph index of a given glyph name.  This only works
*   for those faces where @FT_HAS_GLYPH_NAMES returns true.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   glyph_name ::
*     The glyph name.
*
* @return:
*   The glyph index.  0~means 'undefined character code'.
*
* @note:
*   Acceptable glyph names might come from the [Adobe Glyph
*   List](https://github.com/adobe-type-tools/agl-aglfn).  See
*   @FT_Get_Glyph_Name for the inverse functionality.
*
*   This function has limited capabilities if the config macro
*   `FT_CONFIG_OPTION_POSTSCRIPT_NAMES` is not defined in `ftoption.h`:
*   It then works only for fonts that actually embed glyph names (which
*   many recent OpenType fonts do not).
*/
FT_Get_Name_Index :: (face: FT_Face, glyph_name: *FT_String) -> FT_UInt #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Glyph_Name
*
* @description:
*   Retrieve the ASCII name of a given glyph in a face.  This only works
*   for those faces where @FT_HAS_GLYPH_NAMES returns true.
*
* @input:
*   face ::
*     A handle to a source face object.
*
*   glyph_index ::
*     The glyph index.
*
*   buffer_max ::
*     The maximum number of bytes available in the buffer.
*
* @output:
*   buffer ::
*     A pointer to a target buffer where the name is copied to.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   An error is returned if the face doesn't provide glyph names or if the
*   glyph index is invalid.  In all cases of failure, the first byte of
*   `buffer` is set to~0 to indicate an empty name.
*
*   The glyph name is truncated to fit within the buffer if it is too
*   long.  The returned string is always zero-terminated.
*
*   Be aware that FreeType reorders glyph indices internally so that glyph
*   index~0 always corresponds to the 'missing glyph' (called '.notdef').
*
*   This function has limited capabilities if the config macro
*   `FT_CONFIG_OPTION_POSTSCRIPT_NAMES` is not defined in `ftoption.h`:
*   It then works only for fonts that actually embed glyph names (which
*   many recent OpenType fonts do not).
*/
FT_Get_Glyph_Name :: (face: FT_Face, glyph_index: FT_UInt, buffer: FT_Pointer, buffer_max: FT_UInt) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Postscript_Name
*
* @description:
*   Retrieve the ASCII PostScript name of a given face, if available.
*   This only works with PostScript, TrueType, and OpenType fonts.
*
* @input:
*   face ::
*     A handle to the source face object.
*
* @return:
*   A pointer to the face's PostScript name.  `NULL` if unavailable.
*
* @note:
*   The returned pointer is owned by the face and is destroyed with it.
*
*   For variation fonts, this string changes if you select a different
*   instance, and you have to call `FT_Get_PostScript_Name` again to
*   retrieve it.  FreeType follows Adobe TechNote #5902, 'Generating
*   PostScript Names for Fonts Using OpenType Font Variations'.
*
*     https://download.macromedia.com/pub/developer/opentype/tech-notes/5902.AdobePSNameGeneration.html
*
*   [Since 2.9] Special PostScript names for named instances are only
*   returned if the named instance is set with @FT_Set_Named_Instance (and
*   the font has corresponding entries in its 'fvar' table or is the
*   default named instance).  If @FT_IS_VARIATION returns true, the
*   algorithmically derived PostScript name is provided, not looking up
*   special entries for named instances.
*/
FT_Get_Postscript_Name :: (face: FT_Face) -> *s8 #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_SubGlyph_Info
*
* @description:
*   Retrieve a description of a given subglyph.  Only use it if
*   `glyph->format` is @FT_GLYPH_FORMAT_COMPOSITE; an error is returned
*   otherwise.
*
* @input:
*   glyph ::
*     The source glyph slot.
*
*   sub_index ::
*     The index of the subglyph.  Must be less than
*     `glyph->num_subglyphs`.
*
* @output:
*   p_index ::
*     The glyph index of the subglyph.
*
*   p_flags ::
*     The subglyph flags, see @FT_SUBGLYPH_FLAG_XXX.
*
*   p_arg1 ::
*     The subglyph's first argument (if any).
*
*   p_arg2 ::
*     The subglyph's second argument (if any).
*
*   p_transform ::
*     The subglyph transformation (if any).
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The values of `*p_arg1`, `*p_arg2`, and `*p_transform` must be
*   interpreted depending on the flags returned in `*p_flags`.  See the
*   OpenType specification for details.
*
*     https://learn.microsoft.com/typography/opentype/spec/glyf#composite-glyph-description
*
*/
FT_Get_SubGlyph_Info :: (glyph: FT_GlyphSlot, sub_index: FT_UInt, p_index: *FT_Int, p_flags: *FT_UInt, p_arg1: *FT_Int, p_arg2: *FT_Int, p_transform: *FT_Matrix) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_FSType_Flags
*
* @description:
*   Return the `fsType` flags for a font.
*
* @input:
*   face ::
*     A handle to the source face object.
*
* @return:
*   The `fsType` flags, see @FT_FSTYPE_XXX.
*
* @note:
*   Use this function rather than directly reading the `fs_type` field in
*   the @PS_FontInfoRec structure, which is only guaranteed to return the
*   correct results for Type~1 fonts.
*
* @since:
*   2.3.8
*
*/
FT_Get_FSType_Flags :: (face: FT_Face) -> FT_UShort #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_GetCharVariantIndex
*
* @description:
*   Return the glyph index of a given character code as modified by the
*   variation selector.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   charcode ::
*     The character code point in Unicode.
*
*   variantSelector ::
*     The Unicode code point of the variation selector.
*
* @return:
*   The glyph index.  0~means either 'undefined character code', or
*   'undefined selector code', or 'no variation selector cmap subtable',
*   or 'current CharMap is not Unicode'.
*
* @note:
*   If you use FreeType to manipulate the contents of font files directly,
*   be aware that the glyph index returned by this function doesn't always
*   correspond to the internal indices used within the file.  This is done
*   to ensure that value~0 always corresponds to the 'missing glyph'.
*
*   This function is only meaningful if
*     a) the font has a variation selector cmap sub table, and
*     b) the current charmap has a Unicode encoding.
*
* @since:
*   2.3.6
*
*/
FT_Face_GetCharVariantIndex :: (face: FT_Face, charcode: FT_ULong, variantSelector: FT_ULong) -> FT_UInt #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_GetCharVariantIsDefault
*
* @description:
*   Check whether this variation of this Unicode character is the one to
*   be found in the charmap.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   charcode ::
*     The character codepoint in Unicode.
*
*   variantSelector ::
*     The Unicode codepoint of the variation selector.
*
* @return:
*   1~if found in the standard (Unicode) cmap, 0~if found in the variation
*   selector cmap, or -1 if it is not a variation.
*
* @note:
*   This function is only meaningful if the font has a variation selector
*   cmap subtable.
*
* @since:
*   2.3.6
*
*/
FT_Face_GetCharVariantIsDefault :: (face: FT_Face, charcode: FT_ULong, variantSelector: FT_ULong) -> FT_Int #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_GetVariantSelectors
*
* @description:
*   Return a zero-terminated list of Unicode variation selectors found in
*   the font.
*
* @input:
*   face ::
*     A handle to the source face object.
*
* @return:
*   A pointer to an array of selector code points, or `NULL` if there is
*   no valid variation selector cmap subtable.
*
* @note:
*   The last item in the array is~0; the array is owned by the @FT_Face
*   object but can be overwritten or released on the next call to a
*   FreeType function.
*
* @since:
*   2.3.6
*
*/
FT_Face_GetVariantSelectors :: (face: FT_Face) -> *FT_UInt32 #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_GetVariantsOfChar
*
* @description:
*   Return a zero-terminated list of Unicode variation selectors found for
*   the specified character code.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   charcode ::
*     The character codepoint in Unicode.
*
* @return:
*   A pointer to an array of variation selector code points that are
*   active for the given character, or `NULL` if the corresponding list is
*   empty.
*
* @note:
*   The last item in the array is~0; the array is owned by the @FT_Face
*   object but can be overwritten or released on the next call to a
*   FreeType function.
*
* @since:
*   2.3.6
*
*/
FT_Face_GetVariantsOfChar :: (face: FT_Face, charcode: FT_ULong) -> *FT_UInt32 #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_GetCharsOfVariant
*
* @description:
*   Return a zero-terminated list of Unicode character codes found for the
*   specified variation selector.
*
* @input:
*   face ::
*     A handle to the source face object.
*
*   variantSelector ::
*     The variation selector code point in Unicode.
*
* @return:
*   A list of all the code points that are specified by this selector
*   (both default and non-default codes are returned) or `NULL` if there
*   is no valid cmap or the variation selector is invalid.
*
* @note:
*   The last item in the array is~0; the array is owned by the @FT_Face
*   object but can be overwritten or released on the next call to a
*   FreeType function.
*
* @since:
*   2.3.6
*
*/
FT_Face_GetCharsOfVariant :: (face: FT_Face, variantSelector: FT_ULong) -> *FT_UInt32 #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_MulDiv
*
* @description:
*   Compute `(a*b)/c` with maximum accuracy, using a 64-bit intermediate
*   integer whenever necessary.
*
*   This function isn't necessarily as fast as some processor-specific
*   operations, but is at least completely portable.
*
* @input:
*   a ::
*     The first multiplier.
*
*   b ::
*     The second multiplier.
*
*   c ::
*     The divisor.
*
* @return:
*   The result of `(a*b)/c`.  This function never traps when trying to
*   divide by zero; it simply returns 'MaxInt' or 'MinInt' depending on
*   the signs of `a` and `b`.
*/
FT_MulDiv :: (a: FT_Long, b: FT_Long, c: FT_Long) -> FT_Long #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_MulFix
*
* @description:
*   Compute `(a*b)/0x10000` with maximum accuracy.  Its main use is to
*   multiply a given value by a 16.16 fixed-point factor.
*
* @input:
*   a ::
*     The first multiplier.
*
*   b ::
*     The second multiplier.  Use a 16.16 factor here whenever possible
*     (see note below).
*
* @return:
*   The result of `(a*b)/0x10000`.
*
* @note:
*   This function has been optimized for the case where the absolute value
*   of `a` is less than 2048, and `b` is a 16.16 scaling factor.  As this
*   happens mainly when scaling from notional units to fractional pixels
*   in FreeType, it resulted in noticeable speed improvements between
*   versions 2.x and 1.x.
*
*   As a conclusion, always try to place a 16.16 factor as the _second_
*   argument of this function; this can make a great difference.
*/
FT_MulFix :: (a: FT_Long, b: FT_Long) -> FT_Long #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_DivFix
*
* @description:
*   Compute `(a*0x10000)/b` with maximum accuracy.  Its main use is to
*   divide a given value by a 16.16 fixed-point factor.
*
* @input:
*   a ::
*     The numerator.
*
*   b ::
*     The denominator.  Use a 16.16 factor here.
*
* @return:
*   The result of `(a*0x10000)/b`.
*/
FT_DivFix :: (a: FT_Long, b: FT_Long) -> FT_Long #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_RoundFix
*
* @description:
*   Round a 16.16 fixed number.
*
* @input:
*   a ::
*     The number to be rounded.
*
* @return:
*   `a` rounded to the nearest 16.16 fixed integer, halfway cases away
*   from zero.
*
* @note:
*   The function uses wrap-around arithmetic.
*/
FT_RoundFix :: (a: FT_Fixed) -> FT_Fixed #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_CeilFix
*
* @description:
*   Compute the smallest following integer of a 16.16 fixed number.
*
* @input:
*   a ::
*     The number for which the ceiling function is to be computed.
*
* @return:
*   `a` rounded towards plus infinity.
*
* @note:
*   The function uses wrap-around arithmetic.
*/
FT_CeilFix :: (a: FT_Fixed) -> FT_Fixed #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_FloorFix
*
* @description:
*   Compute the largest previous integer of a 16.16 fixed number.
*
* @input:
*   a ::
*     The number for which the floor function is to be computed.
*
* @return:
*   `a` rounded towards minus infinity.
*/
FT_FloorFix :: (a: FT_Fixed) -> FT_Fixed #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Vector_Transform
*
* @description:
*   Transform a single vector through a 2x2 matrix.
*
* @inout:
*   vector ::
*     The target vector to transform.
*
* @input:
*   matrix ::
*     A pointer to the source 2x2 matrix.
*
* @note:
*   The result is undefined if either `vector` or `matrix` is invalid.
*/
FT_Vector_Transform :: (vector: *FT_Vector, matrix: *FT_Matrix) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Library_Version
*
* @description:
*   Return the version of the FreeType library being used.  This is useful
*   when dynamically linking to the library, since one cannot use the
*   macros @FREETYPE_MAJOR, @FREETYPE_MINOR, and @FREETYPE_PATCH.
*
* @input:
*   library ::
*     A source library handle.
*
* @output:
*   amajor ::
*     The major version number.
*
*   aminor ::
*     The minor version number.
*
*   apatch ::
*     The patch version number.
*
* @note:
*   The reason why this function takes a `library` argument is because
*   certain programs implement library initialization in a custom way that
*   doesn't use @FT_Init_FreeType.
*
*   In such cases, the library version might not be available before the
*   library object has been created.
*/
FT_Library_Version :: (library: FT_Library, amajor: *FT_Int, aminor: *FT_Int, apatch: *FT_Int) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_CheckTrueTypePatents
*
* @description:
*   Deprecated, does nothing.
*
* @input:
*   face ::
*     A face handle.
*
* @return:
*   Always returns false.
*
* @note:
*   Since May 2010, TrueType hinting is no longer patented.
*
* @since:
*   2.3.5
*
*/
FT_Face_CheckTrueTypePatents :: (face: FT_Face) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Face_SetUnpatentedHinting
*
* @description:
*   Deprecated, does nothing.
*
* @input:
*   face ::
*     A face handle.
*
*   value ::
*     New boolean setting.
*
* @return:
*   Always returns false.
*
* @note:
*   Since May 2010, TrueType hinting is no longer patented.
*
* @since:
*   2.3.5
*
*/
FT_Face_SetUnpatentedHinting :: (face: FT_Face, value: FT_Bool) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @struct:
*   TT_Header
*
* @description:
*   A structure to model a TrueType font header table.  All fields follow
*   the OpenType specification.  The 64-bit timestamps are stored in
*   two-element arrays `Created` and `Modified`, first the upper then
*   the lower 32~bits.
*/
TT_Header_ :: struct {
    Table_Version:       FT_Fixed;
    Font_Revision:       FT_Fixed;

    CheckSum_Adjust:     FT_Long;
    Magic_Number:        FT_Long;

    Flags:               FT_UShort;
    Units_Per_EM:        FT_UShort;

    Created:             [2] FT_ULong;
    Modified:            [2] FT_ULong;

    xMin:                FT_Short;
    yMin:                FT_Short;
    xMax:                FT_Short;
    yMax:                FT_Short;

    Mac_Style:           FT_UShort;
    Lowest_Rec_PPEM:     FT_UShort;

    Font_Direction:      FT_Short;
    Index_To_Loc_Format: FT_Short;
    Glyph_Data_Format:   FT_Short;

    #scope_module
    _:                   [0] u8 #align 8; // Force TT_Header_ alignment to match the C/C++ equivalent
    #scope_export
}

TT_Header :: TT_Header_;

/**************************************************************************
*
* @struct:
*   TT_HoriHeader
*
* @description:
*   A structure to model a TrueType horizontal header, the 'hhea' table,
*   as well as the corresponding horizontal metrics table, 'hmtx'.
*
* @fields:
*   Version ::
*     The table version.
*
*   Ascender ::
*     The font's ascender, i.e., the distance from the baseline to the
*     top-most of all glyph points found in the font.
*
*     This value is invalid in many fonts, as it is usually set by the
*     font designer, and often reflects only a portion of the glyphs found
*     in the font (maybe ASCII).
*
*     You should use the `sTypoAscender` field of the 'OS/2' table instead
*     if you want the correct one.
*
*   Descender ::
*     The font's descender, i.e., the distance from the baseline to the
*     bottom-most of all glyph points found in the font.  It is negative.
*
*     This value is invalid in many fonts, as it is usually set by the
*     font designer, and often reflects only a portion of the glyphs found
*     in the font (maybe ASCII).
*
*     You should use the `sTypoDescender` field of the 'OS/2' table
*     instead if you want the correct one.
*
*   Line_Gap ::
*     The font's line gap, i.e., the distance to add to the ascender and
*     descender to get the BTB, i.e., the baseline-to-baseline distance
*     for the font.
*
*   advance_Width_Max ::
*     This field is the maximum of all advance widths found in the font.
*     It can be used to compute the maximum width of an arbitrary string
*     of text.
*
*   min_Left_Side_Bearing ::
*     The minimum left side bearing of all glyphs within the font.
*
*   min_Right_Side_Bearing ::
*     The minimum right side bearing of all glyphs within the font.
*
*   xMax_Extent ::
*     The maximum horizontal extent (i.e., the 'width' of a glyph's
*     bounding box) for all glyphs in the font.
*
*   caret_Slope_Rise ::
*     The rise coefficient of the cursor's slope of the cursor
*     (slope=rise/run).
*
*   caret_Slope_Run ::
*     The run coefficient of the cursor's slope.
*
*   caret_Offset ::
*     The cursor's offset for slanted fonts.
*
*   Reserved ::
*     8~reserved bytes.
*
*   metric_Data_Format ::
*     Always~0.
*
*   number_Of_HMetrics ::
*     Number of HMetrics entries in the 'hmtx' table -- this value can be
*     smaller than the total number of glyphs in the font.
*
*   long_metrics ::
*     A pointer into the 'hmtx' table.
*
*   short_metrics ::
*     A pointer into the 'hmtx' table.
*
* @note:
*   For OpenType Font Variations, the values of the following fields can
*   change after a call to @FT_Set_Var_Design_Coordinates (and friends) if
*   the font contains an 'MVAR' table: `caret_Slope_Rise`,
*   `caret_Slope_Run`, and `caret_Offset`.
*/
TT_HoriHeader_ :: struct {
    Version:                FT_Fixed;
    Ascender:               FT_Short;
    Descender:              FT_Short;
    Line_Gap:               FT_Short;

    advance_Width_Max:      FT_UShort; /* advance width maximum */

    min_Left_Side_Bearing:  FT_Short; /* minimum left-sb       */
    min_Right_Side_Bearing: FT_Short; /* minimum right-sb      */
    xMax_Extent:            FT_Short; /* xmax extents          */
    caret_Slope_Rise:       FT_Short;
    caret_Slope_Run:        FT_Short;
    caret_Offset:           FT_Short;

    Reserved:               [4] FT_Short;

    metric_Data_Format:     FT_Short;
    number_Of_HMetrics:     FT_UShort;


    /* The following fields are not defined by the OpenType specification */
    /* but they are used to connect the metrics header to the relevant    */
    /* 'hmtx' table.                                                      */
    long_metrics:           *void;
    short_metrics:          *void;
}

TT_HoriHeader :: TT_HoriHeader_;

/**************************************************************************
*
* @struct:
*   TT_VertHeader
*
* @description:
*   A structure used to model a TrueType vertical header, the 'vhea'
*   table, as well as the corresponding vertical metrics table, 'vmtx'.
*
* @fields:
*   Version ::
*     The table version.
*
*   Ascender ::
*     The font's ascender, i.e., the distance from the baseline to the
*     top-most of all glyph points found in the font.
*
*     This value is invalid in many fonts, as it is usually set by the
*     font designer, and often reflects only a portion of the glyphs found
*     in the font (maybe ASCII).
*
*     You should use the `sTypoAscender` field of the 'OS/2' table instead
*     if you want the correct one.
*
*   Descender ::
*     The font's descender, i.e., the distance from the baseline to the
*     bottom-most of all glyph points found in the font.  It is negative.
*
*     This value is invalid in many fonts, as it is usually set by the
*     font designer, and often reflects only a portion of the glyphs found
*     in the font (maybe ASCII).
*
*     You should use the `sTypoDescender` field of the 'OS/2' table
*     instead if you want the correct one.
*
*   Line_Gap ::
*     The font's line gap, i.e., the distance to add to the ascender and
*     descender to get the BTB, i.e., the baseline-to-baseline distance
*     for the font.
*
*   advance_Height_Max ::
*     This field is the maximum of all advance heights found in the font.
*     It can be used to compute the maximum height of an arbitrary string
*     of text.
*
*   min_Top_Side_Bearing ::
*     The minimum top side bearing of all glyphs within the font.
*
*   min_Bottom_Side_Bearing ::
*     The minimum bottom side bearing of all glyphs within the font.
*
*   yMax_Extent ::
*     The maximum vertical extent (i.e., the 'height' of a glyph's
*     bounding box) for all glyphs in the font.
*
*   caret_Slope_Rise ::
*     The rise coefficient of the cursor's slope of the cursor
*     (slope=rise/run).
*
*   caret_Slope_Run ::
*     The run coefficient of the cursor's slope.
*
*   caret_Offset ::
*     The cursor's offset for slanted fonts.
*
*   Reserved ::
*     8~reserved bytes.
*
*   metric_Data_Format ::
*     Always~0.
*
*   number_Of_VMetrics ::
*     Number of VMetrics entries in the 'vmtx' table -- this value can be
*     smaller than the total number of glyphs in the font.
*
*   long_metrics ::
*     A pointer into the 'vmtx' table.
*
*   short_metrics ::
*     A pointer into the 'vmtx' table.
*
* @note:
*   For OpenType Font Variations, the values of the following fields can
*   change after a call to @FT_Set_Var_Design_Coordinates (and friends) if
*   the font contains an 'MVAR' table: `Ascender`, `Descender`,
*   `Line_Gap`, `caret_Slope_Rise`, `caret_Slope_Run`, and `caret_Offset`.
*/
TT_VertHeader_ :: struct {
    Version:                 FT_Fixed;
    Ascender:                FT_Short;
    Descender:               FT_Short;
    Line_Gap:                FT_Short;

    advance_Height_Max:      FT_UShort; /* advance height maximum */

    min_Top_Side_Bearing:    FT_Short; /* minimum top-sb          */
    min_Bottom_Side_Bearing: FT_Short; /* minimum bottom-sb       */
    yMax_Extent:             FT_Short; /* ymax extents            */
    caret_Slope_Rise:        FT_Short;
    caret_Slope_Run:         FT_Short;
    caret_Offset:            FT_Short;

    Reserved:                [4] FT_Short;

    metric_Data_Format:      FT_Short;
    number_Of_VMetrics:      FT_UShort;


    /* The following fields are not defined by the OpenType specification */
    /* but they are used to connect the metrics header to the relevant    */
    /* 'vmtx' table.                                                      */
    long_metrics:            *void;
    short_metrics:           *void;
}

TT_VertHeader :: TT_VertHeader_;

/**************************************************************************
*
* @struct:
*   TT_OS2
*
* @description:
*   A structure to model a TrueType 'OS/2' table.  All fields comply to
*   the OpenType specification.
*
*   Note that we now support old Mac fonts that do not include an 'OS/2'
*   table.  In this case, the `version` field is always set to 0xFFFF.
*
* @note:
*   For OpenType Font Variations, the values of the following fields can
*   change after a call to @FT_Set_Var_Design_Coordinates (and friends) if
*   the font contains an 'MVAR' table: `sCapHeight`, `sTypoAscender`,
*   `sTypoDescender`, `sTypoLineGap`, `sxHeight`, `usWinAscent`,
*   `usWinDescent`, `yStrikeoutPosition`, `yStrikeoutSize`,
*   `ySubscriptXOffset`, `ySubScriptXSize`, `ySubscriptYOffset`,
*   `ySubscriptYSize`, `ySuperscriptXOffset`, `ySuperscriptXSize`,
*   `ySuperscriptYOffset`, and `ySuperscriptYSize`.
*
*   Possible values for bits in the `ulUnicodeRangeX` fields are given by
*   the @TT_UCR_XXX macros.
*/
TT_OS2_ :: struct {
    version:                 FT_UShort; /* 0x0001 - more or 0xFFFF */
    xAvgCharWidth:           FT_Short;
    usWeightClass:           FT_UShort;
    usWidthClass:            FT_UShort;
    fsType:                  FT_UShort;
    ySubscriptXSize:         FT_Short;
    ySubscriptYSize:         FT_Short;
    ySubscriptXOffset:       FT_Short;
    ySubscriptYOffset:       FT_Short;
    ySuperscriptXSize:       FT_Short;
    ySuperscriptYSize:       FT_Short;
    ySuperscriptXOffset:     FT_Short;
    ySuperscriptYOffset:     FT_Short;
    yStrikeoutSize:          FT_Short;
    yStrikeoutPosition:      FT_Short;
    sFamilyClass:            FT_Short;

    panose:                  [10] FT_Byte;

    ulUnicodeRange1:         FT_ULong; /* Bits 0-31   */
    ulUnicodeRange2:         FT_ULong; /* Bits 32-63  */
    ulUnicodeRange3:         FT_ULong; /* Bits 64-95  */
    ulUnicodeRange4:         FT_ULong; /* Bits 96-127 */

    achVendID:               [4] FT_Char;

    fsSelection:             FT_UShort;
    usFirstCharIndex:        FT_UShort;
    usLastCharIndex:         FT_UShort;
    sTypoAscender:           FT_Short;
    sTypoDescender:          FT_Short;
    sTypoLineGap:            FT_Short;
    usWinAscent:             FT_UShort;
    usWinDescent:            FT_UShort;

    ulCodePageRange1:        FT_ULong; /* Bits 0-31   */
    ulCodePageRange2:        FT_ULong; /* Bits 32-63  */


    /* only version 2 and higher: */
    sxHeight:                FT_Short;
    sCapHeight:              FT_Short;
    usDefaultChar:           FT_UShort;
    usBreakChar:             FT_UShort;
    usMaxContext:            FT_UShort;

    usLowerOpticalPointSize: FT_UShort; /* in twips (1/20 points) */
    usUpperOpticalPointSize: FT_UShort; /* in twips (1/20 points) */

    #scope_module
    _:                       [0] u8 #align 8; // Force TT_OS2_ alignment to match the C/C++ equivalent
    #scope_export
}

TT_OS2 :: TT_OS2_;

/**************************************************************************
*
* @struct:
*   TT_Postscript
*
* @description:
*   A structure to model a TrueType 'post' table.  All fields comply to
*   the OpenType specification.  This structure does not reference a
*   font's PostScript glyph names; use @FT_Get_Glyph_Name to retrieve
*   them.
*
* @note:
*   For OpenType Font Variations, the values of the following fields can
*   change after a call to @FT_Set_Var_Design_Coordinates (and friends) if
*   the font contains an 'MVAR' table: `underlinePosition` and
*   `underlineThickness`.
*/
TT_Postscript_ :: struct {
    FormatType:         FT_Fixed;
    italicAngle:        FT_Fixed;
    underlinePosition:  FT_Short;
    underlineThickness: FT_Short;
    isFixedPitch:       FT_ULong;
    minMemType42:       FT_ULong;
    maxMemType42:       FT_ULong;
    minMemType1:        FT_ULong;
    maxMemType1:        FT_ULong;
}

TT_Postscript :: TT_Postscript_;

/**************************************************************************
*
* @struct:
*   TT_PCLT
*
* @description:
*   A structure to model a TrueType 'PCLT' table.  All fields comply to
*   the OpenType specification.
*/
TT_PCLT_ :: struct {
    Version:             FT_Fixed;
    FontNumber:          FT_ULong;
    Pitch:               FT_UShort;
    xHeight:             FT_UShort;
    Style:               FT_UShort;
    TypeFamily:          FT_UShort;
    CapHeight:           FT_UShort;
    SymbolSet:           FT_UShort;
    TypeFace:            [16] FT_Char;
    CharacterComplement: [8] FT_Char;
    FileName:            [6] FT_Char;
    StrokeWeight:        FT_Char;
    WidthType:           FT_Char;
    SerifStyle:          FT_Byte;
    Reserved:            FT_Byte;

    #scope_module
    _:                   [0] u8 #align 8; // Force TT_PCLT_ alignment to match the C/C++ equivalent
    #scope_export
}

TT_PCLT :: TT_PCLT_;

/**************************************************************************
*
* @struct:
*   TT_MaxProfile
*
* @description:
*   The maximum profile ('maxp') table contains many max values, which can
*   be used to pre-allocate arrays for speeding up glyph loading and
*   hinting.
*
* @fields:
*   version ::
*     The version number.
*
*   numGlyphs ::
*     The number of glyphs in this TrueType font.
*
*   maxPoints ::
*     The maximum number of points in a non-composite TrueType glyph.  See
*     also `maxCompositePoints`.
*
*   maxContours ::
*     The maximum number of contours in a non-composite TrueType glyph.
*     See also `maxCompositeContours`.
*
*   maxCompositePoints ::
*     The maximum number of points in a composite TrueType glyph.  See
*     also `maxPoints`.
*
*   maxCompositeContours ::
*     The maximum number of contours in a composite TrueType glyph.  See
*     also `maxContours`.
*
*   maxZones ::
*     The maximum number of zones used for glyph hinting.
*
*   maxTwilightPoints ::
*     The maximum number of points in the twilight zone used for glyph
*     hinting.
*
*   maxStorage ::
*     The maximum number of elements in the storage area used for glyph
*     hinting.
*
*   maxFunctionDefs ::
*     The maximum number of function definitions in the TrueType bytecode
*     for this font.
*
*   maxInstructionDefs ::
*     The maximum number of instruction definitions in the TrueType
*     bytecode for this font.
*
*   maxStackElements ::
*     The maximum number of stack elements used during bytecode
*     interpretation.
*
*   maxSizeOfInstructions ::
*     The maximum number of TrueType opcodes used for glyph hinting.
*
*   maxComponentElements ::
*     The maximum number of simple (i.e., non-composite) glyphs in a
*     composite glyph.
*
*   maxComponentDepth ::
*     The maximum nesting depth of composite glyphs.
*
* @note:
*   This structure is only used during font loading.
*/
TT_MaxProfile_ :: struct {
    version:               FT_Fixed;
    numGlyphs:             FT_UShort;
    maxPoints:             FT_UShort;
    maxContours:           FT_UShort;
    maxCompositePoints:    FT_UShort;
    maxCompositeContours:  FT_UShort;
    maxZones:              FT_UShort;
    maxTwilightPoints:     FT_UShort;
    maxStorage:            FT_UShort;
    maxFunctionDefs:       FT_UShort;
    maxInstructionDefs:    FT_UShort;
    maxStackElements:      FT_UShort;
    maxSizeOfInstructions: FT_UShort;
    maxComponentElements:  FT_UShort;
    maxComponentDepth:     FT_UShort;

    #scope_module
    _:                     [0] u8 #align 8; // Force TT_MaxProfile_ alignment to match the C/C++ equivalent
    #scope_export
}

TT_MaxProfile :: TT_MaxProfile_;

/**************************************************************************
*
* @enum:
*   FT_Sfnt_Tag
*
* @description:
*   An enumeration to specify indices of SFNT tables loaded and parsed by
*   FreeType during initialization of an SFNT font.  Used in the
*   @FT_Get_Sfnt_Table API function.
*
* @values:
*   FT_SFNT_HEAD ::
*     To access the font's @TT_Header structure.
*
*   FT_SFNT_MAXP ::
*     To access the font's @TT_MaxProfile structure.
*
*   FT_SFNT_OS2 ::
*     To access the font's @TT_OS2 structure.
*
*   FT_SFNT_HHEA ::
*     To access the font's @TT_HoriHeader structure.
*
*   FT_SFNT_VHEA ::
*     To access the font's @TT_VertHeader structure.
*
*   FT_SFNT_POST ::
*     To access the font's @TT_Postscript structure.
*
*   FT_SFNT_PCLT ::
*     To access the font's @TT_PCLT structure.
*/
FT_Sfnt_Tag_ :: enum u32 {
    HEAD :: 0;
    MAXP :: 1;
    OS2  :: 2;
    HHEA :: 3;
    VHEA :: 4;
    POST :: 5;
    PCLT :: 6;

    MAX  :: 7;

    FT_SFNT_HEAD :: HEAD;
    FT_SFNT_MAXP :: MAXP;
    FT_SFNT_OS2  :: OS2;
    FT_SFNT_HHEA :: HHEA;
    FT_SFNT_VHEA :: VHEA;
    FT_SFNT_POST :: POST;
    FT_SFNT_PCLT :: PCLT;

    FT_SFNT_MAX  :: MAX;
}

FT_Sfnt_Tag :: FT_Sfnt_Tag_;

/**************************************************************************
*
* @function:
*   FT_Get_Sfnt_Table
*
* @description:
*   Return a pointer to a given SFNT table stored within a face.
*
* @input:
*   face ::
*     A handle to the source.
*
*   tag ::
*     The index of the SFNT table.
*
* @return:
*   A type-less pointer to the table.  This will be `NULL` in case of
*   error, or if the corresponding table was not found **OR** loaded from
*   the file.
*
*   Use a typecast according to `tag` to access the structure elements.
*
* @note:
*   The table is owned by the face object and disappears with it.
*
*   This function is only useful to access SFNT tables that are loaded by
*   the sfnt, truetype, and opentype drivers.  See @FT_Sfnt_Tag for a
*   list.
*
* @example:
*   Here is an example demonstrating access to the 'vhea' table.
*
*   ```
*     TT_VertHeader*  vert_header;
*
*
*     vert_header =
*       (TT_VertHeader*)FT_Get_Sfnt_Table( face, FT_SFNT_VHEA );
*   ```
*/
FT_Get_Sfnt_Table :: (face: FT_Face, tag: FT_Sfnt_Tag) -> *void #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Load_Sfnt_Table
*
* @description:
*   Load any SFNT font table into client memory.
*
* @input:
*   face ::
*     A handle to the source face.
*
*   tag ::
*     The four-byte tag of the table to load.  Use value~0 if you want to
*     access the whole font file.  Otherwise, you can use one of the
*     definitions found in the @FT_TRUETYPE_TAGS_H file, or forge a new
*     one with @FT_MAKE_TAG.
*
*     [Since 2.14] Use value~1 if you want to access the table directory
*     of the (currently selected) font.
*
*   offset ::
*     The starting offset in the table (or file if tag~==~0).
*
* @output:
*   buffer ::
*     The target buffer address.  The client must ensure that the memory
*     array is big enough to hold the data.
*
* @inout:
*   length ::
*     If the `length` parameter is `NULL`, try to load the whole table.
*     Return an error code if it fails.
*
*     Else, if `*length` is~0, exit immediately while returning the
*     table's (or file) full size in it.
*
*     Else the number of bytes to read from the table or file, from the
*     starting offset.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   If you need to determine the table's length you should first call this
*   function with `*length` set to~0, as in the following example:
*
*   ```
*     FT_ULong  length = 0;
*
*
*     error = FT_Load_Sfnt_Table( face, tag, 0, NULL, &length );
*     if ( error ) { ... table does not exist ... }
*
*     buffer = malloc( length );
*     if ( buffer == NULL ) { ... not enough memory ... }
*
*     error = FT_Load_Sfnt_Table( face, tag, 0, buffer, &length );
*     if ( error ) { ... could not load table ... }
*   ```
*
*   Note that structures like @TT_Header or @TT_OS2 can't be used with
*   this function; they are limited to @FT_Get_Sfnt_Table.  Reason is that
*   those structures depend on the processor architecture, with varying
*   size (e.g. 32bit vs. 64bit) or order (big endian vs. little endian).
*
*/
FT_Load_Sfnt_Table :: (face: FT_Face, tag: FT_ULong, offset: FT_Long, buffer: *FT_Byte, length: *FT_ULong) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Sfnt_Table_Info
*
* @description:
*   Return information on an SFNT table.
*
* @input:
*   face ::
*     A handle to the source face.
*
*   table_index ::
*     The index of an SFNT table.  The function returns
*     FT_Err_Table_Missing for an invalid value.
*
* @inout:
*   tag ::
*     The name tag of the SFNT table.  If the value is `NULL`,
*     `table_index` is ignored, and `length` returns the number of SFNT
*     tables in the font.
*
* @output:
*   length ::
*     The length of the SFNT table (or the number of SFNT tables,
*     depending on `tag`).
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   While parsing fonts, FreeType handles SFNT tables with length zero as
*   missing.
*
*/
FT_Sfnt_Table_Info :: (face: FT_Face, table_index: FT_UInt, tag: *FT_ULong, length: *FT_ULong) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_CMap_Language_ID
*
* @description:
*   Return cmap language ID as specified in the OpenType standard.
*   Definitions of language ID values are in file @FT_TRUETYPE_IDS_H.
*
* @input:
*   charmap ::
*     The target charmap.
*
* @return:
*   The language ID of `charmap`.  If `charmap` doesn't belong to an SFNT
*   face, just return~0 as the default value.
*
*   For a format~14 cmap (to access Unicode IVS), the return value is
*   0xFFFFFFFF.
*/
FT_Get_CMap_Language_ID :: (charmap: FT_CharMap) -> FT_ULong #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_CMap_Format
*
* @description:
*   Return the format of an SFNT 'cmap' table.
*
* @input:
*   charmap ::
*     The target charmap.
*
* @return:
*   The format of `charmap`.  If `charmap` doesn't belong to an SFNT face
*   (including the synthetic Unicode charmap sometimes created by
*   FreeType), return -1.
*/
FT_Get_CMap_Format :: (charmap: FT_CharMap) -> FT_Long #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_LcdFilter
*
* @description:
*   A list of values to identify various types of LCD filters.
*
* @values:
*   FT_LCD_FILTER_NONE ::
*     Do not perform filtering.  When used with subpixel rendering, this
*     results in sometimes severe color fringes.
*
*   FT_LCD_FILTER_DEFAULT ::
*     This is a beveled, normalized, and color-balanced five-tap filter
*     with weights of [0x08 0x4D 0x56 0x4D 0x08] in 1/256 units.
*
*   FT_LCD_FILTER_LIGHT ::
*     this is a boxy, normalized, and color-balanced three-tap filter with
*     weights of [0x00 0x55 0x56 0x55 0x00] in 1/256 units.
*
*   FT_LCD_FILTER_LEGACY ::
*   FT_LCD_FILTER_LEGACY1 ::
*     The legacy libXft color filter is no longer supported and ignored.
*
* @since:
*   2.3.0
*/
FT_LcdFilter_ :: enum u32 {
    NONE    :: 0;
    DEFAULT :: 1;
    LIGHT   :: 2;
    LEGACY1 :: 3;
    LEGACY  :: 16;

    MAX     :: 17;

    FT_LCD_FILTER_NONE    :: NONE;
    FT_LCD_FILTER_DEFAULT :: DEFAULT;
    FT_LCD_FILTER_LIGHT   :: LIGHT;
    FT_LCD_FILTER_LEGACY1 :: LEGACY1;
    FT_LCD_FILTER_LEGACY  :: LEGACY;

    FT_LCD_FILTER_MAX     :: MAX;
}

FT_LcdFilter :: FT_LcdFilter_;

/**************************************************************************
*
* @function:
*   FT_Library_SetLcdFilter
*
* @description:
*   This function is used to change filter applied to LCD decimated
*   bitmaps, like the ones used when calling @FT_Render_Glyph with
*   @FT_RENDER_MODE_LCD or @FT_RENDER_MODE_LCD_V.
*
* @input:
*   library ::
*     A handle to the target library instance.
*
*   filter ::
*     The filter type.
*
*     You can use @FT_LCD_FILTER_NONE here to disable this feature, or
*     @FT_LCD_FILTER_DEFAULT to use a default filter that should work well
*     on most LCD screens.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Since 2.10.3 the LCD filtering is enabled with @FT_LCD_FILTER_DEFAULT.
*   It is no longer necessary to call this function explicitly except
*   to choose a different filter or disable filtering altogether with
*   @FT_LCD_FILTER_NONE.
*
*   This function does nothing but returns `FT_Err_Unimplemented_Feature`
*   if the configuration macro `FT_CONFIG_OPTION_SUBPIXEL_RENDERING` is
*   not defined in your build of the library.
*
* @since:
*   2.3.0
*/
FT_Library_SetLcdFilter :: (library: FT_Library, filter: FT_LcdFilter) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Library_SetLcdFilterWeights
*
* @description:
*   This function can be used to enable LCD filter with custom weights,
*   instead of using presets in @FT_Library_SetLcdFilter.
*
* @input:
*   library ::
*     A handle to the target library instance.
*
*   weights ::
*     A pointer to an array; the function copies the first five bytes and
*     uses them to specify the filter weights in 1/256 units.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function does nothing but returns `FT_Err_Unimplemented_Feature`
*   if the configuration macro `FT_CONFIG_OPTION_SUBPIXEL_RENDERING` is
*   not defined in your build of the library.
*
*   LCD filter weights can also be set per face using @FT_Face_Properties
*   with @FT_PARAM_TAG_LCD_FILTER_WEIGHTS.
*
* @since:
*   2.4.0
*/
FT_Library_SetLcdFilterWeights :: (library: FT_Library, weights: *u8) -> FT_Error #foreign freetype;

FT_LcdFiveTapFilter :: [5] FT_Byte;

/**************************************************************************
*
* @function:
*   FT_Library_SetLcdGeometry
*
* @description:
*   This function can be used to modify default positions of color
*   subpixels, which controls Harmony LCD rendering.
*
* @input:
*   library ::
*     A handle to the target library instance.
*
*   sub ::
*     A pointer to an array of 3 vectors in 26.6 fractional pixel format;
*     the function modifies the default values, see the note below.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Subpixel geometry examples:
*
*   - {{-21, 0}, {0, 0}, {21, 0}} is the default, corresponding to 3 color
*   stripes shifted by a third of a pixel. This could be an RGB panel.
*
*   - {{21, 0}, {0, 0}, {-21, 0}} looks the same as the default but can
*   specify a BGR panel instead, while keeping the bitmap in the same
*   RGB888 format.
*
*   - {{0, 21}, {0, 0}, {0, -21}} is the vertical RGB, but the bitmap
*   stays RGB888 as a result.
*
*   - {{-11, 16}, {-11, -16}, {22, 0}} is a certain PenTile arrangement.
*
*   This function does nothing and returns `FT_Err_Unimplemented_Feature`
*   in the context of ClearType-style subpixel rendering when
*   `FT_CONFIG_OPTION_SUBPIXEL_RENDERING` is defined in your build of the
*   library.
*
* @since:
*   2.10.0
*/
FT_Library_SetLcdGeometry :: (library: FT_Library, sub: *FT_Vector) -> FT_Error #foreign freetype;

FT_Module_Interface :: FT_Pointer;

/**************************************************************************
*
* @functype:
*   FT_Module_Constructor
*
* @description:
*   A function used to initialize (not create) a new module object.
*
* @input:
*   module ::
*     The module to initialize.
*/
FT_Module_Constructor :: #type (module: FT_Module) -> FT_Error #c_call;

/**************************************************************************
*
* @functype:
*   FT_Module_Destructor
*
* @description:
*   A function used to finalize (not destroy) a given module object.
*
* @input:
*   module ::
*     The module to finalize.
*/
FT_Module_Destructor :: #type (module: FT_Module) -> void #c_call;

/**************************************************************************
*
* @functype:
*   FT_Module_Requester
*
* @description:
*   A function used to query a given module for a specific interface.
*
* @input:
*   module ::
*     The module to be searched.
*
*   name ::
*     The name of the interface in the module.
*/
FT_Module_Requester :: #type (module: FT_Module, name: *s8) -> FT_Module_Interface #c_call;

/**************************************************************************
*
* @struct:
*   FT_Module_Class
*
* @description:
*   The module class descriptor.  While being a public structure necessary
*   for FreeType's module bookkeeping, most of the fields are essentially
*   internal, not to be used directly by an application.
*
* @fields:
*   module_flags ::
*     Bit flags describing the module.
*
*   module_size ::
*     The size of one module object/instance in bytes.
*
*   module_name ::
*     The name of the module.
*
*   module_version ::
*     The version, as a 16.16 fixed number (major.minor).
*
*   module_requires ::
*     The version of FreeType this module requires, as a 16.16 fixed
*     number (major.minor).  Starts at version 2.0, i.e., 0x20000.
*
*   module_interface ::
*     A typeless pointer to a structure (which varies between different
*     modules) that holds the module's interface functions.  This is
*     essentially what `get_interface` returns.
*
*   module_init ::
*     The initializing function.
*
*   module_done ::
*     The finalizing function.
*
*   get_interface ::
*     The interface requesting function.
*/
FT_Module_Class_ :: struct {
    module_flags:     FT_ULong;
    module_size:      FT_Long;
    module_name:      *FT_String;
    module_version:   FT_Fixed;
    module_requires:  FT_Fixed;

    module_interface: *void;

    module_init:      FT_Module_Constructor;
    module_done:      FT_Module_Destructor;
    get_interface:    FT_Module_Requester;
}

FT_Module_Class :: FT_Module_Class_;

/**************************************************************************
*
* @function:
*   FT_Add_Module
*
* @description:
*   Add a new module to a given library instance.
*
* @inout:
*   library ::
*     A handle to the library object.
*
* @input:
*   clazz ::
*     A pointer to class descriptor for the module.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   An error will be returned if a module already exists by that name, or
*   if the module requires a version of FreeType that is too great.
*/
FT_Add_Module :: (library: FT_Library, clazz: *FT_Module_Class) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Module
*
* @description:
*   Find a module by its name.
*
* @input:
*   library ::
*     A handle to the library object.
*
*   module_name ::
*     The module's name (as an ASCII string).
*
* @return:
*   A module handle.  0~if none was found.
*
* @note:
*   FreeType's internal modules aren't documented very well, and you
*   should look up the source code for details.
*/
FT_Get_Module :: (library: FT_Library, module_name: *s8) -> FT_Module #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Remove_Module
*
* @description:
*   Remove a given module from a library instance.
*
* @inout:
*   library ::
*     A handle to a library object.
*
* @input:
*   module ::
*     A handle to a module object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The module object is destroyed by the function in case of success.
*/
FT_Remove_Module :: (library: FT_Library, module: FT_Module) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*    FT_Property_Set
*
* @description:
*    Set a property for a given module.
*
* @input:
*    library ::
*      A handle to the library the module is part of.
*
*    module_name ::
*      The module name.
*
*    property_name ::
*      The property name.  Properties are described in section
*      @properties.
*
*      Note that only a few modules have properties.
*
*    value ::
*      A generic pointer to a variable or structure that gives the new
*      value of the property.  The exact definition of `value` is
*      dependent on the property; see section @properties.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*    If `module_name` isn't a valid module name, or `property_name`
*    doesn't specify a valid property, or if `value` doesn't represent a
*    valid value for the given property, an error is returned.
*
*    The following example sets property 'bar' (a simple integer) in
*    module 'foo' to value~1.
*
*    ```
*      FT_UInt  bar;
*
*
*      bar = 1;
*      FT_Property_Set( library, "foo", "bar", &bar );
*    ```
*
*    Note that the FreeType Cache sub-system doesn't recognize module
*    property changes.  To avoid glyph lookup confusion within the cache
*    you should call @FTC_Manager_Reset to completely flush the cache if a
*    module property gets changed after @FTC_Manager_New has been called.
*
*    It is not possible to set properties of the FreeType Cache sub-system
*    itself with FT_Property_Set; use @FTC_Property_Set instead.
*
* @since:
*   2.4.11
*
*/
FT_Property_Set :: (library: FT_Library, module_name: *FT_String, property_name: *FT_String, value: *void) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*    FT_Property_Get
*
* @description:
*    Get a module's property value.
*
* @input:
*    library ::
*      A handle to the library the module is part of.
*
*    module_name ::
*      The module name.
*
*    property_name ::
*      The property name.  Properties are described in section
*      @properties.
*
* @inout:
*    value ::
*      A generic pointer to a variable or structure that gives the value
*      of the property.  The exact definition of `value` is dependent on
*      the property; see section @properties.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*    If `module_name` isn't a valid module name, or `property_name`
*    doesn't specify a valid property, or if `value` doesn't represent a
*    valid value for the given property, an error is returned.
*
*    The following example gets property 'baz' (a range) in module 'foo'.
*
*    ```
*      typedef  range_
*      {
*        FT_Int32  min;
*        FT_Int32  max;
*
*      } range;
*
*      range  baz;
*
*
*      FT_Property_Get( library, "foo", "baz", &baz );
*    ```
*
*    It is not possible to retrieve properties of the FreeType Cache
*    sub-system with FT_Property_Get; use @FTC_Property_Get instead.
*
* @since:
*   2.4.11
*
*/
FT_Property_Get :: (library: FT_Library, module_name: *FT_String, property_name: *FT_String, value: *void) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Default_Properties
*
* @description:
*   If compilation option `FT_CONFIG_OPTION_ENVIRONMENT_PROPERTIES` is
*   set, this function reads the `FREETYPE_PROPERTIES` environment
*   variable to control driver properties.  See section @properties for
*   more.
*
*   If the compilation option is not set, this function does nothing.
*
*   `FREETYPE_PROPERTIES` has the following syntax form (broken here into
*   multiple lines for better readability).
*
*   ```
*     <optional whitespace>
*     <module-name1> ':'
*     <property-name1> '=' <property-value1>
*     <whitespace>
*     <module-name2> ':'
*     <property-name2> '=' <property-value2>
*     ...
*   ```
*
*   Example:
*
*   ```
*     FREETYPE_PROPERTIES=truetype:interpreter-version=35 \
*                         cff:no-stem-darkening=0
*   ```
*
* @inout:
*   library ::
*     A handle to a new library object.
*
* @since:
*   2.8
*/
FT_Set_Default_Properties :: (library: FT_Library) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Reference_Library
*
* @description:
*   A counter gets initialized to~1 at the time an @FT_Library structure
*   is created.  This function increments the counter.  @FT_Done_Library
*   then only destroys a library if the counter is~1, otherwise it simply
*   decrements the counter.
*
*   This function helps in managing life-cycles of structures that
*   reference @FT_Library objects.
*
* @input:
*   library ::
*     A handle to a target library object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @since:
*   2.4.2
*/
FT_Reference_Library :: (library: FT_Library) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_New_Library
*
* @description:
*   This function is used to create a new FreeType library instance from a
*   given memory object.  It is thus possible to use libraries with
*   distinct memory allocators within the same program.  Note, however,
*   that the used @FT_Memory structure is expected to remain valid for the
*   life of the @FT_Library object.
*
*   Normally, you would call this function (followed by a call to
*   @FT_Add_Default_Modules or a series of calls to @FT_Add_Module, and a
*   call to @FT_Set_Default_Properties) instead of @FT_Init_FreeType to
*   initialize the FreeType library.
*
*   Don't use @FT_Done_FreeType but @FT_Done_Library to destroy a library
*   instance.
*
* @input:
*   memory ::
*     A handle to the original memory object.
*
* @output:
*   alibrary ::
*     A pointer to handle of a new library object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   See the discussion of reference counters in the description of
*   @FT_Reference_Library.
*/
FT_New_Library :: (memory: FT_Memory, alibrary: *FT_Library) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Done_Library
*
* @description:
*   Discard a given library object.  This closes all drivers and discards
*   all resource objects.
*
* @input:
*   library ::
*     A handle to the target library.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   See the discussion of reference counters in the description of
*   @FT_Reference_Library.
*/
FT_Done_Library :: (library: FT_Library) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @functype:
*   FT_DebugHook_Func
*
* @description:
*   A drop-in replacement (or rather a wrapper) for the bytecode or
*   charstring interpreter's main loop function.
*
*   Its job is essentially
*
*   - to activate debug mode to enforce single-stepping,
*
*   - to call the main loop function to interpret the next opcode, and
*
*   - to show the changed context to the user.
*
*   An example for such a main loop function is `TT_RunIns` (declared in
*   FreeType's internal header file `src/truetype/ttinterp.h`).
*
*   Have a look at the source code of the `ttdebug` FreeType demo program
*   for an example of a drop-in replacement.
*
* @inout:
*   arg ::
*     A typeless pointer, to be cast to the main loop function's data
*     structure (which depends on the font module).  For TrueType fonts
*     it is bytecode interpreter's execution context, `TT_ExecContext`,
*     which is declared in FreeType's internal header file `tttypes.h`.
*/
FT_DebugHook_Func :: #type (arg: *void) -> FT_Error #c_call;

/**************************************************************************
*
* @function:
*   FT_Set_Debug_Hook
*
* @description:
*   Set a debug hook function for debugging the interpreter of a font
*   format.
*
*   While this is a public API function, an application needs access to
*   FreeType's internal header files to do something useful.
*
*   Have a look at the source code of the `ttdebug` FreeType demo program
*   for an example of its usage.
*
* @inout:
*   library ::
*     A handle to the library object.
*
* @input:
*   hook_index ::
*     The index of the debug hook.  You should use defined enumeration
*     macros like @FT_DEBUG_HOOK_TRUETYPE.
*
*   debug_hook ::
*     The function used to debug the interpreter.
*
* @note:
*   Currently, four debug hook slots are available, but only one (for the
*   TrueType interpreter) is defined.
*/
FT_Set_Debug_Hook :: (library: FT_Library, hook_index: FT_UInt, debug_hook: FT_DebugHook_Func) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Add_Default_Modules
*
* @description:
*   Add the set of default drivers to a given library object.  This is
*   only useful when you create a library object with @FT_New_Library
*   (usually to plug a custom memory manager).
*
* @inout:
*   library ::
*     A handle to a new library object.
*/
FT_Add_Default_Modules :: (library: FT_Library) #foreign freetype;

/**************************************************************************
*
* @enum:
*    FT_TrueTypeEngineType
*
* @description:
*    A list of values describing which kind of TrueType bytecode engine is
*    implemented in a given FT_Library instance.  It is used by the
*    @FT_Get_TrueType_Engine_Type function.
*
* @values:
*    FT_TRUETYPE_ENGINE_TYPE_NONE ::
*      The library doesn't implement any kind of bytecode interpreter.
*
*    FT_TRUETYPE_ENGINE_TYPE_UNPATENTED ::
*      Deprecated and removed.
*
*    FT_TRUETYPE_ENGINE_TYPE_PATENTED ::
*      The library implements a bytecode interpreter that covers the full
*      instruction set of the TrueType virtual machine (this was governed
*      by patents until May 2010, hence the name).
*
* @since:
*    2.2
*
*/
FT_TrueTypeEngineType_ :: enum u32 {
    NONE       :: 0;
    UNPATENTED :: 1;
    PATENTED   :: 2;

    FT_TRUETYPE_ENGINE_TYPE_NONE       :: NONE;
    FT_TRUETYPE_ENGINE_TYPE_UNPATENTED :: UNPATENTED;
    FT_TRUETYPE_ENGINE_TYPE_PATENTED   :: PATENTED;
}

FT_TrueTypeEngineType :: FT_TrueTypeEngineType_;

/**************************************************************************
*
* @function:
*    FT_Get_TrueType_Engine_Type
*
* @description:
*    Return an @FT_TrueTypeEngineType value to indicate which level of the
*    TrueType virtual machine a given library instance supports.
*
* @input:
*    library ::
*      A library instance.
*
* @return:
*    A value indicating which level is supported.
*
* @since:
*    2.2
*
*/
FT_Get_TrueType_Engine_Type :: (library: FT_Library) -> FT_TrueTypeEngineType #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Decompose
*
* @description:
*   Walk over an outline's structure to decompose it into individual
*   segments and Bezier arcs.  This function also emits 'move to'
*   operations to indicate the start of new contours in the outline.
*
* @input:
*   outline ::
*     A pointer to the source target.
*
*   func_interface ::
*     A table of 'emitters', i.e., function pointers called during
*     decomposition to indicate path operations.
*
* @inout:
*   user ::
*     A typeless pointer that is passed to each emitter during the
*     decomposition.  It can be used to store the state during the
*     decomposition.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Degenerate contours, segments, and Bezier arcs may be reported.  In
*   most cases, it is best to filter these out before using the outline
*   for stroking or other path modification purposes (which may cause
*   degenerate segments to become non-degenerate and visible, like when
*   stroke caps are used or the path is otherwise outset).  Some glyph
*   outlines may contain deliberate degenerate single points for mark
*   attachement.
*
*   Similarly, the function returns success for an empty outline also
*   (doing nothing, that is, not calling any emitter); if necessary, you
*   should filter this out, too.
*/
FT_Outline_Decompose :: (outline: *FT_Outline, func_interface: *FT_Outline_Funcs, user: *void) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_New
*
* @description:
*   Create a new outline of a given size.
*
* @input:
*   library ::
*     A handle to the library object from where the outline is allocated.
*     Note however that the new outline will **not** necessarily be
*     **freed**, when destroying the library, by @FT_Done_FreeType.
*
*   numPoints ::
*     The maximum number of points within the outline.  Must be smaller
*     than or equal to 0xFFFF (65535).
*
*   numContours ::
*     The maximum number of contours within the outline.  This value must
*     be in the range 0 to `numPoints`.
*
* @output:
*   anoutline ::
*     A handle to the new outline.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The reason why this function takes a `library` parameter is simply to
*   use the library's memory allocator.
*/
FT_Outline_New :: (library: FT_Library, numPoints: FT_UInt, numContours: FT_Int, anoutline: *FT_Outline) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Done
*
* @description:
*   Destroy an outline created with @FT_Outline_New.
*
* @input:
*   library ::
*     A handle of the library object used to allocate the outline.
*
*   outline ::
*     A pointer to the outline object to be discarded.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   If the outline's 'owner' field is not set, only the outline descriptor
*   will be released.
*/
FT_Outline_Done :: (library: FT_Library, outline: *FT_Outline) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Check
*
* @description:
*   Check the contents of an outline descriptor.
*
* @input:
*   outline ::
*     A handle to a source outline.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   An empty outline, or an outline with a single point only is also
*   valid.
*/
FT_Outline_Check :: (outline: *FT_Outline) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Get_CBox
*
* @description:
*   Return an outline's 'control box'.  The control box encloses all the
*   outline's points, including Bezier control points.  Though it
*   coincides with the exact bounding box for most glyphs, it can be
*   slightly larger in some situations (like when rotating an outline that
*   contains Bezier outside arcs).
*
*   Computing the control box is very fast, while getting the bounding box
*   can take much more time as it needs to walk over all segments and arcs
*   in the outline.  To get the latter, you can use the 'ftbbox'
*   component, which is dedicated to this single task.
*
* @input:
*   outline ::
*     A pointer to the source outline descriptor.
*
* @output:
*   acbox ::
*     The outline's control box.
*
* @note:
*   See @FT_Glyph_Get_CBox for a discussion of tricky fonts.
*/
FT_Outline_Get_CBox :: (outline: *FT_Outline, acbox: *FT_BBox) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Translate
*
* @description:
*   Apply a simple translation to the points of an outline.
*
* @inout:
*   outline ::
*     A pointer to the target outline descriptor.
*
* @input:
*   xOffset ::
*     The horizontal offset.
*
*   yOffset ::
*     The vertical offset.
*/
FT_Outline_Translate :: (outline: *FT_Outline, xOffset: FT_Pos, yOffset: FT_Pos) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Copy
*
* @description:
*   Copy an outline into another one.  Both objects must have the same
*   sizes (number of points & number of contours) when this function is
*   called.
*
* @input:
*   source ::
*     A handle to the source outline.
*
* @output:
*   target ::
*     A handle to the target outline.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Outline_Copy :: (source: *FT_Outline, target: *FT_Outline) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Transform
*
* @description:
*   Apply a simple 2x2 matrix to all of an outline's points.  Useful for
*   applying rotations, slanting, flipping, etc.
*
* @inout:
*   outline ::
*     A pointer to the target outline descriptor.
*
* @input:
*   matrix ::
*     A pointer to the transformation matrix.
*
* @note:
*   You can use @FT_Outline_Translate if you need to translate the
*   outline's points.
*/
FT_Outline_Transform :: (outline: *FT_Outline, matrix: *FT_Matrix) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Embolden
*
* @description:
*   Embolden an outline.  The new outline will be at most 4~times
*   `strength` pixels wider and higher.  You may think of the left and
*   bottom borders as unchanged.
*
*   Negative `strength` values to reduce the outline thickness are
*   possible also.
*
* @inout:
*   outline ::
*     A handle to the target outline.
*
* @input:
*   strength ::
*     How strong the glyph is emboldened.  Expressed in 26.6 pixel format.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The used algorithm to increase or decrease the thickness of the glyph
*   doesn't change the number of points; this means that certain
*   situations like acute angles or intersections are sometimes handled
*   incorrectly.
*
*   If you need 'better' metrics values you should call
*   @FT_Outline_Get_CBox or @FT_Outline_Get_BBox.
*
*   To get meaningful results, font scaling values must be set with
*   functions like @FT_Set_Char_Size before calling FT_Render_Glyph.
*
* @example:
*   ```
*     FT_Load_Glyph( face, index, FT_LOAD_DEFAULT );
*
*     if ( face->glyph->format == FT_GLYPH_FORMAT_OUTLINE )
*       FT_Outline_Embolden( &face->glyph->outline, strength );
*   ```
*
*/
FT_Outline_Embolden :: (outline: *FT_Outline, strength: FT_Pos) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_EmboldenXY
*
* @description:
*   Embolden an outline.  The new outline will be `xstrength` pixels wider
*   and `ystrength` pixels higher.  Otherwise, it is similar to
*   @FT_Outline_Embolden, which uses the same strength in both directions.
*
* @since:
*   2.4.10
*/
FT_Outline_EmboldenXY :: (outline: *FT_Outline, xstrength: FT_Pos, ystrength: FT_Pos) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Reverse
*
* @description:
*   Reverse the drawing direction of an outline.  This is used to ensure
*   consistent fill conventions for mirrored glyphs.
*
* @inout:
*   outline ::
*     A pointer to the target outline descriptor.
*
* @note:
*   This function toggles the bit flag @FT_OUTLINE_REVERSE_FILL in the
*   outline's `flags` field.
*
*   It shouldn't be used by a normal client application, unless it knows
*   what it is doing.
*/
FT_Outline_Reverse :: (outline: *FT_Outline) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Get_Bitmap
*
* @description:
*   Render an outline within a bitmap.  The outline's image is simply
*   OR-ed to the target bitmap.
*
* @input:
*   library ::
*     A handle to a FreeType library object.
*
*   outline ::
*     A pointer to the source outline descriptor.
*
* @inout:
*   abitmap ::
*     A pointer to the target bitmap descriptor.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function does **not create** the bitmap, it only renders an
*   outline image within the one you pass to it!  Consequently, the
*   various fields in `abitmap` should be set accordingly.
*
*   It will use the raster corresponding to the default glyph format.
*
*   The value of the `num_grays` field in `abitmap` is ignored.  If you
*   select the gray-level rasterizer, and you want less than 256 gray
*   levels, you have to use @FT_Outline_Render directly.
*/
FT_Outline_Get_Bitmap :: (library: FT_Library, outline: *FT_Outline, abitmap: *FT_Bitmap) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Outline_Render
*
* @description:
*   Render an outline within a bitmap using the current scan-convert.
*
* @input:
*   library ::
*     A handle to a FreeType library object.
*
*   outline ::
*     A pointer to the source outline descriptor.
*
* @inout:
*   params ::
*     A pointer to an @FT_Raster_Params structure used to describe the
*     rendering operation.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This advanced function uses @FT_Raster_Params as an argument.
*   The field `params.source` will be set to `outline` before the scan
*   converter is called, which means that the value you give to it is
*   actually ignored.  Either `params.target` must point to preallocated
*   bitmap, or @FT_RASTER_FLAG_DIRECT must be set in `params.flags`
*   allowing FreeType rasterizer to be used for direct composition,
*   translucency, etc.  See @FT_Raster_Params for more details.
*/
FT_Outline_Render :: (library: FT_Library, outline: *FT_Outline, params: *FT_Raster_Params) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_Orientation
*
* @description:
*   A list of values used to describe an outline's contour orientation.
*
*   The TrueType and PostScript specifications use different conventions
*   to determine whether outline contours should be filled or unfilled.
*
* @values:
*   FT_ORIENTATION_TRUETYPE ::
*     According to the TrueType specification, clockwise contours must be
*     filled, and counter-clockwise ones must be unfilled.
*
*   FT_ORIENTATION_POSTSCRIPT ::
*     According to the PostScript specification, counter-clockwise
*     contours must be filled, and clockwise ones must be unfilled.
*
*   FT_ORIENTATION_FILL_RIGHT ::
*     This is identical to @FT_ORIENTATION_TRUETYPE, but is used to
*     remember that in TrueType, everything that is to the right of the
*     drawing direction of a contour must be filled.
*
*   FT_ORIENTATION_FILL_LEFT ::
*     This is identical to @FT_ORIENTATION_POSTSCRIPT, but is used to
*     remember that in PostScript, everything that is to the left of the
*     drawing direction of a contour must be filled.
*
*   FT_ORIENTATION_NONE ::
*     The orientation cannot be determined.  That is, different parts of
*     the glyph have different orientation.
*
*/
FT_Orientation_ :: enum u32 {
    TRUETYPE   :: 0;
    POSTSCRIPT :: 1;
    FILL_RIGHT :: 0;
    FILL_LEFT  :: 1;
    NONE       :: 2;

    FT_ORIENTATION_TRUETYPE   :: TRUETYPE;
    FT_ORIENTATION_POSTSCRIPT :: POSTSCRIPT;
    FT_ORIENTATION_FILL_RIGHT :: FILL_RIGHT;
    FT_ORIENTATION_FILL_LEFT  :: FILL_LEFT;
    FT_ORIENTATION_NONE       :: NONE;
}

FT_Orientation :: FT_Orientation_;

/**************************************************************************
*
* @function:
*   FT_Outline_Get_Orientation
*
* @description:
*   This function analyzes a glyph outline and tries to compute its fill
*   orientation (see @FT_Orientation).  This is done by integrating the
*   total area covered by the outline. The positive integral corresponds
*   to the clockwise orientation and @FT_ORIENTATION_POSTSCRIPT is
*   returned. The negative integral corresponds to the counter-clockwise
*   orientation and @FT_ORIENTATION_TRUETYPE is returned.
*
*   Note that this will return @FT_ORIENTATION_TRUETYPE for empty
*   outlines.
*
* @input:
*   outline ::
*     A handle to the source outline.
*
* @return:
*   The orientation.
*
*/
FT_Outline_Get_Orientation :: (outline: *FT_Outline) -> FT_Orientation #foreign freetype;

/**************************************************************************
*
* @struct:
*   FT_Color
*
* @description:
*   This structure models a BGRA color value of a 'CPAL' palette entry.
*
*   The used color space is sRGB; the colors are not pre-multiplied, and
*   alpha values must be explicitly set.
*
* @fields:
*   blue ::
*     Blue value.
*
*   green ::
*     Green value.
*
*   red ::
*     Red value.
*
*   alpha ::
*     Alpha value, giving the red, green, and blue color's opacity.
*
* @since:
*   2.10
*/
FT_Color_ :: struct {
    blue:  FT_Byte;
    green: FT_Byte;
    red:   FT_Byte;
    alpha: FT_Byte;
}

FT_Color :: FT_Color_;

/**************************************************************************
*
* @struct:
*   FT_Palette_Data
*
* @description:
*   This structure holds the data of the 'CPAL' table.
*
* @fields:
*   num_palettes ::
*     The number of palettes.
*
*   palette_name_ids ::
*     An optional read-only array of palette name IDs with `num_palettes`
*     elements, corresponding to entries like 'dark' or 'light' in the
*     font's 'name' table.
*
*     An empty name ID in the 'CPAL' table gets represented as value
*     0xFFFF.
*
*     `NULL` if the font's 'CPAL' table doesn't contain appropriate data.
*
*   palette_flags ::
*     An optional read-only array of palette flags with `num_palettes`
*     elements.  Possible values are an ORed combination of
*     @FT_PALETTE_FOR_LIGHT_BACKGROUND and
*     @FT_PALETTE_FOR_DARK_BACKGROUND.
*
*     `NULL` if the font's 'CPAL' table doesn't contain appropriate data.
*
*   num_palette_entries ::
*     The number of entries in a single palette.  All palettes have the
*     same size.
*
*   palette_entry_name_ids ::
*     An optional read-only array of palette entry name IDs with
*     `num_palette_entries`.  In each palette, entries with the same index
*     have the same function.  For example, index~0 might correspond to
*     string 'outline' in the font's 'name' table to indicate that this
*     palette entry is used for outlines, index~1 might correspond to
*     'fill' to indicate the filling color palette entry, etc.
*
*     An empty entry name ID in the 'CPAL' table gets represented as value
*     0xFFFF.
*
*     `NULL` if the font's 'CPAL' table doesn't contain appropriate data.
*
* @note:
*   Use function @FT_Get_Sfnt_Name to map name IDs and entry name IDs to
*   name strings.
*
*   Use function @FT_Palette_Select to get the colors associated with a
*   palette entry.
*
* @since:
*   2.10
*/
FT_Palette_Data_ :: struct {
    num_palettes:           FT_UShort;
    palette_name_ids:       *FT_UShort;
    palette_flags:          *FT_UShort;

    num_palette_entries:    FT_UShort;
    palette_entry_name_ids: *FT_UShort;
}

FT_Palette_Data :: FT_Palette_Data_;

/**************************************************************************
*
* @function:
*   FT_Palette_Data_Get
*
* @description:
*   Retrieve the face's color palette data.
*
* @input:
*   face ::
*     The source face handle.
*
* @output:
*   apalette ::
*     A pointer to an @FT_Palette_Data structure.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   All arrays in the returned @FT_Palette_Data structure are read-only.
*
*   This function always returns an error if the config macro
*   `TT_CONFIG_OPTION_COLOR_LAYERS` is not defined in `ftoption.h`.
*
* @since:
*   2.10
*/
FT_Palette_Data_Get :: (face: FT_Face, apalette: *FT_Palette_Data) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Palette_Select
*
* @description:
*   This function has two purposes.
*
*   (1) It activates a palette for rendering color glyphs, and
*
*   (2) it retrieves all (unmodified) color entries of this palette.  This
*       function returns a read-write array, which means that a calling
*       application can modify the palette entries on demand.
*
* A corollary of (2) is that calling the function, then modifying some
* values, then calling the function again with the same arguments resets
* all color entries to the original 'CPAL' values; all user modifications
* are lost.
*
* @input:
*   face ::
*     The source face handle.
*
*   palette_index ::
*     The palette index.
*
* @output:
*   apalette ::
*     An array of color entries for a palette with index `palette_index`,
*     having `num_palette_entries` elements (as found in the
*     `FT_Palette_Data` structure).  If `apalette` is set to `NULL`, no
*     array gets returned (and no color entries can be modified).
*
*     In case the font doesn't support color palettes, `NULL` is returned.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The array pointed to by `apalette_entries` is owned and managed by
*   FreeType.
*
*   This function always returns an error if the config macro
*   `TT_CONFIG_OPTION_COLOR_LAYERS` is not defined in `ftoption.h`.
*
* @since:
*   2.10
*/
FT_Palette_Select :: (face: FT_Face, palette_index: FT_UShort, apalette: **FT_Color) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Palette_Set_Foreground_Color
*
* @description:
*   'COLR' uses palette index 0xFFFF to indicate a 'text foreground
*   color'.  This function sets this value.
*
* @input:
*   face ::
*     The source face handle.
*
*   foreground_color ::
*     An `FT_Color` structure to define the text foreground color.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   If this function isn't called, the text foreground color is set to
*   white opaque (BGRA value 0xFFFFFFFF) if
*   @FT_PALETTE_FOR_DARK_BACKGROUND is present for the current palette,
*   and black opaque (BGRA value 0x000000FF) otherwise, including the case
*   that no palette types are available in the 'CPAL' table.
*
*   This function always returns an error if the config macro
*   `TT_CONFIG_OPTION_COLOR_LAYERS` is not defined in `ftoption.h`.
*
* @since:
*   2.10
*/
FT_Palette_Set_Foreground_Color :: (face: FT_Face, foreground_color: FT_Color) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @struct:
*   FT_LayerIterator
*
* @description:
*   This iterator object is needed for @FT_Get_Color_Glyph_Layer.
*
* @fields:
*   num_layers ::
*     The number of glyph layers for the requested glyph index.  Will be
*     set by @FT_Get_Color_Glyph_Layer.
*
*   layer ::
*     The current layer.  Will be set by @FT_Get_Color_Glyph_Layer.
*
*   p ::
*     An opaque pointer into 'COLR' table data.  The caller must set this
*     to `NULL` before the first call of @FT_Get_Color_Glyph_Layer.
*/
FT_LayerIterator_ :: struct {
    num_layers: FT_UInt;
    layer:      FT_UInt;
    p:          *FT_Byte;
}

FT_LayerIterator :: FT_LayerIterator_;

/**************************************************************************
*
* @function:
*   FT_Get_Color_Glyph_Layer
*
* @description:
*   This is an interface to the 'COLR' table in OpenType fonts to
*   iteratively retrieve the colored glyph layers associated with the
*   current glyph slot.
*
*     https://learn.microsoft.com/typography/opentype/spec/colr
*
*   The glyph layer data for a given glyph index, if present, provides an
*   alternative, multi-color glyph representation: Instead of rendering
*   the outline or bitmap with the given glyph index, glyphs with the
*   indices and colors returned by this function are rendered layer by
*   layer.
*
*   The returned elements are ordered in the z~direction from bottom to
*   top; the 'n'th element should be rendered with the associated palette
*   color and blended on top of the already rendered layers (elements 0,
*   1, ..., n-1).
*
* @input:
*   face ::
*     A handle to the parent face object.
*
*   base_glyph ::
*     The glyph index the colored glyph layers are associated with.
*
* @inout:
*   iterator ::
*     An @FT_LayerIterator object.  For the first call you should set
*     `iterator->p` to `NULL`.  For all following calls, simply use the
*     same object again.
*
* @output:
*   aglyph_index ::
*     The glyph index of the current layer.
*
*   acolor_index ::
*     The color index into the font face's color palette of the current
*     layer.  The value 0xFFFF is special; it doesn't reference a palette
*     entry but indicates that the text foreground color should be used
*     instead (to be set up by the application outside of FreeType).
*
*     The color palette can be retrieved with @FT_Palette_Select.
*
* @return:
*   Value~1 if everything is OK.  If there are no more layers (or if there
*   are no layers at all), value~0 gets returned.  In case of an error,
*   value~0 is returned also.
*
* @note:
*   This function is necessary if you want to handle glyph layers by
*   yourself.  In particular, functions that operate with @FT_GlyphRec
*   objects (like @FT_Get_Glyph or @FT_Glyph_To_Bitmap) don't have access
*   to this information.
*
*   Note that @FT_Render_Glyph is able to handle colored glyph layers
*   automatically if the @FT_LOAD_COLOR flag is passed to a previous call
*   to @FT_Load_Glyph.  [This is an experimental feature.]
*
* @example:
*   ```
*     FT_Color*         palette;
*     FT_LayerIterator  iterator;
*
*     FT_Bool  have_layers;
*     FT_UInt  layer_glyph_index;
*     FT_UInt  layer_color_index;
*
*
*     error = FT_Palette_Select( face, palette_index, &palette );
*     if ( error )
*       palette = NULL;
*
*     iterator.p  = NULL;
*     have_layers = FT_Get_Color_Glyph_Layer( face,
*                                             glyph_index,
*                                             &layer_glyph_index,
*                                             &layer_color_index,
*                                             &iterator );
*
*     if ( palette && have_layers )
*     {
*       do
*       {
*         FT_Color  layer_color;
*
*
*         if ( layer_color_index == 0xFFFF )
*           layer_color = text_foreground_color;
*         else
*           layer_color = palette[layer_color_index];
*
*         // Load and render glyph `layer_glyph_index', then
*         // blend resulting pixmap (using color `layer_color')
*         // with previously created pixmaps.
*
*       } while ( FT_Get_Color_Glyph_Layer( face,
*                                           glyph_index,
*                                           &layer_glyph_index,
*                                           &layer_color_index,
*                                           &iterator ) );
*     }
*   ```
*
* @since:
*   2.10
*/
FT_Get_Color_Glyph_Layer :: (face: FT_Face, base_glyph: FT_UInt, aglyph_index: *FT_UInt, acolor_index: *FT_UInt, iterator: *FT_LayerIterator) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_PaintFormat
*
* @description:
*   Enumeration describing the different paint format types of the v1
*   extensions to the 'COLR' table, see
*   'https://github.com/googlefonts/colr-gradients-spec'.
*
*   The enumeration values loosely correspond with the format numbers of
*   the specification: FreeType always returns a fully specified 'Paint'
*   structure for the 'Transform', 'Translate', 'Scale', 'Rotate', and
*   'Skew' table types even though the specification has different formats
*   depending on whether or not a center is specified, whether the scale
*   is uniform in x and y~direction or not, etc.  Also, only non-variable
*   format identifiers are listed in this enumeration; as soon as support
*   for variable 'COLR' v1 fonts is implemented, interpolation is
*   performed dependent on axis coordinates, which are configured on the
*   @FT_Face through @FT_Set_Var_Design_Coordinates.  This implies that
*   always static, readily interpolated values are returned in the 'Paint'
*   structures.
*
* @since:
*   2.13
*/
FT_PaintFormat_ :: enum u32 {
    PAINTFORMAT_COLR_LAYERS     :: 1;
    PAINTFORMAT_SOLID           :: 2;
    PAINTFORMAT_LINEAR_GRADIENT :: 4;
    PAINTFORMAT_RADIAL_GRADIENT :: 6;
    PAINTFORMAT_SWEEP_GRADIENT  :: 8;
    PAINTFORMAT_GLYPH           :: 10;
    PAINTFORMAT_COLR_GLYPH      :: 11;
    PAINTFORMAT_TRANSFORM       :: 12;
    PAINTFORMAT_TRANSLATE       :: 14;
    PAINTFORMAT_SCALE           :: 16;
    PAINTFORMAT_ROTATE          :: 24;
    PAINTFORMAT_SKEW            :: 28;
    PAINTFORMAT_COMPOSITE       :: 32;
    PAINT_FORMAT_MAX            :: 33;
    PAINTFORMAT_UNSUPPORTED     :: 255;

    FT_COLR_PAINTFORMAT_COLR_LAYERS     :: PAINTFORMAT_COLR_LAYERS;
    FT_COLR_PAINTFORMAT_SOLID           :: PAINTFORMAT_SOLID;
    FT_COLR_PAINTFORMAT_LINEAR_GRADIENT :: PAINTFORMAT_LINEAR_GRADIENT;
    FT_COLR_PAINTFORMAT_RADIAL_GRADIENT :: PAINTFORMAT_RADIAL_GRADIENT;
    FT_COLR_PAINTFORMAT_SWEEP_GRADIENT  :: PAINTFORMAT_SWEEP_GRADIENT;
    FT_COLR_PAINTFORMAT_GLYPH           :: PAINTFORMAT_GLYPH;
    FT_COLR_PAINTFORMAT_COLR_GLYPH      :: PAINTFORMAT_COLR_GLYPH;
    FT_COLR_PAINTFORMAT_TRANSFORM       :: PAINTFORMAT_TRANSFORM;
    FT_COLR_PAINTFORMAT_TRANSLATE       :: PAINTFORMAT_TRANSLATE;
    FT_COLR_PAINTFORMAT_SCALE           :: PAINTFORMAT_SCALE;
    FT_COLR_PAINTFORMAT_ROTATE          :: PAINTFORMAT_ROTATE;
    FT_COLR_PAINTFORMAT_SKEW            :: PAINTFORMAT_SKEW;
    FT_COLR_PAINTFORMAT_COMPOSITE       :: PAINTFORMAT_COMPOSITE;
    FT_COLR_PAINT_FORMAT_MAX            :: PAINT_FORMAT_MAX;
    FT_COLR_PAINTFORMAT_UNSUPPORTED     :: PAINTFORMAT_UNSUPPORTED;
}

FT_PaintFormat :: FT_PaintFormat_;

/**************************************************************************
*
* @struct:
*   FT_ColorStopIterator
*
* @description:
*   This iterator object is needed for @FT_Get_Colorline_Stops.  It keeps
*   state while iterating over the stops of an @FT_ColorLine, representing
*   the `ColorLine` struct of the v1 extensions to 'COLR', see
*   'https://github.com/googlefonts/colr-gradients-spec'.  Do not manually
*   modify fields of this iterator.
*
* @fields:
*   num_color_stops ::
*     The number of color stops for the requested glyph index.  Set by
*     @FT_Get_Paint.
*
*   current_color_stop ::
*     The current color stop.  Set by @FT_Get_Colorline_Stops.
*
*   p ::
*     An opaque pointer into 'COLR' table data.  Set by @FT_Get_Paint.
*     Updated by @FT_Get_Colorline_Stops.
*
*   read_variable ::
*     A boolean keeping track of whether variable color lines are to be
*     read.  Set by @FT_Get_Paint.
*
* @since:
*   2.13
*/
FT_ColorStopIterator_ :: struct {
    num_color_stops:    FT_UInt;
    current_color_stop: FT_UInt;

    p:                  *FT_Byte;

    read_variable:      FT_Bool;

    #scope_module
    _:                  [0] u8 #align 8; // Force FT_ColorStopIterator_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_ColorStopIterator :: FT_ColorStopIterator_;

/**************************************************************************
*
* @struct:
*   FT_ColorIndex
*
* @description:
*   A structure representing a `ColorIndex` value of the 'COLR' v1
*   extensions, see 'https://github.com/googlefonts/colr-gradients-spec'.
*
* @fields:
*   palette_index ::
*     The palette index into a 'CPAL' palette.
*
*   alpha ::
*     Alpha transparency value multiplied with the value from 'CPAL'.
*
* @since:
*   2.13
*/
FT_ColorIndex_ :: struct {
    palette_index: FT_UInt16;
    alpha:         FT_F2Dot14;
}

FT_ColorIndex :: FT_ColorIndex_;

/**************************************************************************
*
* @struct:
*   FT_ColorStop
*
* @description:
*   A structure representing a `ColorStop` value of the 'COLR' v1
*   extensions, see 'https://github.com/googlefonts/colr-gradients-spec'.
*
* @fields:
*   stop_offset ::
*     The stop offset along the gradient, expressed as a 16.16 fixed-point
*     coordinate.
*
*   color ::
*     The color information for this stop, see @FT_ColorIndex.
*
* @since:
*   2.13
*/
FT_ColorStop_ :: struct {
    stop_offset: FT_Fixed;
    color:       FT_ColorIndex;

    #scope_module
    _:           [0] u8 #align 8; // Force FT_ColorStop_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_ColorStop :: FT_ColorStop_;

/**************************************************************************
*
* @enum:
*   FT_PaintExtend
*
* @description:
*   An enumeration representing the 'Extend' mode of the 'COLR' v1
*   extensions, see 'https://github.com/googlefonts/colr-gradients-spec'.
*   It describes how the gradient fill continues at the other boundaries.
*
* @since:
*   2.13
*/
FT_PaintExtend_ :: enum u32 {
    PAD     :: 0;
    REPEAT  :: 1;
    REFLECT :: 2;

    FT_COLR_PAINT_EXTEND_PAD     :: PAD;
    FT_COLR_PAINT_EXTEND_REPEAT  :: REPEAT;
    FT_COLR_PAINT_EXTEND_REFLECT :: REFLECT;
}

FT_PaintExtend :: FT_PaintExtend_;

/**************************************************************************
*
* @struct:
*   FT_ColorLine
*
* @description:
*   A structure representing a `ColorLine` value of the 'COLR' v1
*   extensions, see 'https://github.com/googlefonts/colr-gradients-spec'.
*   It describes a list of color stops along the defined gradient.
*
* @fields:
*   extend ::
*     The extend mode at the outer boundaries, see @FT_PaintExtend.
*
*   color_stop_iterator ::
*     The @FT_ColorStopIterator used to enumerate and retrieve the
*     actual @FT_ColorStop's.
*
* @since:
*   2.13
*/
FT_ColorLine_ :: struct {
    extend:              FT_PaintExtend;
    color_stop_iterator: FT_ColorStopIterator;
}

FT_ColorLine :: FT_ColorLine_;

/**************************************************************************
*
* @struct:
*   FT_Affine23
*
* @description:
*   A structure used to store a 2x3 matrix.  Coefficients are in
*   16.16 fixed-point format.  The computation performed is
*
*   ```
*     x' = x*xx + y*xy + dx
*     y' = x*yx + y*yy + dy
*   ```
*
* @fields:
*   xx ::
*     Matrix coefficient.
*
*   xy ::
*     Matrix coefficient.
*
*   dx ::
*     x translation.
*
*   yx ::
*     Matrix coefficient.
*
*   yy ::
*     Matrix coefficient.
*
*   dy ::
*     y translation.
*
* @since:
*   2.13
*/
FT_Affine_23_ :: struct {
    _xx: FT_Fixed;
    xy:  FT_Fixed;
    dx:  FT_Fixed;
    yx:  FT_Fixed;
    yy:  FT_Fixed;
    dy:  FT_Fixed;
}

FT_Affine23 :: FT_Affine_23_;

/**************************************************************************
*
* @enum:
*   FT_Composite_Mode
*
* @description:
*   An enumeration listing the 'COLR' v1 composite modes used in
*   @FT_PaintComposite.  For more details on each paint mode, see
*   'https://www.w3.org/TR/compositing-1/#porterduffcompositingoperators'.
*
* @since:
*   2.13
*/
FT_Composite_Mode_ :: enum u32 {
    CLEAR          :: 0;
    SRC            :: 1;
    DEST           :: 2;
    SRC_OVER       :: 3;
    DEST_OVER      :: 4;
    SRC_IN         :: 5;
    DEST_IN        :: 6;
    SRC_OUT        :: 7;
    DEST_OUT       :: 8;
    SRC_ATOP       :: 9;
    DEST_ATOP      :: 10;
    XOR            :: 11;
    PLUS           :: 12;
    SCREEN         :: 13;
    OVERLAY        :: 14;
    DARKEN         :: 15;
    LIGHTEN        :: 16;
    COLOR_DODGE    :: 17;
    COLOR_BURN     :: 18;
    HARD_LIGHT     :: 19;
    SOFT_LIGHT     :: 20;
    DIFFERENCE     :: 21;
    EXCLUSION      :: 22;
    MULTIPLY       :: 23;
    HSL_HUE        :: 24;
    HSL_SATURATION :: 25;
    HSL_COLOR      :: 26;
    HSL_LUMINOSITY :: 27;
    MAX            :: 28;

    FT_COLR_COMPOSITE_CLEAR          :: CLEAR;
    FT_COLR_COMPOSITE_SRC            :: SRC;
    FT_COLR_COMPOSITE_DEST           :: DEST;
    FT_COLR_COMPOSITE_SRC_OVER       :: SRC_OVER;
    FT_COLR_COMPOSITE_DEST_OVER      :: DEST_OVER;
    FT_COLR_COMPOSITE_SRC_IN         :: SRC_IN;
    FT_COLR_COMPOSITE_DEST_IN        :: DEST_IN;
    FT_COLR_COMPOSITE_SRC_OUT        :: SRC_OUT;
    FT_COLR_COMPOSITE_DEST_OUT       :: DEST_OUT;
    FT_COLR_COMPOSITE_SRC_ATOP       :: SRC_ATOP;
    FT_COLR_COMPOSITE_DEST_ATOP      :: DEST_ATOP;
    FT_COLR_COMPOSITE_XOR            :: XOR;
    FT_COLR_COMPOSITE_PLUS           :: PLUS;
    FT_COLR_COMPOSITE_SCREEN         :: SCREEN;
    FT_COLR_COMPOSITE_OVERLAY        :: OVERLAY;
    FT_COLR_COMPOSITE_DARKEN         :: DARKEN;
    FT_COLR_COMPOSITE_LIGHTEN        :: LIGHTEN;
    FT_COLR_COMPOSITE_COLOR_DODGE    :: COLOR_DODGE;
    FT_COLR_COMPOSITE_COLOR_BURN     :: COLOR_BURN;
    FT_COLR_COMPOSITE_HARD_LIGHT     :: HARD_LIGHT;
    FT_COLR_COMPOSITE_SOFT_LIGHT     :: SOFT_LIGHT;
    FT_COLR_COMPOSITE_DIFFERENCE     :: DIFFERENCE;
    FT_COLR_COMPOSITE_EXCLUSION      :: EXCLUSION;
    FT_COLR_COMPOSITE_MULTIPLY       :: MULTIPLY;
    FT_COLR_COMPOSITE_HSL_HUE        :: HSL_HUE;
    FT_COLR_COMPOSITE_HSL_SATURATION :: HSL_SATURATION;
    FT_COLR_COMPOSITE_HSL_COLOR      :: HSL_COLOR;
    FT_COLR_COMPOSITE_HSL_LUMINOSITY :: HSL_LUMINOSITY;
    FT_COLR_COMPOSITE_MAX            :: MAX;
}

FT_Composite_Mode :: FT_Composite_Mode_;

/**************************************************************************
*
* @struct:
*   FT_OpaquePaint
*
* @description:
*   A structure representing an offset to a `Paint` value stored in any
*   of the paint tables of a 'COLR' v1 font.  Compare Offset<24> there.
*   When 'COLR' v1 paint tables represented by FreeType objects such as
*   @FT_PaintColrLayers, @FT_PaintComposite, or @FT_PaintTransform
*   reference downstream nested paint tables, we do not immediately
*   retrieve them but encapsulate their location in this type.  Use
*   @FT_Get_Paint to retrieve the actual @FT_COLR_Paint object that
*   describes the details of the respective paint table.
*
* @fields:
*   p ::
*     An internal offset to a Paint table, needs to be set to NULL before
*     passing this struct as an argument to @FT_Get_Paint.
*
*   insert_root_transform ::
*     An internal boolean to track whether an initial root transform is
*     to be provided.  Do not set this value.
*
* @since:
*   2.13
*/
FT_Opaque_Paint_ :: struct {
    p:                     *FT_Byte;
    insert_root_transform: FT_Bool;

    #scope_module
    _:                     [0] u8 #align 8; // Force FT_Opaque_Paint_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_OpaquePaint :: FT_Opaque_Paint_;

/**************************************************************************
*
* @struct:
*   FT_PaintColrLayers
*
* @description:
*   A structure representing a `PaintColrLayers` table of a 'COLR' v1
*   font.  This table describes a set of layers that are to be composited
*   with composite mode `FT_COLR_COMPOSITE_SRC_OVER`.  The return value
*   of this function is an @FT_LayerIterator initialized so that it can
*   be used with @FT_Get_Paint_Layers to retrieve the @FT_OpaquePaint
*   objects as references to each layer.
*
* @fields:
*   layer_iterator ::
*     The layer iterator that describes the layers of this paint.
*
* @since:
*   2.13
*/
FT_PaintColrLayers_ :: struct {
    layer_iterator: FT_LayerIterator;
}

FT_PaintColrLayers :: FT_PaintColrLayers_;

/**************************************************************************
*
* @struct:
*   FT_PaintSolid
*
* @description:
*   A structure representing a `PaintSolid` value of the 'COLR' v1
*   extensions, see 'https://github.com/googlefonts/colr-gradients-spec'.
*   Using a `PaintSolid` value means that the glyph layer filled with
*   this paint is solid-colored and does not contain a gradient.
*
* @fields:
*   color ::
*     The color information for this solid paint, see @FT_ColorIndex.
*
* @since:
*   2.13
*/
FT_PaintSolid_ :: struct {
    color: FT_ColorIndex;
}

FT_PaintSolid :: FT_PaintSolid_;

/**************************************************************************
*
* @struct:
*   FT_PaintLinearGradient
*
* @description:
*   A structure representing a `PaintLinearGradient` value of the 'COLR'
*   v1 extensions, see
*   'https://github.com/googlefonts/colr-gradients-spec'.  The glyph
*   layer filled with this paint is drawn filled with a linear gradient.
*
* @fields:
*   colorline ::
*     The @FT_ColorLine information for this paint, i.e., the list of
*     color stops along the gradient.
*
*   p0 ::
*     The starting point of the gradient definition in font units
*     represented as a 16.16 fixed-point `FT_Vector`.
*
*   p1 ::
*     The end point of the gradient definition in font units
*     represented as a 16.16 fixed-point `FT_Vector`.
*
*   p2 ::
*     Optional point~p2 to rotate the gradient in font units
*     represented as a 16.16 fixed-point `FT_Vector`.
*     Otherwise equal to~p0.
*
* @since:
*   2.13
*/
FT_PaintLinearGradient_ :: struct {
    colorline: FT_ColorLine;


    /* TODO: Potentially expose those as x0, y0 etc. */
    p0:        FT_Vector;
    p1:        FT_Vector;
    p2:        FT_Vector;
}

FT_PaintLinearGradient :: FT_PaintLinearGradient_;

/**************************************************************************
*
* @struct:
*   FT_PaintRadialGradient
*
* @description:
*   A structure representing a `PaintRadialGradient` value of the 'COLR'
*   v1 extensions, see
*   'https://github.com/googlefonts/colr-gradients-spec'.  The glyph
*   layer filled with this paint is drawn filled with a radial gradient.
*
* @fields:
*   colorline ::
*     The @FT_ColorLine information for this paint, i.e., the list of
*     color stops along the gradient.
*
*   c0 ::
*     The center of the starting point of the radial gradient in font
*     units represented as a 16.16 fixed-point `FT_Vector`.
*
*   r0 ::
*     The radius of the starting circle of the radial gradient in font
*     units represented as a 16.16 fixed-point value.
*
*   c1 ::
*     The center of the end point of the radial gradient in font units
*     represented as a 16.16 fixed-point `FT_Vector`.
*
*   r1 ::
*     The radius of the end circle of the radial gradient in font
*     units represented as a 16.16 fixed-point value.
*
* @since:
*   2.13
*/
FT_PaintRadialGradient_ :: struct {
    colorline: FT_ColorLine;

    c0:        FT_Vector;
    r0:        FT_Pos;
    c1:        FT_Vector;
    r1:        FT_Pos;
}

FT_PaintRadialGradient :: FT_PaintRadialGradient_;

/**************************************************************************
*
* @struct:
*   FT_PaintSweepGradient
*
* @description:
*   A structure representing a `PaintSweepGradient` value of the 'COLR'
*   v1 extensions, see
*   'https://github.com/googlefonts/colr-gradients-spec'.  The glyph
*   layer filled with this paint is drawn filled with a sweep gradient
*   from `start_angle` to `end_angle`.
*
* @fields:
*   colorline ::
*     The @FT_ColorLine information for this paint, i.e., the list of
*     color stops along the gradient.
*
*   center ::
*     The center of the sweep gradient in font units represented as a
*     vector of 16.16 fixed-point values.
*
*   start_angle ::
*     The start angle of the sweep gradient in 16.16 fixed-point
*     format specifying degrees divided by 180.0 (as in the
*     spec).  Multiply by 180.0f to receive degrees value.  Values are
*     given counter-clockwise, starting from the (positive) y~axis.
*
*   end_angle ::
*     The end angle of the sweep gradient in 16.16 fixed-point
*     format specifying degrees divided by 180.0 (as in the
*     spec).  Multiply by 180.0f to receive degrees value.  Values are
*     given counter-clockwise, starting from the (positive) y~axis.
*
* @since:
*   2.13
*/
FT_PaintSweepGradient_ :: struct {
    colorline:   FT_ColorLine;

    center:      FT_Vector;
    start_angle: FT_Fixed;
    end_angle:   FT_Fixed;
}

FT_PaintSweepGradient :: FT_PaintSweepGradient_;

/**************************************************************************
*
* @struct:
*   FT_PaintGlyph
*
* @description:
*   A structure representing a 'COLR' v1 `PaintGlyph` paint table.
*
* @fields:
*   paint ::
*     An opaque paint object pointing to a `Paint` table that serves as
*     the fill for the glyph ID.
*
*   glyphID ::
*     The glyph ID from the 'glyf' table, which serves as the contour
*     information that is filled with paint.
*
* @since:
*   2.13
*/
FT_PaintGlyph_ :: struct {
    paint:   FT_OpaquePaint;
    glyphID: FT_UInt;

    #scope_module
    _:       [0] u8 #align 8; // Force FT_PaintGlyph_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_PaintGlyph :: FT_PaintGlyph_;

/**************************************************************************
*
* @struct:
*   FT_PaintColrGlyph
*
* @description:
*   A structure representing a 'COLR' v1 `PaintColorGlyph` paint table.
*
* @fields:
*   glyphID ::
*     The glyph ID from the `BaseGlyphV1List` table that is drawn for
*     this paint.
*
* @since:
*   2.13
*/
FT_PaintColrGlyph_ :: struct {
    glyphID: FT_UInt;
}

FT_PaintColrGlyph :: FT_PaintColrGlyph_;

/**************************************************************************
*
* @struct:
*   FT_PaintTransform
*
* @description:
*   A structure representing a 'COLR' v1 `PaintTransform` paint table.
*
* @fields:
*   paint ::
*     An opaque paint that is subject to being transformed.
*
*   affine ::
*     A 2x3 transformation matrix in @FT_Affine23 format containing
*     16.16 fixed-point values.
*
* @since:
*   2.13
*/
FT_PaintTransform_ :: struct {
    paint:  FT_OpaquePaint;
    affine: FT_Affine23;
}

FT_PaintTransform :: FT_PaintTransform_;

/**************************************************************************
*
* @struct:
*   FT_PaintTranslate
*
* @description:
*   A structure representing a 'COLR' v1 `PaintTranslate` paint table.
*   Used for translating downstream paints by a given x and y~delta.
*
* @fields:
*   paint ::
*     An @FT_OpaquePaint object referencing the paint that is to be
*     rotated.
*
*   dx ::
*     Translation in x~direction in font units represented as a
*     16.16 fixed-point value.
*
*   dy ::
*     Translation in y~direction in font units represented as a
*     16.16 fixed-point value.
*
* @since:
*   2.13
*/
FT_PaintTranslate_ :: struct {
    paint: FT_OpaquePaint;

    dx:    FT_Fixed;
    dy:    FT_Fixed;
}

FT_PaintTranslate :: FT_PaintTranslate_;

/**************************************************************************
*
* @struct:
*   FT_PaintScale
*
* @description:
*   A structure representing all of the 'COLR' v1 'PaintScale*' paint
*   tables.  Used for scaling downstream paints by a given x and y~scale,
*   with a given center.  This structure is used for all 'PaintScale*'
*   types that are part of specification; fields of this structure are
*   filled accordingly.  If there is a center, the center values are set,
*   otherwise they are set to the zero coordinate.  If the source font
*   file has 'PaintScaleUniform*' set, the scale values are set
*   accordingly to the same value.
*
* @fields:
*   paint ::
*     An @FT_OpaquePaint object referencing the paint that is to be
*     scaled.
*
*   scale_x ::
*     Scale factor in x~direction represented as a
*     16.16 fixed-point value.
*
*   scale_y ::
*     Scale factor in y~direction represented as a
*     16.16 fixed-point value.
*
*   center_x ::
*     x~coordinate of center point to scale from represented as a
*     16.16 fixed-point value.
*
*   center_y ::
*     y~coordinate of center point to scale from represented as a
*     16.16 fixed-point value.
*
* @since:
*   2.13
*/
FT_PaintScale_ :: struct {
    paint:    FT_OpaquePaint;

    scale_x:  FT_Fixed;
    scale_y:  FT_Fixed;

    center_x: FT_Fixed;
    center_y: FT_Fixed;
}

FT_PaintScale :: FT_PaintScale_;

/**************************************************************************
*
* @struct:
*   FT_PaintRotate
*
* @description:
*   A structure representing a 'COLR' v1 `PaintRotate` paint table.  Used
*   for rotating downstream paints with a given center and angle.
*
* @fields:
*   paint ::
*     An @FT_OpaquePaint object referencing the paint that is to be
*     rotated.
*
*   angle ::
*     The rotation angle that is to be applied in degrees divided by
*     180.0 (as in the spec) represented as a 16.16 fixed-point
*     value.  Multiply by 180.0f to receive degrees value.
*
*   center_x ::
*     The x~coordinate of the pivot point of the rotation in font
*     units represented as a 16.16 fixed-point value.
*
*   center_y ::
*     The y~coordinate of the pivot point of the rotation in font
*     units represented as a 16.16 fixed-point value.
*
* @since:
*   2.13
*/
FT_PaintRotate_ :: struct {
    paint:    FT_OpaquePaint;

    angle:    FT_Fixed;

    center_x: FT_Fixed;
    center_y: FT_Fixed;
}

FT_PaintRotate :: FT_PaintRotate_;

/**************************************************************************
*
* @struct:
*   FT_PaintSkew
*
* @description:
*   A structure representing a 'COLR' v1 `PaintSkew` paint table.  Used
*   for skewing or shearing downstream paints by a given center and
*   angle.
*
* @fields:
*   paint ::
*     An @FT_OpaquePaint object referencing the paint that is to be
*     skewed.
*
*   x_skew_angle ::
*     The skewing angle in x~direction in degrees divided by 180.0
*     (as in the spec) represented as a 16.16 fixed-point
*     value. Multiply by 180.0f to receive degrees.
*
*   y_skew_angle ::
*     The skewing angle in y~direction in degrees divided by 180.0
*     (as in the spec) represented as a 16.16 fixed-point
*     value.  Multiply by 180.0f to receive degrees.
*
*   center_x ::
*     The x~coordinate of the pivot point of the skew in font units
*     represented as a 16.16 fixed-point value.
*
*   center_y ::
*     The y~coordinate of the pivot point of the skew in font units
*     represented as a 16.16 fixed-point value.
*
* @since:
*   2.13
*/
FT_PaintSkew_ :: struct {
    paint:        FT_OpaquePaint;

    x_skew_angle: FT_Fixed;
    y_skew_angle: FT_Fixed;

    center_x:     FT_Fixed;
    center_y:     FT_Fixed;
}

FT_PaintSkew :: FT_PaintSkew_;

/**************************************************************************
*
* @struct:
*   FT_PaintComposite
*
* @description:
*   A structure representing a 'COLR' v1 `PaintComposite` paint table.
*   Used for compositing two paints in a 'COLR' v1 directed acyclic graph.
*
* @fields:
*   source_paint ::
*     An @FT_OpaquePaint object referencing the source that is to be
*     composited.
*
*   composite_mode ::
*     An @FT_Composite_Mode enum value determining the composition
*     operation.
*
*   backdrop_paint ::
*     An @FT_OpaquePaint object referencing the backdrop paint that
*     `source_paint` is composited onto.
*
* @since:
*   2.13
*/
FT_PaintComposite_ :: struct {
    source_paint:   FT_OpaquePaint;
    composite_mode: FT_Composite_Mode;
    backdrop_paint: FT_OpaquePaint;
}

FT_PaintComposite :: FT_PaintComposite_;

/**************************************************************************
*
* @union:
*   FT_COLR_Paint
*
* @description:
*   A union object representing format and details of a paint table of a
*   'COLR' v1 font, see
*   'https://github.com/googlefonts/colr-gradients-spec'.  Use
*   @FT_Get_Paint to retrieve a @FT_COLR_Paint for an @FT_OpaquePaint
*   object.
*
* @fields:
*   format ::
*     The gradient format for this Paint structure.
*
*   u ::
*     Union of all paint table types:
*
*       * @FT_PaintColrLayers
*       * @FT_PaintGlyph
*       * @FT_PaintSolid
*       * @FT_PaintLinearGradient
*       * @FT_PaintRadialGradient
*       * @FT_PaintSweepGradient
*       * @FT_PaintTransform
*       * @FT_PaintTranslate
*       * @FT_PaintRotate
*       * @FT_PaintSkew
*       * @FT_PaintComposite
*       * @FT_PaintColrGlyph
*
* @since:
*   2.13
*/
FT_COLR_Paint_ :: struct {
    format: FT_PaintFormat;

    u:      union {
        colr_layers:     FT_PaintColrLayers;
        glyph:           FT_PaintGlyph;
        solid:           FT_PaintSolid;
        linear_gradient: FT_PaintLinearGradient;
        radial_gradient: FT_PaintRadialGradient;
        sweep_gradient:  FT_PaintSweepGradient;
        transform:       FT_PaintTransform;
        translate:       FT_PaintTranslate;
        scale:           FT_PaintScale;
        rotate:          FT_PaintRotate;
        skew:            FT_PaintSkew;
        composite:       FT_PaintComposite;
        colr_glyph:      FT_PaintColrGlyph;
    };
}

FT_COLR_Paint :: FT_COLR_Paint_;

/**************************************************************************
*
* @enum:
*   FT_Color_Root_Transform
*
* @description:
*   An enumeration to specify whether @FT_Get_Color_Glyph_Paint is to
*   return a root transform to configure the client's graphics context
*   matrix.
*
* @values:
*   FT_COLOR_INCLUDE_ROOT_TRANSFORM ::
*     Do include the root transform as the initial @FT_COLR_Paint object.
*
*   FT_COLOR_NO_ROOT_TRANSFORM ::
*     Do not output an initial root transform.
*
* @since:
*   2.13
*/
FT_Color_Root_Transform_ :: enum u32 {
    INCLUDE_ROOT_TRANSFORM :: 0;
    NO_ROOT_TRANSFORM      :: 1;

    ROOT_TRANSFORM_MAX     :: 2;

    FT_COLOR_INCLUDE_ROOT_TRANSFORM :: INCLUDE_ROOT_TRANSFORM;
    FT_COLOR_NO_ROOT_TRANSFORM      :: NO_ROOT_TRANSFORM;

    FT_COLOR_ROOT_TRANSFORM_MAX     :: ROOT_TRANSFORM_MAX;
}

FT_Color_Root_Transform :: FT_Color_Root_Transform_;

/**************************************************************************
*
* @struct:
*   FT_ClipBox
*
* @description:
*   A structure representing a 'COLR' v1 'ClipBox' table.  'COLR' v1
*   glyphs may optionally define a clip box for aiding allocation or
*   defining a maximum drawable region.  Use @FT_Get_Color_Glyph_ClipBox
*   to retrieve it.
*
* @fields:
*   bottom_left ::
*     The bottom left corner of the clip box as an @FT_Vector with
*     fixed-point coordinates in 26.6 format.
*
*   top_left ::
*     The top left corner of the clip box as an @FT_Vector with
*     fixed-point coordinates in 26.6 format.
*
*   top_right ::
*     The top right corner of the clip box as an @FT_Vector with
*     fixed-point coordinates in 26.6 format.
*
*   bottom_right ::
*     The bottom right corner of the clip box as an @FT_Vector with
*     fixed-point coordinates in 26.6 format.
*
* @since:
*   2.13
*/
FT_ClipBox_ :: struct {
    bottom_left:  FT_Vector;
    top_left:     FT_Vector;
    top_right:    FT_Vector;
    bottom_right: FT_Vector;
}

FT_ClipBox :: FT_ClipBox_;

/**************************************************************************
*
* @function:
*   FT_Get_Color_Glyph_Paint
*
* @description:
*   This is the starting point and interface to color gradient
*   information in a 'COLR' v1 table in OpenType fonts to recursively
*   retrieve the paint tables for the directed acyclic graph of a colored
*   glyph, given a glyph ID.
*
*     https://github.com/googlefonts/colr-gradients-spec
*
*   In a 'COLR' v1 font, each color glyph defines a directed acyclic
*   graph of nested paint tables, such as `PaintGlyph`, `PaintSolid`,
*   `PaintLinearGradient`, `PaintRadialGradient`, and so on.  Using this
*   function and specifying a glyph ID, one retrieves the root paint
*   table for this glyph ID.
*
*   This function allows control whether an initial root transform is
*   returned to configure scaling, transform, and translation correctly
*   on the client's graphics context.  The initial root transform is
*   computed and returned according to the values configured for @FT_Size
*   and @FT_Set_Transform on the @FT_Face object, see below for details
*   of the `root_transform` parameter.  This has implications for a
*   client 'COLR' v1 implementation: When this function returns an
*   initially computed root transform, at the time of executing the
*   @FT_PaintGlyph operation, the contours should be retrieved using
*   @FT_Load_Glyph at unscaled, untransformed size.  This is because the
*   root transform applied to the graphics context will take care of
*   correct scaling.
*
*   Alternatively, to allow hinting of contours, at the time of executing
*   @FT_Load_Glyph, the current graphics context transformation matrix
*   can be decomposed into a scaling matrix and a remainder, and
*   @FT_Load_Glyph can be used to retrieve the contours at scaled size.
*   Care must then be taken to blit or clip to the graphics context with
*   taking this remainder transformation into account.
*
* @input:
*   face ::
*     A handle to the parent face object.
*
*   base_glyph ::
*     The glyph index for which to retrieve the root paint table.
*
*   root_transform ::
*     Specifies whether an initially computed root is returned by the
*     @FT_PaintTransform operation to account for the activated size
*     (see @FT_Activate_Size) and the configured transform and translate
*     (see @FT_Set_Transform).
*
*     This root transform is returned before nodes of the glyph graph of
*     the font are returned.  Subsequent @FT_COLR_Paint structures
*     contain unscaled and untransformed values.  The inserted root
*     transform enables the client application to apply an initial
*     transform to its graphics context.  When executing subsequent
*     FT_COLR_Paint operations, values from @FT_COLR_Paint operations
*     will ultimately be correctly scaled because of the root transform
*     applied to the graphics context.  Use
*     @FT_COLOR_INCLUDE_ROOT_TRANSFORM to include the root transform, use
*     @FT_COLOR_NO_ROOT_TRANSFORM to not include it.  The latter may be
*     useful when traversing the 'COLR' v1 glyph graph and reaching a
*     @FT_PaintColrGlyph.  When recursing into @FT_PaintColrGlyph and
*     painting that inline, no additional root transform is needed as it
*     has already been applied to the graphics context at the beginning
*     of drawing this glyph.
*
* @output:
*   paint ::
*     The @FT_OpaquePaint object that references the actual paint table.
*
*     The respective actual @FT_COLR_Paint object is retrieved via
*     @FT_Get_Paint.
*
* @return:
*   Value~1 if everything is OK.  If no color glyph is found, or the root
*   paint could not be retrieved, value~0 gets returned.  In case of an
*   error, value~0 is returned also.
*
* @since:
*   2.13
*/
FT_Get_Color_Glyph_Paint :: (face: FT_Face, base_glyph: FT_UInt, root_transform: FT_Color_Root_Transform, paint: *FT_OpaquePaint) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Color_Glyph_ClipBox
*
* @description:
*   Search for a 'COLR' v1 clip box for the specified `base_glyph` and
*   fill the `clip_box` parameter with the 'COLR' v1 'ClipBox' information
*   if one is found.
*
* @input:
*   face ::
*     A handle to the parent face object.
*
*   base_glyph ::
*     The glyph index for which to retrieve the clip box.
*
* @output:
*   clip_box ::
*     The clip box for the requested `base_glyph` if one is found.  The
*     clip box is computed taking scale and transformations configured on
*     the @FT_Face into account.  @FT_ClipBox contains @FT_Vector values
*     in 26.6 format.
*
* @return:
*   Value~1 if a clip box is found.  If no clip box is found or an error
*   occurred, value~0 is returned.
*
* @note:
*   To retrieve the clip box in font units, reset scale to units-per-em
*   and remove transforms configured using @FT_Set_Transform.
*
* @since:
*   2.13
*/
FT_Get_Color_Glyph_ClipBox :: (face: FT_Face, base_glyph: FT_UInt, clip_box: *FT_ClipBox) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Paint_Layers
*
* @description:
*   Access the layers of a `PaintColrLayers` table.
*
*   If the root paint of a color glyph, or a nested paint of a 'COLR'
*   glyph is a `PaintColrLayers` table, this function retrieves the
*   layers of the `PaintColrLayers` table.
*
*   The @FT_PaintColrLayers object contains an @FT_LayerIterator, which
*   is used here to iterate over the layers.  Each layer is returned as
*   an @FT_OpaquePaint object, which then can be used with @FT_Get_Paint
*   to retrieve the actual paint object.
*
* @input:
*   face ::
*     A handle to the parent face object.
*
* @inout:
*   iterator ::
*     The @FT_LayerIterator from an @FT_PaintColrLayers object, for which
*     the layers are to be retrieved.  The internal state of the iterator
*     is incremented after one call to this function for retrieving one
*     layer.
*
* @output:
*   paint ::
*     The @FT_OpaquePaint object that references the actual paint table.
*     The respective actual @FT_COLR_Paint object is retrieved via
*     @FT_Get_Paint.
*
* @return:
*   Value~1 if everything is OK.  Value~0 gets returned when the paint
*   object can not be retrieved or any other error occurs.
*
* @since:
*   2.13
*/
FT_Get_Paint_Layers :: (face: FT_Face, iterator: *FT_LayerIterator, paint: *FT_OpaquePaint) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Colorline_Stops
*
* @description:
*   This is an interface to color gradient information in a 'COLR' v1
*   table in OpenType fonts to iteratively retrieve the gradient and
*   solid fill information for colored glyph layers for a specified glyph
*   ID.
*
*     https://github.com/googlefonts/colr-gradients-spec
*
* @input:
*   face ::
*     A handle to the parent face object.
*
* @inout:
*   iterator ::
*     The retrieved @FT_ColorStopIterator, configured on an @FT_ColorLine,
*     which in turn got retrieved via paint information in
*     @FT_PaintLinearGradient or @FT_PaintRadialGradient.
*
* @output:
*   color_stop ::
*     Color index and alpha value for the retrieved color stop.
*
* @return:
*   Value~1 if everything is OK.  If there are no more color stops,
*   value~0 gets returned.  In case of an error, value~0 is returned
*   also.
*
* @since:
*   2.13
*/
FT_Get_Colorline_Stops :: (face: FT_Face, color_stop: *FT_ColorStop, iterator: *FT_ColorStopIterator) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*  FT_Get_Paint
*
* @description:
*   Access the details of a paint using an @FT_OpaquePaint opaque paint
*   object, which internally stores the offset to the respective `Paint`
*   object in the 'COLR' table.
*
* @input:
*   face ::
*     A handle to the parent face object.
*
*   opaque_paint ::
*     The opaque paint object for which the underlying @FT_COLR_Paint
*     data is to be retrieved.
*
* @output:
*   paint ::
*     The specific @FT_COLR_Paint object containing information coming
*     from one of the font's `Paint*` tables.
*
* @return:
*   Value~1 if everything is OK.  Value~0 if no details can be found for
*   this paint or any other error occurred.
*
* @since:
*   2.13
*/
FT_Get_Paint :: (face: FT_Face, opaque_paint: FT_OpaquePaint, paint: *FT_COLR_Paint) -> FT_Bool #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Init
*
* @description:
*   Initialize a pointer to an @FT_Bitmap structure.
*
* @inout:
*   abitmap ::
*     A pointer to the bitmap structure.
*
* @note:
*   A deprecated name for the same function is `FT_Bitmap_New`.
*/
FT_Bitmap_Init :: (abitmap: *FT_Bitmap) #foreign freetype;

/* deprecated */
FT_Bitmap_New :: (abitmap: *FT_Bitmap) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Copy
*
* @description:
*   Copy a bitmap into another one.
*
* @input:
*   library ::
*     A handle to a library object.
*
*   source ::
*     A handle to the source bitmap.
*
* @output:
*   target ::
*     A handle to the target bitmap.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   `source->buffer` and `target->buffer` must neither be equal nor
*   overlap.
*/
FT_Bitmap_Copy :: (library: FT_Library, source: *FT_Bitmap, target: *FT_Bitmap) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Embolden
*
* @description:
*   Embolden a bitmap.  The new bitmap will be about `xStrength` pixels
*   wider and `yStrength` pixels higher.  The left and bottom borders are
*   kept unchanged.
*
* @input:
*   library ::
*     A handle to a library object.
*
*   xStrength ::
*     How strong the glyph is emboldened horizontally.  Expressed in 26.6
*     pixel format.
*
*   yStrength ::
*     How strong the glyph is emboldened vertically.  Expressed in 26.6
*     pixel format.
*
* @inout:
*   bitmap ::
*     A handle to the target bitmap.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The current implementation restricts `xStrength` to be less than or
*   equal to~8 if bitmap is of pixel_mode @FT_PIXEL_MODE_MONO.
*
*   If you want to embolden the bitmap owned by a @FT_GlyphSlotRec, you
*   should call @FT_GlyphSlot_Own_Bitmap on the slot first.
*
*   Bitmaps in @FT_PIXEL_MODE_GRAY2 and @FT_PIXEL_MODE_GRAY@ format are
*   converted to @FT_PIXEL_MODE_GRAY format (i.e., 8bpp).
*/
FT_Bitmap_Embolden :: (library: FT_Library, bitmap: *FT_Bitmap, xStrength: FT_Pos, yStrength: FT_Pos) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Convert
*
* @description:
*   Convert a bitmap object with depth 1bpp, 2bpp, 4bpp, 8bpp or 32bpp to
*   a bitmap object with depth 8bpp, making the number of used bytes per
*   line (a.k.a. the 'pitch') a multiple of `alignment`.
*
* @input:
*   library ::
*     A handle to a library object.
*
*   source ::
*     The source bitmap.
*
*   alignment ::
*     The pitch of the bitmap is a multiple of this argument.  Common
*     values are 1, 2, or 4.
*
* @output:
*   target ::
*     The target bitmap.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   It is possible to call @FT_Bitmap_Convert multiple times without
*   calling @FT_Bitmap_Done (the memory is simply reallocated).
*
*   Use @FT_Bitmap_Done to finally remove the bitmap object.
*
*   The `library` argument is taken to have access to FreeType's memory
*   handling functions.
*
*   `source->buffer` and `target->buffer` must neither be equal nor
*   overlap.
*/
FT_Bitmap_Convert :: (library: FT_Library, source: *FT_Bitmap, target: *FT_Bitmap, alignment: FT_Int) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Blend
*
* @description:
*   Blend a bitmap onto another bitmap, using a given color.
*
* @input:
*   library ::
*     A handle to a library object.
*
*   source ::
*     The source bitmap, which can have any @FT_Pixel_Mode format.
*
*   source_offset ::
*     The offset vector to the upper left corner of the source bitmap in
*     26.6 pixel format.  It should represent an integer offset; the
*     function will set the lowest six bits to zero to enforce that.
*
*   color ::
*     The color used to draw `source` onto `target`.
*
* @inout:
*   target ::
*     A handle to an `FT_Bitmap` object.  It should be either initialized
*     as empty with a call to @FT_Bitmap_Init, or it should be of type
*     @FT_PIXEL_MODE_BGRA.
*
*   atarget_offset ::
*     The offset vector to the upper left corner of the target bitmap in
*     26.6 pixel format.  It should represent an integer offset; the
*     function will set the lowest six bits to zero to enforce that.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function doesn't perform clipping.
*
*   The bitmap in `target` gets allocated or reallocated as needed; the
*   vector `atarget_offset` is updated accordingly.
*
*   In case of allocation or reallocation, the bitmap's pitch is set to
*   `4 * width`.  Both `source` and `target` must have the same bitmap
*   flow (as indicated by the sign of the `pitch` field).
*
*   `source->buffer` and `target->buffer` must neither be equal nor
*   overlap.
*
* @since:
*   2.10
*/
FT_Bitmap_Blend :: (library: FT_Library, source: *FT_Bitmap, source_offset: FT_Vector, target: *FT_Bitmap, atarget_offset: *FT_Vector, color: FT_Color) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_GlyphSlot_Own_Bitmap
*
* @description:
*   Make sure that a glyph slot owns `slot->bitmap`.
*
* @input:
*   slot ::
*     The glyph slot.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function is to be used in combination with @FT_Bitmap_Embolden.
*/
FT_GlyphSlot_Own_Bitmap :: (slot: FT_GlyphSlot) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Bitmap_Done
*
* @description:
*   Destroy a bitmap object initialized with @FT_Bitmap_Init.
*
* @input:
*   library ::
*     A handle to a library object.
*
*   bitmap ::
*     The bitmap object to be freed.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The `library` argument is taken to have access to FreeType's memory
*   handling functions.
*/
FT_Bitmap_Done :: (library: FT_Library, bitmap: *FT_Bitmap) -> FT_Error #foreign freetype;

FT_Glyph_Class_ :: struct {}

/* forward declaration to a private type */
FT_Glyph_Class :: FT_Glyph_Class_;

/**************************************************************************
*
* @type:
*   FT_Glyph
*
* @description:
*   Handle to an object used to model generic glyph images.  It is a
*   pointer to the @FT_GlyphRec structure and can contain a glyph bitmap
*   or pointer.
*
* @note:
*   Glyph objects are not owned by the library.  You must thus release
*   them manually (through @FT_Done_Glyph) _before_ calling
*   @FT_Done_FreeType.
*/
FT_Glyph :: *FT_GlyphRec_;

/**************************************************************************
*
* @struct:
*   FT_GlyphRec
*
* @description:
*   The root glyph structure contains a given glyph image plus its advance
*   width in 16.16 fixed-point format.
*
* @fields:
*   library ::
*     A handle to the FreeType library object.
*
*   clazz ::
*     A pointer to the glyph's class.  Private.
*
*   format ::
*     The format of the glyph's image.
*
*   advance ::
*     A 16.16 vector that gives the glyph's advance width.
*/
FT_GlyphRec_ :: struct {
    library: FT_Library;
    clazz:   *FT_Glyph_Class;
    format:  FT_Glyph_Format;
    advance: FT_Vector;
}

FT_GlyphRec :: FT_GlyphRec_;

/**************************************************************************
*
* @type:
*   FT_BitmapGlyph
*
* @description:
*   A handle to an object used to model a bitmap glyph image.  This is a
*   'sub-class' of @FT_Glyph, and a pointer to @FT_BitmapGlyphRec.
*/
FT_BitmapGlyph :: *FT_BitmapGlyphRec_;

/**************************************************************************
*
* @struct:
*   FT_BitmapGlyphRec
*
* @description:
*   A structure used for bitmap glyph images.  This really is a
*   'sub-class' of @FT_GlyphRec.
*
* @fields:
*   root ::
*     The root fields of @FT_Glyph.
*
*   left ::
*     The left-side bearing, i.e., the horizontal distance from the
*     current pen position to the left border of the glyph bitmap.
*
*   top ::
*     The top-side bearing, i.e., the vertical distance from the current
*     pen position to the top border of the glyph bitmap.  This distance
*     is positive for upwards~y!
*
*   bitmap ::
*     A descriptor for the bitmap.
*
* @note:
*   You can typecast an @FT_Glyph to @FT_BitmapGlyph if you have
*   `glyph->format == FT_GLYPH_FORMAT_BITMAP`.  This lets you access the
*   bitmap's contents easily.
*
*   The corresponding pixel buffer is always owned by @FT_BitmapGlyph and
*   is thus created and destroyed with it.
*/
FT_BitmapGlyphRec_ :: struct {
    root:   FT_GlyphRec;
    left:   FT_Int;
    top:    FT_Int;
    bitmap: FT_Bitmap;
}

FT_BitmapGlyphRec :: FT_BitmapGlyphRec_;

/**************************************************************************
*
* @type:
*   FT_OutlineGlyph
*
* @description:
*   A handle to an object used to model an outline glyph image.  This is a
*   'sub-class' of @FT_Glyph, and a pointer to @FT_OutlineGlyphRec.
*/
FT_OutlineGlyph :: *FT_OutlineGlyphRec_;

/**************************************************************************
*
* @struct:
*   FT_OutlineGlyphRec
*
* @description:
*   A structure used for outline (vectorial) glyph images.  This really is
*   a 'sub-class' of @FT_GlyphRec.
*
* @fields:
*   root ::
*     The root @FT_Glyph fields.
*
*   outline ::
*     A descriptor for the outline.
*
* @note:
*   You can typecast an @FT_Glyph to @FT_OutlineGlyph if you have
*   `glyph->format == FT_GLYPH_FORMAT_OUTLINE`.  This lets you access the
*   outline's content easily.
*
*   As the outline is extracted from a glyph slot, its coordinates are
*   expressed normally in 26.6 pixels, unless the flag @FT_LOAD_NO_SCALE
*   was used in @FT_Load_Glyph or @FT_Load_Char.
*
*   The outline's tables are always owned by the object and are destroyed
*   with it.
*/
FT_OutlineGlyphRec_ :: struct {
    root:    FT_GlyphRec;
    outline: FT_Outline;
}

FT_OutlineGlyphRec :: FT_OutlineGlyphRec_;

/**************************************************************************
*
* @type:
*   FT_SvgGlyph
*
* @description:
*   A handle to an object used to model an SVG glyph.  This is a
*   'sub-class' of @FT_Glyph, and a pointer to @FT_SvgGlyphRec.
*
* @since:
*   2.12
*/
FT_SvgGlyph :: *FT_SvgGlyphRec_;

/**************************************************************************
*
* @struct:
*   FT_SvgGlyphRec
*
* @description:
*   A structure used for OT-SVG glyphs.  This is a 'sub-class' of
*   @FT_GlyphRec.
*
* @fields:
*   root ::
*     The root @FT_GlyphRec fields.
*
*   svg_document ::
*     A pointer to the SVG document.
*
*   svg_document_length ::
*     The length of `svg_document`.
*
*   glyph_index ::
*     The index of the glyph to be rendered.
*
*   metrics ::
*     A metrics object storing the size information.
*
*   units_per_EM ::
*     The size of the EM square.
*
*   start_glyph_id ::
*     The first glyph ID in the glyph range covered by this document.
*
*   end_glyph_id ::
*     The last glyph ID in the glyph range covered by this document.
*
*   transform ::
*     A 2x2 transformation matrix to apply to the glyph while rendering
*     it.
*
*   delta ::
*     Translation to apply to the glyph while rendering.
*
* @note:
*   The Glyph Management API requires @FT_Glyph or its 'sub-class' to have
*   all the information needed to completely define the glyph's rendering.
*   Outline-based glyphs can directly apply transformations to the outline
*   but this is not possible for an SVG document that hasn't been parsed.
*   Therefore, the transformation is stored along with the document.  In
*   the absence of a 'ViewBox' or 'Width'/'Height' attribute, the size of
*   the ViewPort should be assumed to be 'units_per_EM'.
*/
FT_SvgGlyphRec_ :: struct {
    root:                FT_GlyphRec;

    svg_document:        *FT_Byte;
    svg_document_length: FT_ULong;

    glyph_index:         FT_UInt;

    metrics:             FT_Size_Metrics;
    units_per_EM:        FT_UShort;

    start_glyph_id:      FT_UShort;
    end_glyph_id:        FT_UShort;

    transform:           FT_Matrix;
    delta:               FT_Vector;
}

FT_SvgGlyphRec :: FT_SvgGlyphRec_;

/**************************************************************************
*
* @function:
*   FT_New_Glyph
*
* @description:
*   A function used to create a new empty glyph image.  Note that the
*   created @FT_Glyph object must be released with @FT_Done_Glyph.
*
* @input:
*   library ::
*     A handle to the FreeType library object.
*
*   format ::
*     The format of the glyph's image.
*
* @output:
*   aglyph ::
*     A handle to the glyph object.
*
* @return:
*   FreeType error code.  0~means success.
*
* @since:
*   2.10
*/
FT_New_Glyph :: (library: FT_Library, format: FT_Glyph_Format, aglyph: *FT_Glyph) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Glyph
*
* @description:
*   A function used to extract a glyph image from a slot.  Note that the
*   created @FT_Glyph object must be released with @FT_Done_Glyph.
*
* @input:
*   slot ::
*     A handle to the source glyph slot.
*
* @output:
*   aglyph ::
*     A handle to the glyph object.  `NULL` in case of error.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Because `*aglyph->advance.x` and `*aglyph->advance.y` are 16.16
*   fixed-point numbers, `slot->advance.x` and `slot->advance.y` (which
*   are in 26.6 fixed-point format) must be in the range ]-32768;32768[.
*/
FT_Get_Glyph :: (slot: FT_GlyphSlot, aglyph: *FT_Glyph) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Glyph_Copy
*
* @description:
*   A function used to copy a glyph image.  Note that the created
*   @FT_Glyph object must be released with @FT_Done_Glyph.
*
* @input:
*   source ::
*     A handle to the source glyph object.
*
* @output:
*   target ::
*     A handle to the target glyph object.  `NULL` in case of error.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Glyph_Copy :: (source: FT_Glyph, target: *FT_Glyph) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Glyph_Transform
*
* @description:
*   Transform a glyph image if its format is scalable.
*
* @inout:
*   glyph ::
*     A handle to the target glyph object.
*
* @input:
*   matrix ::
*     A pointer to a 2x2 matrix to apply.
*
*   delta ::
*     A pointer to a 2d vector to apply.  Coordinates are expressed in
*     1/64 of a pixel.
*
* @return:
*   FreeType error code (if not 0, the glyph format is not scalable).
*
* @note:
*   The 2x2 transformation matrix is also applied to the glyph's advance
*   vector.
*/
FT_Glyph_Transform :: (glyph: FT_Glyph, matrix: *FT_Matrix, delta: *FT_Vector) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @enum:
*   FT_Glyph_BBox_Mode
*
* @description:
*   The mode how the values of @FT_Glyph_Get_CBox are returned.
*
* @values:
*   FT_GLYPH_BBOX_UNSCALED ::
*     Return unscaled font units.
*
*   FT_GLYPH_BBOX_SUBPIXELS ::
*     Return unfitted 26.6 coordinates.
*
*   FT_GLYPH_BBOX_GRIDFIT ::
*     Return grid-fitted 26.6 coordinates.
*
*   FT_GLYPH_BBOX_TRUNCATE ::
*     Return coordinates in integer pixels.
*
*   FT_GLYPH_BBOX_PIXELS ::
*     Return grid-fitted pixel coordinates.
*/
FT_Glyph_BBox_Mode_ :: enum u32 {
    UNSCALED  :: 0;
    SUBPIXELS :: 0;
    GRIDFIT   :: 1;
    TRUNCATE  :: 2;
    PIXELS    :: 3;

    FT_GLYPH_BBOX_UNSCALED  :: UNSCALED;
    FT_GLYPH_BBOX_SUBPIXELS :: SUBPIXELS;
    FT_GLYPH_BBOX_GRIDFIT   :: GRIDFIT;
    FT_GLYPH_BBOX_TRUNCATE  :: TRUNCATE;
    FT_GLYPH_BBOX_PIXELS    :: PIXELS;
}

FT_Glyph_BBox_Mode :: FT_Glyph_BBox_Mode_;

/**************************************************************************
*
* @function:
*   FT_Glyph_Get_CBox
*
* @description:
*   Return a glyph's 'control box'.  The control box encloses all the
*   outline's points, including Bezier control points.  Though it
*   coincides with the exact bounding box for most glyphs, it can be
*   slightly larger in some situations (like when rotating an outline that
*   contains Bezier outside arcs).
*
*   Computing the control box is very fast, while getting the bounding box
*   can take much more time as it needs to walk over all segments and arcs
*   in the outline.  To get the latter, you can use the 'ftbbox'
*   component, which is dedicated to this single task.
*
* @input:
*   glyph ::
*     A handle to the source glyph object.
*
*   mode ::
*     The mode that indicates how to interpret the returned bounding box
*     values.
*
* @output:
*   acbox ::
*     The glyph coordinate bounding box.  Coordinates are expressed in
*     1/64 of pixels if it is grid-fitted.
*
* @note:
*   Coordinates are relative to the glyph origin, using the y~upwards
*   convention.
*
*   If the glyph has been loaded with @FT_LOAD_NO_SCALE, `bbox_mode` must
*   be set to @FT_GLYPH_BBOX_UNSCALED to get unscaled font units in 26.6
*   pixel format.  The value @FT_GLYPH_BBOX_SUBPIXELS is another name for
*   this constant.
*
*   If the font is tricky and the glyph has been loaded with
*   @FT_LOAD_NO_SCALE, the resulting CBox is meaningless.  To get
*   reasonable values for the CBox it is necessary to load the glyph at a
*   large ppem value (so that the hinting instructions can properly shift
*   and scale the subglyphs), then extracting the CBox, which can be
*   eventually converted back to font units.
*
*   Note that the maximum coordinates are exclusive, which means that one
*   can compute the width and height of the glyph image (be it in integer
*   or 26.6 pixels) as:
*
*   ```
*     width  = bbox.xMax - bbox.xMin;
*     height = bbox.yMax - bbox.yMin;
*   ```
*
*   Note also that for 26.6 coordinates, if `bbox_mode` is set to
*   @FT_GLYPH_BBOX_GRIDFIT, the coordinates will also be grid-fitted,
*   which corresponds to:
*
*   ```
*     bbox.xMin = FLOOR(bbox.xMin);
*     bbox.yMin = FLOOR(bbox.yMin);
*     bbox.xMax = CEILING(bbox.xMax);
*     bbox.yMax = CEILING(bbox.yMax);
*   ```
*
*   To get the bbox in pixel coordinates, set `bbox_mode` to
*   @FT_GLYPH_BBOX_TRUNCATE.
*
*   To get the bbox in grid-fitted pixel coordinates, set `bbox_mode` to
*   @FT_GLYPH_BBOX_PIXELS.
*/
FT_Glyph_Get_CBox :: (glyph: FT_Glyph, bbox_mode: FT_UInt, acbox: *FT_BBox) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Glyph_To_Bitmap
*
* @description:
*   Convert a given glyph object to a bitmap glyph object.
*
* @inout:
*   the_glyph ::
*     A pointer to a handle to the target glyph.
*
* @input:
*   render_mode ::
*     An enumeration that describes how the data is rendered.
*
*   origin ::
*     A pointer to a vector used to translate the glyph image before
*     rendering.  Can be~0 (if no translation).  The origin is expressed
*     in 26.6 pixels.
*
*   destroy ::
*     A boolean that indicates that the original glyph image should be
*     destroyed by this function.  It is never destroyed in case of error.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   This function does nothing if the glyph format isn't scalable.
*
*   The glyph image is translated with the `origin` vector before
*   rendering.
*
*   The first parameter is a pointer to an @FT_Glyph handle that will be
*   _replaced_ by this function (with newly allocated data).  Typically,
*   you would do something like the following (omitting error handling).
*
*   ```
*     FT_Glyph        glyph;
*     FT_BitmapGlyph  glyph_bitmap;
*
*
*     // load glyph
*     error = FT_Load_Char( face, glyph_index, FT_LOAD_DEFAULT );
*
*     // extract glyph image
*     error = FT_Get_Glyph( face->glyph, &glyph );
*
*     // convert to a bitmap (default render mode + destroying old)
*     if ( glyph->format != FT_GLYPH_FORMAT_BITMAP )
*     {
*       error = FT_Glyph_To_Bitmap( &glyph, FT_RENDER_MODE_NORMAL,
*                                   0, 1 );
*       if ( error ) // `glyph' unchanged
*         ...
*     }
*
*     // access bitmap content by typecasting
*     glyph_bitmap = (FT_BitmapGlyph)glyph;
*
*     // do funny stuff with it, like blitting/drawing
*     ...
*
*     // discard glyph image (bitmap or not)
*     FT_Done_Glyph( glyph );
*   ```
*
*   Here is another example, again without error handling.
*
*   ```
*     FT_Glyph  glyphs[MAX_GLYPHS]
*
*
*     ...
*
*     for ( idx = 0; i < MAX_GLYPHS; i++ )
*       error = FT_Load_Glyph( face, idx, FT_LOAD_DEFAULT ) ||
*               FT_Get_Glyph ( face->glyph, &glyphs[idx] );
*
*     ...
*
*     for ( idx = 0; i < MAX_GLYPHS; i++ )
*     {
*       FT_Glyph  bitmap = glyphs[idx];
*
*
*       ...
*
*       // after this call, `bitmap' no longer points into
*       // the `glyphs' array (and the old value isn't destroyed)
*       FT_Glyph_To_Bitmap( &bitmap, FT_RENDER_MODE_MONO, 0, 0 );
*
*       ...
*
*       FT_Done_Glyph( bitmap );
*     }
*
*     ...
*
*     for ( idx = 0; i < MAX_GLYPHS; i++ )
*       FT_Done_Glyph( glyphs[idx] );
*   ```
*/
FT_Glyph_To_Bitmap :: (the_glyph: *FT_Glyph, render_mode: FT_Render_Mode, origin: *FT_Vector, destroy: FT_Bool) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Done_Glyph
*
* @description:
*   Destroy a given glyph.
*
* @input:
*   glyph ::
*     A handle to the target glyph object.  Can be `NULL`.
*/
FT_Done_Glyph :: (glyph: FT_Glyph) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Matrix_Multiply
*
* @description:
*   Perform the matrix operation `b = a*b`.
*
* @input:
*   a ::
*     A pointer to matrix `a`.
*
* @inout:
*   b ::
*     A pointer to matrix `b`.
*
* @note:
*   The result is undefined if either `a` or `b` is zero.
*
*   Since the function uses wrap-around arithmetic, results become
*   meaningless if the arguments are very large.
*/
FT_Matrix_Multiply :: (a: *FT_Matrix, b: *FT_Matrix) #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Matrix_Invert
*
* @description:
*   Invert a 2x2 matrix.  Return an error if it can't be inverted.
*
* @inout:
*   matrix ::
*     A pointer to the target matrix.  Remains untouched in case of error.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Matrix_Invert :: (matrix: *FT_Matrix) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @struct:
*   FT_MM_Axis
*
* @description:
*   A structure to model a given axis in design space for Adobe MM fonts.
*
*   This structure can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @fields:
*   name ::
*     The axis's name.
*
*   minimum ::
*     The axis's minimum design coordinate.
*
*   maximum ::
*     The axis's maximum design coordinate.
*/
FT_MM_Axis_ :: struct {
    name:    *FT_String;
    minimum: FT_Long;
    maximum: FT_Long;
}

FT_MM_Axis :: FT_MM_Axis_;

/**************************************************************************
*
* @struct:
*   FT_Multi_Master
*
* @description:
*   A structure to model the axes and space of an Adobe MM font.
*
*   This structure can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @fields:
*   num_axis ::
*     Number of axes.  Cannot exceed~4.
*
*   num_designs ::
*     Number of designs; should be normally `2^num_axis` even though the
*     Type~1 specification strangely allows for intermediate designs to be
*     present.  This number cannot exceed~16.
*
*   axis ::
*     A table of axis descriptors.
*/
FT_Multi_Master_ :: struct {
    num_axis:    FT_UInt;
    num_designs: FT_UInt;
    axis:        [4] FT_MM_Axis;
}

FT_Multi_Master :: FT_Multi_Master_;

/**************************************************************************
*
* @struct:
*   FT_Var_Axis
*
* @description:
*   A structure to model a given axis in design space for Adobe MM fonts,
*   TrueType GX, and OpenType Font Variations.
*
* @fields:
*   name ::
*     The axis's name.  Not always meaningful for TrueType GX or OpenType
*     Font Variations.
*
*   minimum ::
*     The axis's minimum design coordinate.
*
*   def ::
*     The axis's default design coordinate.  FreeType computes meaningful
*     default values for Adobe MM fonts.
*
*   maximum ::
*     The axis's maximum design coordinate.
*
*   tag ::
*     The axis's tag (the equivalent to 'name' for TrueType GX and
*     OpenType Font Variations).  FreeType provides default values for
*     Adobe MM fonts if possible.
*
*   strid ::
*     The axis name entry in the font's 'name' table.  This is another
*     (and often better) version of the 'name' field for TrueType GX or
*     OpenType Font Variations.  Not meaningful for Adobe MM fonts.
*
* @note:
*   The fields `minimum`, `def`, and `maximum` are 16.16 fractional values
*   for TrueType GX and OpenType Font Variations.  For Adobe MM fonts, the
*   values are whole numbers (i.e., the fractional part is zero).
*/
FT_Var_Axis_ :: struct {
    name:    *FT_String;

    minimum: FT_Fixed;
    def:     FT_Fixed;
    maximum: FT_Fixed;

    tag:     FT_ULong;
    strid:   FT_UInt;

    #scope_module
    _:       [0] u8 #align 8; // Force FT_Var_Axis_ alignment to match the C/C++ equivalent
    #scope_export
}

FT_Var_Axis :: FT_Var_Axis_;

/**************************************************************************
*
* @struct:
*   FT_Var_Named_Style
*
* @description:
*   A structure to model a named instance in a TrueType GX or OpenType
*   Font Variations.
*
*   This structure can't be used for Adobe MM fonts.
*
* @fields:
*   coords ::
*     The design coordinates for this instance.  This is an array with one
*     entry for each axis.
*
*   strid ::
*     An index into the 'name' table identifying this instance.
*
*   psid ::
*     An index into the 'name' table identifying a PostScript name for
*     this instance.  Value 0xFFFF indicates a missing entry.
*/
FT_Var_Named_Style_ :: struct {
    coords: *FT_Fixed;
    strid:  FT_UInt;
    psid:   FT_UInt; /* since 2.7.1 */
}

FT_Var_Named_Style :: FT_Var_Named_Style_;

/**************************************************************************
*
* @struct:
*   FT_MM_Var
*
* @description:
*   A structure to model the axes and space of Adobe MM fonts, TrueType
*   GX, or OpenType Font Variations.
*
*   Some fields are specific to one format and not to the others.
*
* @fields:
*   num_axis ::
*     The number of axes.  The maximum value is~4 for Adobe MM fonts; no
*     limit in TrueType GX or OpenType Font Variations.
*
*   num_designs ::
*     The number of designs; should be normally `2^num_axis` for Adobe MM
*     fonts.  Not meaningful for TrueType GX or OpenType Font Variations
*     (where every glyph could have a different number of designs).
*
*   num_namedstyles ::
*     The number of named instances.  For Adobe MM fonts, this value is
*     always zero.
*
*   axis ::
*     An axis descriptor table.  TrueType GX and OpenType Font Variations
*     contain slightly more data than Adobe MM fonts.  Memory management
*     of this pointer is done internally by FreeType.
*
*   namedstyle ::
*     An array of named instances.  Only meaningful for TrueType GX and
*     OpenType Font Variations.  Memory management of this pointer is done
*     internally by FreeType.
*/
FT_MM_Var_ :: struct {
    num_axis:        FT_UInt;
    num_designs:     FT_UInt;
    num_namedstyles: FT_UInt;
    axis:            *FT_Var_Axis;
    namedstyle:      *FT_Var_Named_Style;
}

FT_MM_Var :: FT_MM_Var_;

/**************************************************************************
*
* @function:
*   FT_Get_Multi_Master
*
* @description:
*   Retrieve a variation descriptor of a given Adobe MM font.
*
*   This function can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @input:
*   face ::
*     A handle to the source face.
*
* @output:
*   amaster ::
*     The Adobe MM font's variation descriptor.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Get_Multi_Master :: (face: FT_Face, amaster: *FT_Multi_Master) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_MM_Var
*
* @description:
*   Retrieve a variation descriptor for a given font.
*
*   This function works with all supported variation formats.
*
* @input:
*   face ::
*     A handle to the source face.
*
* @output:
*   amaster ::
*     The variation descriptor.  Allocates a data structure, which the
*     user must deallocate with a call to @FT_Done_MM_Var after use.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Get_MM_Var :: (face: FT_Face, amaster: **FT_MM_Var) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Done_MM_Var
*
* @description:
*   Free the memory allocated by @FT_Get_MM_Var.
*
* @input:
*   library ::
*     A handle of the face's parent library object that was used in the
*     call to @FT_Get_MM_Var to create `amaster`.
*
* @return:
*   FreeType error code.  0~means success.
*/
FT_Done_MM_Var :: (library: FT_Library, amaster: *FT_MM_Var) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_MM_Design_Coordinates
*
* @description:
*   For Adobe MM fonts, choose an interpolated font design through design
*   coordinates.
*
*   This function can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @inout:
*   face ::
*     A handle to the source face.
*
* @input:
*   num_coords ::
*     The number of available design coordinates.  If it is larger than
*     the number of axes, ignore the excess values.  If it is smaller than
*     the number of axes, use default values for the remaining axes.
*
*   coords ::
*     An array of design coordinates.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   [Since 2.8.1] To reset all axes to the default values, call the
*   function with `num_coords` set to zero and `coords` set to `NULL`.
*
*   [Since 2.9] If `num_coords` is larger than zero, this function sets
*   the @FT_FACE_FLAG_VARIATION bit in @FT_Face's `face_flags` field
*   (i.e., @FT_IS_VARIATION returns true).  If `num_coords` is zero, this
*   bit flag gets unset.
*/
FT_Set_MM_Design_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Long) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Var_Design_Coordinates
*
* @description:
*   Choose an interpolated font design through design coordinates.
*
*   This function works with all supported variation formats.
*
* @inout:
*   face ::
*     A handle to the source face.
*
* @input:
*   num_coords ::
*     The number of available design coordinates.  If it is larger than
*     the number of axes, ignore the excess values.  If it is smaller than
*     the number of axes, use default values for the remaining axes.
*
*   coords ::
*     An array of design coordinates.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The design coordinates are 16.16 fractional values for TrueType GX and
*   OpenType Font Variations.  For Adobe MM fonts, the values are supposed
*   to be whole numbers (i.e., the fractional part is zero).
*
*   [Since 2.8.1] To reset all axes to the default values, call the
*   function with `num_coords` set to zero and `coords` set to `NULL`.
*   [Since 2.9] 'Default values' means the currently selected named
*   instance (or the base font if no named instance is selected).
*
*   [Since 2.9] If `num_coords` is larger than zero, this function sets
*   the @FT_FACE_FLAG_VARIATION bit in @FT_Face's `face_flags` field
*   (i.e., @FT_IS_VARIATION returns true).  If `num_coords` is zero, this
*   bit flag gets unset.
*
*   [Since 2.14] This function also sets the @FT_FACE_FLAG_VARIATION bit
*   in @FT_Face's `face_flags` field (i.e., @FT_IS_VARIATION returns
*   true) if any of the provided coordinates is different from the face's
*   default value for the corresponding axis, that is, the set up face is
*   not at its default position.
*/
FT_Set_Var_Design_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Var_Design_Coordinates
*
* @description:
*   Get the design coordinates of the currently selected interpolated
*   font.
*
*   This function works with all supported variation formats.
*
* @input:
*   face ::
*     A handle to the source face.
*
*   num_coords ::
*     The number of design coordinates to retrieve.  If it is larger than
*     the number of axes, set the excess values to~0.
*
* @output:
*   coords ::
*     The design coordinates array, which must be allocated by the user.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The design coordinates are 16.16 fractional values for TrueType GX and
*   OpenType Font Variations.  For Adobe MM fonts, the values are whole
*   numbers (i.e., the fractional part is zero).
*
* @since:
*   2.7.1
*/
FT_Get_Var_Design_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_MM_Blend_Coordinates
*
* @description:
*   Choose an interpolated font design through normalized coordinates.
*
*   This function works with all supported variation formats.
*
* @inout:
*   face ::
*     A handle to the source face.
*
* @input:
*   num_coords ::
*     The number of available design coordinates.  If it is larger than
*     the number of axes, ignore the excess values.  If it is smaller than
*     the number of axes, use default values for the remaining axes.
*
*   coords ::
*     The normalized coordinates array.  Each element is a 16.16
*     fractional value and must be between 0 and 1.0 for Adobe MM fonts,
*     and between -1.0 and 1.0 for TrueType GX and OpenType Font
*     Variations.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   [Since 2.8.1] To reset all axes to the default values, call the
*   function with `num_coords` set to zero and `coords` set to `NULL`.
*   [Since 2.9] 'Default values' means the currently selected named
*   instance (or the base font if no named instance is selected).
*
*   [Since 2.9] If `num_coords` is larger than zero, this function sets
*   the @FT_FACE_FLAG_VARIATION bit in @FT_Face's `face_flags` field
*   (i.e., @FT_IS_VARIATION returns true).  If `num_coords` is zero, this
*   bit flag gets unset.
*
*   [Since 2.14] This function also sets the @FT_FACE_FLAG_VARIATION bit
*   in @FT_Face's `face_flags` field (i.e., @FT_IS_VARIATION returns
*   true) if any of the provided coordinates is different from the face's
*   default value for the corresponding axis, that is, the set up face is
*   not at its default position.
*/
FT_Set_MM_Blend_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_MM_Blend_Coordinates
*
* @description:
*   Get the normalized coordinates of the currently selected interpolated
*   font.
*
*   This function works with all supported variation formats.
*
* @input:
*   face ::
*     A handle to the source face.
*
*   num_coords ::
*     The number of normalized coordinates to retrieve.  If it is larger
*     than the number of axes, set the excess values to~0.5 for Adobe MM
*     fonts, and to~0 for TrueType GX and OpenType Font Variations.
*
* @output:
*   coords ::
*     The normalized coordinates array (as 16.16 fractional values), which
*     must be allocated by the user.
*
* @return:
*   FreeType error code.  0~means success.
*
* @since:
*   2.7.1
*/
FT_Get_MM_Blend_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Var_Blend_Coordinates
*
* @description:
*   This is another name of @FT_Set_MM_Blend_Coordinates.
*/
FT_Set_Var_Blend_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Var_Blend_Coordinates
*
* @description:
*   This is another name of @FT_Get_MM_Blend_Coordinates.
*
* @since:
*   2.7.1
*/
FT_Get_Var_Blend_Coordinates :: (face: FT_Face, num_coords: FT_UInt, coords: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_MM_WeightVector
*
* @description:
*   For Adobe MM fonts, choose an interpolated font design by directly
*   setting the weight vector.
*
*   This function can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @inout:
*   face ::
*     A handle to the source face.
*
* @input:
*   len ::
*     The length of the weight vector array.  If it is larger than the
*     number of designs, the extra values are ignored.  If it is less than
*     the number of designs, the remaining values are set to zero.
*
*   weightvector ::
*     An array representing the weight vector.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Adobe MM fonts limit the number of designs, and thus the length of the
*   weight vector, to 16~elements.
*
*   If `len` is larger than zero, this function sets the
*   @FT_FACE_FLAG_VARIATION bit in @FT_Face's `face_flags` field (i.e.,
*   @FT_IS_VARIATION returns true).  If `len` is zero, this bit flag is
*   unset and the weight vector array is reset to the default values.
*
*   The Adobe documentation also states that the values in the
*   `WeightVector` array must total 1.0 +/-~0.001.  In practice this does
*   not seem to be enforced, so is not enforced here, either.
*
* @since:
*   2.10
*/
FT_Set_MM_WeightVector :: (face: FT_Face, len: FT_UInt, weightvector: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_MM_WeightVector
*
* @description:
*   For Adobe MM fonts, retrieve the current weight vector of the font.
*
*   This function can't be used with TrueType GX or OpenType Font
*   Variations.
*
* @inout:
*   face ::
*     A handle to the source face.
*
*   len ::
*     A pointer to the size of the array to be filled.  If the size of the
*     array is less than the number of designs, `FT_Err_Invalid_Argument`
*     is returned, and `len` is set to the required size (the number of
*     designs).  If the size of the array is greater than the number of
*     designs, the remaining entries are set to~0.  On successful
*     completion, `len` is set to the number of designs (i.e., the number
*     of values written to the array).
*
* @output:
*   weightvector ::
*     An array to be filled; it must be allocated by the user.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   Adobe MM fonts limit the number of designs, and thus the length of the
*   weight vector, to~16 elements.
*
* @since:
*   2.10
*/
FT_Get_MM_WeightVector :: (face: FT_Face, len: *FT_UInt, weightvector: *FT_Fixed) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Var_Axis_Flags
*
* @description:
*   Get the 'flags' field of an OpenType Variation Axis Record.
*
*   Not meaningful for Adobe MM fonts (`*flags` is always zero).
*
* @input:
*   master ::
*     The variation descriptor.
*
*   axis_index ::
*     The index of the requested variation axis.
*
* @output:
*   flags ::
*     The 'flags' field.  See @FT_VAR_AXIS_FLAG_XXX for possible values.
*
* @return:
*   FreeType error code.  0~means success.
*
* @since:
*   2.8.1
*/
FT_Get_Var_Axis_Flags :: (master: *FT_MM_Var, axis_index: FT_UInt, flags: *FT_UInt) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Set_Named_Instance
*
* @description:
*   Set or change the current named instance.
*
* @input:
*   face ::
*     A handle to the source face.
*
*   instance_index ::
*     The index of the requested instance, starting with value~1.  If set
*     to value~0, FreeType switches to font access without a named
*     instance.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   The function uses the value of `instance_index` to set bits 16-30 of
*   the face's `face_index` field.  It also resets any variation applied
*   to the font, and the @FT_FACE_FLAG_VARIATION bit of the face's
*   `face_flags` field gets reset to zero (i.e., @FT_IS_VARIATION returns
*   false).
*
*   For Adobe MM fonts, this function resets the current face to the
*   default instance.
*
* @since:
*   2.9
*/
FT_Set_Named_Instance :: (face: FT_Face, instance_index: FT_UInt) -> FT_Error #foreign freetype;

/**************************************************************************
*
* @function:
*   FT_Get_Default_Named_Instance
*
* @description:
*   Retrieve the index of the default named instance, to be used with
*   @FT_Set_Named_Instance.
*
*   FreeType synthesizes a named instance for the default instance if the
*   font does not contain such an entry.
*
* @input:
*   face ::
*     A handle to the source face.
*
* @output:
*   instance_index ::
*     The index of the default named instance.
*
* @return:
*   FreeType error code.  0~means success.
*
* @note:
*   For Adobe MM fonts, this function always returns zero for
*   `instance_index`.
*
* @since:
*   2.13.1
*/
FT_Get_Default_Named_Instance :: (face: FT_Face, instance_index: *FT_UInt) -> FT_Error #foreign freetype;

FT_COLR_Paint__Enum :: union {
    colr_layers:     FT_PaintColrLayers;
    glyph:           FT_PaintGlyph;
    solid:           FT_PaintSolid;
    linear_gradient: FT_PaintLinearGradient;
    radial_gradient: FT_PaintRadialGradient;
    sweep_gradient:  FT_PaintSweepGradient;
    transform:       FT_PaintTransform;
    translate:       FT_PaintTranslate;
    scale:           FT_PaintScale;
    rotate:          FT_PaintRotate;
    skew:            FT_PaintSkew;
    composite:       FT_PaintComposite;
    colr_glyph:      FT_PaintColrGlyph;
}

#scope_file

#import "Basic"; // For assert

__bindings_generator_HT :: #import "Hash_Table";
#run {
    // Expand Basic.assert once per diagnostic shape, not once per record.
    __bindings_generator_check_layout :: (valid: bool, failure: string, loc := #caller_location) {
        assert(valid, failure, loc = loc);
    }
    __bindings_generator_check_dimension :: (actual: s64, expected: s64, message: string, loc := #caller_location) {
        assert(actual == expected, message, actual, loc = loc);
    }
    __bindings_generator_row :: struct { name: string; offset, size: s64; }
    __bindings_generator_check_rows :: (info: *Type_Info_Struct, expected: []__bindings_generator_row, slots: []s64) -> string {
        // Ordinary records reflect exactly the emitted rows, in source order.
        // An alignment-only tail is not a required ABI member. It may
        // only be ignored if its name does not duplicate any expected row.
        trailing := info.members.count == expected.count + 1;
        ordered := trailing || info.members.count == expected.count;
        if ordered {
            for row, i: expected {
                member := *info.members[i];
                if member.name != row.name || (trailing && info.members[expected.count].name == row.name) {
                    ordered = false; break;
                }
                if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                    return tprint("% has an unexpected reflected offset or size.", row.name);
                slots[i] = i;
            }
        }
        if ordered return "";
        // Anonymous promotions and synthetic fields need a lookup by name.
        // Index only the expected names, counting duplicate matches as errors.
        by_name: __bindings_generator_HT.Table(string, s64);
        defer __bindings_generator_HT.deinit(*by_name);
        for row, i: expected { __bindings_generator_HT.table_add(*by_name, row.name, i); slots[i] = -1; }
        for * member, j: info.members {
            found, i := __bindings_generator_HT.table_find(*by_name, member.name);
            if !found continue;
            row := expected[i];
            if slots[i] >= 0 return tprint("% is duplicated in Type_Info.", row.name);
            if member.offset_in_bytes != row.offset || member.type.runtime_size != row.size
                return tprint("% has an unexpected reflected offset or size.", row.name);
            slots[i] = j;
        }
        for slots if it < 0 return tprint("% is missing in Type_Info.", expected[it_index].name);
        return "";
    }
    {
        __bindings_generator_check_dimension(size_of(FT_MemoryRec_), 32, "FT_MemoryRec_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_MemoryRec_), 8, "FT_MemoryRec_ has alignment % instead of 8");
        __bindings_generator_record_info_0 := cast(*Type_Info_Struct) type_info(FT_MemoryRec_);
        __bindings_generator_record_layout_valid_1 := true;
        __bindings_generator_record_layout_failure_2: string = "";
        __bindings_generator_member_slots_3: [4]s64;
        __bindings_generator_record_layout_failure_2 = __bindings_generator_check_rows(__bindings_generator_record_info_0, .[
            .{"user", 0, 8},
            .{"alloc", 8, 8},
            .{"free", 16, 8},
            .{"realloc", 24, 8},
        ], __bindings_generator_member_slots_3);
        if __bindings_generator_record_layout_failure_2 __bindings_generator_record_layout_valid_1 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_1, __bindings_generator_record_layout_failure_2);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_StreamDesc_), 8, "FT_StreamDesc_ has size % instead of 8");
        __bindings_generator_check_dimension(align_of(FT_StreamDesc_), 8, "FT_StreamDesc_ has alignment % instead of 8");
        __bindings_generator_record_info_4 := cast(*Type_Info_Struct) type_info(FT_StreamDesc_);
        __bindings_generator_record_layout_valid_5 := true;
        __bindings_generator_record_layout_failure_6: string = "";
        __bindings_generator_member_slots_7: [2]s64;
        __bindings_generator_record_layout_failure_6 = __bindings_generator_check_rows(__bindings_generator_record_info_4, .[
            .{"value", 0, 8},
            .{"pointer", 0, 8},
        ], __bindings_generator_member_slots_7);
        if __bindings_generator_record_layout_failure_6 __bindings_generator_record_layout_valid_5 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_5, __bindings_generator_record_layout_failure_6);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_StreamRec_), 80, "FT_StreamRec_ has size % instead of 80");
        __bindings_generator_check_dimension(align_of(FT_StreamRec_), 8, "FT_StreamRec_ has alignment % instead of 8");
        __bindings_generator_record_info_8 := cast(*Type_Info_Struct) type_info(FT_StreamRec_);
        __bindings_generator_record_layout_valid_9 := true;
        __bindings_generator_record_layout_failure_10: string = "";
        __bindings_generator_member_slots_11: [10]s64;
        __bindings_generator_record_layout_failure_10 = __bindings_generator_check_rows(__bindings_generator_record_info_8, .[
            .{"base", 0, 8},
            .{"size", 8, 8},
            .{"pos", 16, 8},
            .{"descriptor", 24, 8},
            .{"pathname", 32, 8},
            .{"read", 40, 8},
            .{"close", 48, 8},
            .{"memory", 56, 8},
            .{"cursor", 64, 8},
            .{"limit", 72, 8},
        ], __bindings_generator_member_slots_11);
        if __bindings_generator_record_layout_failure_10 __bindings_generator_record_layout_valid_9 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_9, __bindings_generator_record_layout_failure_10);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Vector_), 16, "FT_Vector_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Vector_), 8, "FT_Vector_ has alignment % instead of 8");
        __bindings_generator_record_info_12 := cast(*Type_Info_Struct) type_info(FT_Vector_);
        __bindings_generator_record_layout_valid_13 := true;
        __bindings_generator_record_layout_failure_14: string = "";
        __bindings_generator_member_slots_15: [2]s64;
        __bindings_generator_record_layout_failure_14 = __bindings_generator_check_rows(__bindings_generator_record_info_12, .[
            .{"x", 0, 8},
            .{"y", 8, 8},
        ], __bindings_generator_member_slots_15);
        if __bindings_generator_record_layout_failure_14 __bindings_generator_record_layout_valid_13 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_13, __bindings_generator_record_layout_failure_14);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_BBox_), 32, "FT_BBox_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_BBox_), 8, "FT_BBox_ has alignment % instead of 8");
        __bindings_generator_record_info_16 := cast(*Type_Info_Struct) type_info(FT_BBox_);
        __bindings_generator_record_layout_valid_17 := true;
        __bindings_generator_record_layout_failure_18: string = "";
        __bindings_generator_member_slots_19: [4]s64;
        __bindings_generator_record_layout_failure_18 = __bindings_generator_check_rows(__bindings_generator_record_info_16, .[
            .{"xMin", 0, 8},
            .{"yMin", 8, 8},
            .{"xMax", 16, 8},
            .{"yMax", 24, 8},
        ], __bindings_generator_member_slots_19);
        if __bindings_generator_record_layout_failure_18 __bindings_generator_record_layout_valid_17 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_17, __bindings_generator_record_layout_failure_18);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Bitmap_), 40, "FT_Bitmap_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_Bitmap_), 8, "FT_Bitmap_ has alignment % instead of 8");
        __bindings_generator_record_info_20 := cast(*Type_Info_Struct) type_info(FT_Bitmap_);
        __bindings_generator_record_layout_valid_21 := true;
        __bindings_generator_record_layout_failure_22: string = "";
        __bindings_generator_member_slots_23: [8]s64;
        __bindings_generator_record_layout_failure_22 = __bindings_generator_check_rows(__bindings_generator_record_info_20, .[
            .{"rows", 0, 4},
            .{"width", 4, 4},
            .{"pitch", 8, 4},
            .{"buffer", 16, 8},
            .{"num_grays", 24, 2},
            .{"pixel_mode", 26, 1},
            .{"palette_mode", 27, 1},
            .{"palette", 32, 8},
        ], __bindings_generator_member_slots_23);
        if __bindings_generator_record_layout_failure_22 __bindings_generator_record_layout_valid_21 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_21, __bindings_generator_record_layout_failure_22);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Outline_), 40, "FT_Outline_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_Outline_), 8, "FT_Outline_ has alignment % instead of 8");
        __bindings_generator_record_info_24 := cast(*Type_Info_Struct) type_info(FT_Outline_);
        __bindings_generator_record_layout_valid_25 := true;
        __bindings_generator_record_layout_failure_26: string = "";
        __bindings_generator_member_slots_27: [6]s64;
        __bindings_generator_record_layout_failure_26 = __bindings_generator_check_rows(__bindings_generator_record_info_24, .[
            .{"n_contours", 0, 2},
            .{"n_points", 2, 2},
            .{"points", 8, 8},
            .{"tags", 16, 8},
            .{"contours", 24, 8},
            .{"flags", 32, 4},
        ], __bindings_generator_member_slots_27);
        if __bindings_generator_record_layout_failure_26 __bindings_generator_record_layout_valid_25 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_25, __bindings_generator_record_layout_failure_26);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Outline_Funcs_), 48, "FT_Outline_Funcs_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_Outline_Funcs_), 8, "FT_Outline_Funcs_ has alignment % instead of 8");
        __bindings_generator_record_info_28 := cast(*Type_Info_Struct) type_info(FT_Outline_Funcs_);
        __bindings_generator_record_layout_valid_29 := true;
        __bindings_generator_record_layout_failure_30: string = "";
        __bindings_generator_member_slots_31: [6]s64;
        __bindings_generator_record_layout_failure_30 = __bindings_generator_check_rows(__bindings_generator_record_info_28, .[
            .{"move_to", 0, 8},
            .{"line_to", 8, 8},
            .{"conic_to", 16, 8},
            .{"cubic_to", 24, 8},
            .{"shift", 32, 4},
            .{"delta", 40, 8},
        ], __bindings_generator_member_slots_31);
        if __bindings_generator_record_layout_failure_30 __bindings_generator_record_layout_valid_29 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_29, __bindings_generator_record_layout_failure_30);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Span_), 6, "FT_Span_ has size % instead of 6");
        __bindings_generator_check_dimension(align_of(FT_Span_), 2, "FT_Span_ has alignment % instead of 2");
        __bindings_generator_record_info_32 := cast(*Type_Info_Struct) type_info(FT_Span_);
        __bindings_generator_record_layout_valid_33 := true;
        __bindings_generator_record_layout_failure_34: string = "";
        __bindings_generator_member_slots_35: [3]s64;
        __bindings_generator_record_layout_failure_34 = __bindings_generator_check_rows(__bindings_generator_record_info_32, .[
            .{"x", 0, 2},
            .{"len", 2, 2},
            .{"coverage", 4, 1},
        ], __bindings_generator_member_slots_35);
        if __bindings_generator_record_layout_failure_34 __bindings_generator_record_layout_valid_33 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_33, __bindings_generator_record_layout_failure_34);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Raster_Params_), 96, "FT_Raster_Params_ has size % instead of 96");
        __bindings_generator_check_dimension(align_of(FT_Raster_Params_), 8, "FT_Raster_Params_ has alignment % instead of 8");
        __bindings_generator_record_info_36 := cast(*Type_Info_Struct) type_info(FT_Raster_Params_);
        __bindings_generator_record_layout_valid_37 := true;
        __bindings_generator_record_layout_failure_38: string = "";
        __bindings_generator_member_slots_39: [9]s64;
        __bindings_generator_record_layout_failure_38 = __bindings_generator_check_rows(__bindings_generator_record_info_36, .[
            .{"target", 0, 8},
            .{"source", 8, 8},
            .{"flags", 16, 4},
            .{"gray_spans", 24, 8},
            .{"black_spans", 32, 8},
            .{"bit_test", 40, 8},
            .{"bit_set", 48, 8},
            .{"user", 56, 8},
            .{"clip_box", 64, 32},
        ], __bindings_generator_member_slots_39);
        if __bindings_generator_record_layout_failure_38 __bindings_generator_record_layout_valid_37 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_37, __bindings_generator_record_layout_failure_38);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Raster_Funcs_), 48, "FT_Raster_Funcs_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_Raster_Funcs_), 8, "FT_Raster_Funcs_ has alignment % instead of 8");
        __bindings_generator_record_info_40 := cast(*Type_Info_Struct) type_info(FT_Raster_Funcs_);
        __bindings_generator_record_layout_valid_41 := true;
        __bindings_generator_record_layout_failure_42: string = "";
        __bindings_generator_member_slots_43: [6]s64;
        __bindings_generator_record_layout_failure_42 = __bindings_generator_check_rows(__bindings_generator_record_info_40, .[
            .{"glyph_format", 0, 4},
            .{"raster_new", 8, 8},
            .{"raster_reset", 16, 8},
            .{"raster_set_mode", 24, 8},
            .{"raster_render", 32, 8},
            .{"raster_done", 40, 8},
        ], __bindings_generator_member_slots_43);
        if __bindings_generator_record_layout_failure_42 __bindings_generator_record_layout_valid_41 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_41, __bindings_generator_record_layout_failure_42);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_UnitVector_), 4, "FT_UnitVector_ has size % instead of 4");
        __bindings_generator_check_dimension(align_of(FT_UnitVector_), 2, "FT_UnitVector_ has alignment % instead of 2");
        __bindings_generator_record_info_44 := cast(*Type_Info_Struct) type_info(FT_UnitVector_);
        __bindings_generator_record_layout_valid_45 := true;
        __bindings_generator_record_layout_failure_46: string = "";
        __bindings_generator_member_slots_47: [2]s64;
        __bindings_generator_record_layout_failure_46 = __bindings_generator_check_rows(__bindings_generator_record_info_44, .[
            .{"x", 0, 2},
            .{"y", 2, 2},
        ], __bindings_generator_member_slots_47);
        if __bindings_generator_record_layout_failure_46 __bindings_generator_record_layout_valid_45 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_45, __bindings_generator_record_layout_failure_46);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Matrix_), 32, "FT_Matrix_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_Matrix_), 8, "FT_Matrix_ has alignment % instead of 8");
        __bindings_generator_record_info_48 := cast(*Type_Info_Struct) type_info(FT_Matrix_);
        __bindings_generator_record_layout_valid_49 := true;
        __bindings_generator_record_layout_failure_50: string = "";
        __bindings_generator_member_slots_51: [4]s64;
        __bindings_generator_record_layout_failure_50 = __bindings_generator_check_rows(__bindings_generator_record_info_48, .[
            .{"_xx", 0, 8},
            .{"xy", 8, 8},
            .{"yx", 16, 8},
            .{"yy", 24, 8},
        ], __bindings_generator_member_slots_51);
        if __bindings_generator_record_layout_failure_50 __bindings_generator_record_layout_valid_49 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_49, __bindings_generator_record_layout_failure_50);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Data_), 16, "FT_Data_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Data_), 8, "FT_Data_ has alignment % instead of 8");
        __bindings_generator_record_info_52 := cast(*Type_Info_Struct) type_info(FT_Data_);
        __bindings_generator_record_layout_valid_53 := true;
        __bindings_generator_record_layout_failure_54: string = "";
        __bindings_generator_member_slots_55: [2]s64;
        __bindings_generator_record_layout_failure_54 = __bindings_generator_check_rows(__bindings_generator_record_info_52, .[
            .{"pointer", 0, 8},
            .{"length", 8, 4},
        ], __bindings_generator_member_slots_55);
        if __bindings_generator_record_layout_failure_54 __bindings_generator_record_layout_valid_53 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_53, __bindings_generator_record_layout_failure_54);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Generic_), 16, "FT_Generic_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Generic_), 8, "FT_Generic_ has alignment % instead of 8");
        __bindings_generator_record_info_56 := cast(*Type_Info_Struct) type_info(FT_Generic_);
        __bindings_generator_record_layout_valid_57 := true;
        __bindings_generator_record_layout_failure_58: string = "";
        __bindings_generator_member_slots_59: [2]s64;
        __bindings_generator_record_layout_failure_58 = __bindings_generator_check_rows(__bindings_generator_record_info_56, .[
            .{"data", 0, 8},
            .{"finalizer", 8, 8},
        ], __bindings_generator_member_slots_59);
        if __bindings_generator_record_layout_failure_58 __bindings_generator_record_layout_valid_57 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_57, __bindings_generator_record_layout_failure_58);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ListNodeRec_), 24, "FT_ListNodeRec_ has size % instead of 24");
        __bindings_generator_check_dimension(align_of(FT_ListNodeRec_), 8, "FT_ListNodeRec_ has alignment % instead of 8");
        __bindings_generator_record_info_60 := cast(*Type_Info_Struct) type_info(FT_ListNodeRec_);
        __bindings_generator_record_layout_valid_61 := true;
        __bindings_generator_record_layout_failure_62: string = "";
        __bindings_generator_member_slots_63: [3]s64;
        __bindings_generator_record_layout_failure_62 = __bindings_generator_check_rows(__bindings_generator_record_info_60, .[
            .{"prev", 0, 8},
            .{"next", 8, 8},
            .{"data", 16, 8},
        ], __bindings_generator_member_slots_63);
        if __bindings_generator_record_layout_failure_62 __bindings_generator_record_layout_valid_61 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_61, __bindings_generator_record_layout_failure_62);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ListRec_), 16, "FT_ListRec_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_ListRec_), 8, "FT_ListRec_ has alignment % instead of 8");
        __bindings_generator_record_info_64 := cast(*Type_Info_Struct) type_info(FT_ListRec_);
        __bindings_generator_record_layout_valid_65 := true;
        __bindings_generator_record_layout_failure_66: string = "";
        __bindings_generator_member_slots_67: [2]s64;
        __bindings_generator_record_layout_failure_66 = __bindings_generator_check_rows(__bindings_generator_record_info_64, .[
            .{"head", 0, 8},
            .{"tail", 8, 8},
        ], __bindings_generator_member_slots_67);
        if __bindings_generator_record_layout_failure_66 __bindings_generator_record_layout_valid_65 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_65, __bindings_generator_record_layout_failure_66);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Glyph_Metrics_), 64, "FT_Glyph_Metrics_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(FT_Glyph_Metrics_), 8, "FT_Glyph_Metrics_ has alignment % instead of 8");
        __bindings_generator_record_info_68 := cast(*Type_Info_Struct) type_info(FT_Glyph_Metrics_);
        __bindings_generator_record_layout_valid_69 := true;
        __bindings_generator_record_layout_failure_70: string = "";
        __bindings_generator_member_slots_71: [8]s64;
        __bindings_generator_record_layout_failure_70 = __bindings_generator_check_rows(__bindings_generator_record_info_68, .[
            .{"width", 0, 8},
            .{"height", 8, 8},
            .{"horiBearingX", 16, 8},
            .{"horiBearingY", 24, 8},
            .{"horiAdvance", 32, 8},
            .{"vertBearingX", 40, 8},
            .{"vertBearingY", 48, 8},
            .{"vertAdvance", 56, 8},
        ], __bindings_generator_member_slots_71);
        if __bindings_generator_record_layout_failure_70 __bindings_generator_record_layout_valid_69 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_69, __bindings_generator_record_layout_failure_70);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Bitmap_Size_), 32, "FT_Bitmap_Size_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_Bitmap_Size_), 8, "FT_Bitmap_Size_ has alignment % instead of 8");
        __bindings_generator_record_info_72 := cast(*Type_Info_Struct) type_info(FT_Bitmap_Size_);
        __bindings_generator_record_layout_valid_73 := true;
        __bindings_generator_record_layout_failure_74: string = "";
        __bindings_generator_member_slots_75: [5]s64;
        __bindings_generator_record_layout_failure_74 = __bindings_generator_check_rows(__bindings_generator_record_info_72, .[
            .{"height", 0, 2},
            .{"width", 2, 2},
            .{"size", 8, 8},
            .{"x_ppem", 16, 8},
            .{"y_ppem", 24, 8},
        ], __bindings_generator_member_slots_75);
        if __bindings_generator_record_layout_failure_74 __bindings_generator_record_layout_valid_73 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_73, __bindings_generator_record_layout_failure_74);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_CharMapRec_), 16, "FT_CharMapRec_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_CharMapRec_), 8, "FT_CharMapRec_ has alignment % instead of 8");
        __bindings_generator_record_info_76 := cast(*Type_Info_Struct) type_info(FT_CharMapRec_);
        __bindings_generator_record_layout_valid_77 := true;
        __bindings_generator_record_layout_failure_78: string = "";
        __bindings_generator_member_slots_79: [4]s64;
        __bindings_generator_record_layout_failure_78 = __bindings_generator_check_rows(__bindings_generator_record_info_76, .[
            .{"face", 0, 8},
            .{"encoding", 8, 4},
            .{"platform_id", 12, 2},
            .{"encoding_id", 14, 2},
        ], __bindings_generator_member_slots_79);
        if __bindings_generator_record_layout_failure_78 __bindings_generator_record_layout_valid_77 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_77, __bindings_generator_record_layout_failure_78);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_FaceRec_), 248, "FT_FaceRec_ has size % instead of 248");
        __bindings_generator_check_dimension(align_of(FT_FaceRec_), 8, "FT_FaceRec_ has alignment % instead of 8");
        __bindings_generator_record_info_80 := cast(*Type_Info_Struct) type_info(FT_FaceRec_);
        __bindings_generator_record_layout_valid_81 := true;
        __bindings_generator_record_layout_failure_82: string = "";
        __bindings_generator_member_slots_83: [31]s64;
        __bindings_generator_record_layout_failure_82 = __bindings_generator_check_rows(__bindings_generator_record_info_80, .[
            .{"num_faces", 0, 8},
            .{"face_index", 8, 8},
            .{"face_flags", 16, 8},
            .{"style_flags", 24, 8},
            .{"num_glyphs", 32, 8},
            .{"family_name", 40, 8},
            .{"style_name", 48, 8},
            .{"num_fixed_sizes", 56, 4},
            .{"available_sizes", 64, 8},
            .{"num_charmaps", 72, 4},
            .{"charmaps", 80, 8},
            .{"generic", 88, 16},
            .{"bbox", 104, 32},
            .{"units_per_EM", 136, 2},
            .{"ascender", 138, 2},
            .{"descender", 140, 2},
            .{"height", 142, 2},
            .{"max_advance_width", 144, 2},
            .{"max_advance_height", 146, 2},
            .{"underline_position", 148, 2},
            .{"underline_thickness", 150, 2},
            .{"glyph", 152, 8},
            .{"size", 160, 8},
            .{"charmap", 168, 8},
            .{"driver", 176, 8},
            .{"memory", 184, 8},
            .{"stream", 192, 8},
            .{"sizes_list", 200, 16},
            .{"autohint", 216, 16},
            .{"extensions", 232, 8},
            .{"internal", 240, 8},
        ], __bindings_generator_member_slots_83);
        if __bindings_generator_record_layout_failure_82 __bindings_generator_record_layout_valid_81 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_81, __bindings_generator_record_layout_failure_82);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Size_Metrics_), 56, "FT_Size_Metrics_ has size % instead of 56");
        __bindings_generator_check_dimension(align_of(FT_Size_Metrics_), 8, "FT_Size_Metrics_ has alignment % instead of 8");
        __bindings_generator_record_info_84 := cast(*Type_Info_Struct) type_info(FT_Size_Metrics_);
        __bindings_generator_record_layout_valid_85 := true;
        __bindings_generator_record_layout_failure_86: string = "";
        __bindings_generator_member_slots_87: [8]s64;
        __bindings_generator_record_layout_failure_86 = __bindings_generator_check_rows(__bindings_generator_record_info_84, .[
            .{"x_ppem", 0, 2},
            .{"y_ppem", 2, 2},
            .{"x_scale", 8, 8},
            .{"y_scale", 16, 8},
            .{"ascender", 24, 8},
            .{"descender", 32, 8},
            .{"height", 40, 8},
            .{"max_advance", 48, 8},
        ], __bindings_generator_member_slots_87);
        if __bindings_generator_record_layout_failure_86 __bindings_generator_record_layout_valid_85 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_85, __bindings_generator_record_layout_failure_86);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_SizeRec_), 88, "FT_SizeRec_ has size % instead of 88");
        __bindings_generator_check_dimension(align_of(FT_SizeRec_), 8, "FT_SizeRec_ has alignment % instead of 8");
        __bindings_generator_record_info_88 := cast(*Type_Info_Struct) type_info(FT_SizeRec_);
        __bindings_generator_record_layout_valid_89 := true;
        __bindings_generator_record_layout_failure_90: string = "";
        __bindings_generator_member_slots_91: [4]s64;
        __bindings_generator_record_layout_failure_90 = __bindings_generator_check_rows(__bindings_generator_record_info_88, .[
            .{"face", 0, 8},
            .{"generic", 8, 16},
            .{"metrics", 24, 56},
            .{"internal", 80, 8},
        ], __bindings_generator_member_slots_91);
        if __bindings_generator_record_layout_failure_90 __bindings_generator_record_layout_valid_89 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_89, __bindings_generator_record_layout_failure_90);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_GlyphSlotRec_), 304, "FT_GlyphSlotRec_ has size % instead of 304");
        __bindings_generator_check_dimension(align_of(FT_GlyphSlotRec_), 8, "FT_GlyphSlotRec_ has alignment % instead of 8");
        __bindings_generator_record_info_92 := cast(*Type_Info_Struct) type_info(FT_GlyphSlotRec_);
        __bindings_generator_record_layout_valid_93 := true;
        __bindings_generator_record_layout_failure_94: string = "";
        __bindings_generator_member_slots_95: [22]s64;
        __bindings_generator_record_layout_failure_94 = __bindings_generator_check_rows(__bindings_generator_record_info_92, .[
            .{"library", 0, 8},
            .{"face", 8, 8},
            .{"next", 16, 8},
            .{"glyph_index", 24, 4},
            .{"generic", 32, 16},
            .{"metrics", 48, 64},
            .{"linearHoriAdvance", 112, 8},
            .{"linearVertAdvance", 120, 8},
            .{"advance", 128, 16},
            .{"format", 144, 4},
            .{"bitmap", 152, 40},
            .{"bitmap_left", 192, 4},
            .{"bitmap_top", 196, 4},
            .{"outline", 200, 40},
            .{"num_subglyphs", 240, 4},
            .{"subglyphs", 248, 8},
            .{"control_data", 256, 8},
            .{"control_len", 264, 8},
            .{"lsb_delta", 272, 8},
            .{"rsb_delta", 280, 8},
            .{"other", 288, 8},
            .{"internal", 296, 8},
        ], __bindings_generator_member_slots_95);
        if __bindings_generator_record_layout_failure_94 __bindings_generator_record_layout_valid_93 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_93, __bindings_generator_record_layout_failure_94);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Parameter_), 16, "FT_Parameter_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Parameter_), 8, "FT_Parameter_ has alignment % instead of 8");
        __bindings_generator_record_info_96 := cast(*Type_Info_Struct) type_info(FT_Parameter_);
        __bindings_generator_record_layout_valid_97 := true;
        __bindings_generator_record_layout_failure_98: string = "";
        __bindings_generator_member_slots_99: [2]s64;
        __bindings_generator_record_layout_failure_98 = __bindings_generator_check_rows(__bindings_generator_record_info_96, .[
            .{"tag", 0, 8},
            .{"data", 8, 8},
        ], __bindings_generator_member_slots_99);
        if __bindings_generator_record_layout_failure_98 __bindings_generator_record_layout_valid_97 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_97, __bindings_generator_record_layout_failure_98);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Open_Args_), 64, "FT_Open_Args_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(FT_Open_Args_), 8, "FT_Open_Args_ has alignment % instead of 8");
        __bindings_generator_record_info_100 := cast(*Type_Info_Struct) type_info(FT_Open_Args_);
        __bindings_generator_record_layout_valid_101 := true;
        __bindings_generator_record_layout_failure_102: string = "";
        __bindings_generator_member_slots_103: [8]s64;
        __bindings_generator_record_layout_failure_102 = __bindings_generator_check_rows(__bindings_generator_record_info_100, .[
            .{"flags", 0, 4},
            .{"memory_base", 8, 8},
            .{"memory_size", 16, 8},
            .{"pathname", 24, 8},
            .{"stream", 32, 8},
            .{"driver", 40, 8},
            .{"num_params", 48, 4},
            .{"params", 56, 8},
        ], __bindings_generator_member_slots_103);
        if __bindings_generator_record_layout_failure_102 __bindings_generator_record_layout_valid_101 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_101, __bindings_generator_record_layout_failure_102);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Size_RequestRec_), 32, "FT_Size_RequestRec_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_Size_RequestRec_), 8, "FT_Size_RequestRec_ has alignment % instead of 8");
        __bindings_generator_record_info_104 := cast(*Type_Info_Struct) type_info(FT_Size_RequestRec_);
        __bindings_generator_record_layout_valid_105 := true;
        __bindings_generator_record_layout_failure_106: string = "";
        __bindings_generator_member_slots_107: [5]s64;
        __bindings_generator_record_layout_failure_106 = __bindings_generator_check_rows(__bindings_generator_record_info_104, .[
            .{"type", 0, 4},
            .{"width", 8, 8},
            .{"height", 16, 8},
            .{"horiResolution", 24, 4},
            .{"vertResolution", 28, 4},
        ], __bindings_generator_member_slots_107);
        if __bindings_generator_record_layout_failure_106 __bindings_generator_record_layout_valid_105 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_105, __bindings_generator_record_layout_failure_106);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_Header_), 96, "TT_Header_ has size % instead of 96");
        __bindings_generator_check_dimension(align_of(TT_Header_), 8, "TT_Header_ has alignment % instead of 8");
        __bindings_generator_record_info_108 := cast(*Type_Info_Struct) type_info(TT_Header_);
        __bindings_generator_record_layout_valid_109 := true;
        __bindings_generator_record_layout_failure_110: string = "";
        __bindings_generator_member_slots_111: [17]s64;
        __bindings_generator_record_layout_failure_110 = __bindings_generator_check_rows(__bindings_generator_record_info_108, .[
            .{"Table_Version", 0, 8},
            .{"Font_Revision", 8, 8},
            .{"CheckSum_Adjust", 16, 8},
            .{"Magic_Number", 24, 8},
            .{"Flags", 32, 2},
            .{"Units_Per_EM", 34, 2},
            .{"Created", 40, 16},
            .{"Modified", 56, 16},
            .{"xMin", 72, 2},
            .{"yMin", 74, 2},
            .{"xMax", 76, 2},
            .{"yMax", 78, 2},
            .{"Mac_Style", 80, 2},
            .{"Lowest_Rec_PPEM", 82, 2},
            .{"Font_Direction", 84, 2},
            .{"Index_To_Loc_Format", 86, 2},
            .{"Glyph_Data_Format", 88, 2},
        ], __bindings_generator_member_slots_111);
        if __bindings_generator_record_layout_failure_110 __bindings_generator_record_layout_valid_109 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_109, __bindings_generator_record_layout_failure_110);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_HoriHeader_), 56, "TT_HoriHeader_ has size % instead of 56");
        __bindings_generator_check_dimension(align_of(TT_HoriHeader_), 8, "TT_HoriHeader_ has alignment % instead of 8");
        __bindings_generator_record_info_112 := cast(*Type_Info_Struct) type_info(TT_HoriHeader_);
        __bindings_generator_record_layout_valid_113 := true;
        __bindings_generator_record_layout_failure_114: string = "";
        __bindings_generator_member_slots_115: [16]s64;
        __bindings_generator_record_layout_failure_114 = __bindings_generator_check_rows(__bindings_generator_record_info_112, .[
            .{"Version", 0, 8},
            .{"Ascender", 8, 2},
            .{"Descender", 10, 2},
            .{"Line_Gap", 12, 2},
            .{"advance_Width_Max", 14, 2},
            .{"min_Left_Side_Bearing", 16, 2},
            .{"min_Right_Side_Bearing", 18, 2},
            .{"xMax_Extent", 20, 2},
            .{"caret_Slope_Rise", 22, 2},
            .{"caret_Slope_Run", 24, 2},
            .{"caret_Offset", 26, 2},
            .{"Reserved", 28, 8},
            .{"metric_Data_Format", 36, 2},
            .{"number_Of_HMetrics", 38, 2},
            .{"long_metrics", 40, 8},
            .{"short_metrics", 48, 8},
        ], __bindings_generator_member_slots_115);
        if __bindings_generator_record_layout_failure_114 __bindings_generator_record_layout_valid_113 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_113, __bindings_generator_record_layout_failure_114);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_VertHeader_), 56, "TT_VertHeader_ has size % instead of 56");
        __bindings_generator_check_dimension(align_of(TT_VertHeader_), 8, "TT_VertHeader_ has alignment % instead of 8");
        __bindings_generator_record_info_116 := cast(*Type_Info_Struct) type_info(TT_VertHeader_);
        __bindings_generator_record_layout_valid_117 := true;
        __bindings_generator_record_layout_failure_118: string = "";
        __bindings_generator_member_slots_119: [16]s64;
        __bindings_generator_record_layout_failure_118 = __bindings_generator_check_rows(__bindings_generator_record_info_116, .[
            .{"Version", 0, 8},
            .{"Ascender", 8, 2},
            .{"Descender", 10, 2},
            .{"Line_Gap", 12, 2},
            .{"advance_Height_Max", 14, 2},
            .{"min_Top_Side_Bearing", 16, 2},
            .{"min_Bottom_Side_Bearing", 18, 2},
            .{"yMax_Extent", 20, 2},
            .{"caret_Slope_Rise", 22, 2},
            .{"caret_Slope_Run", 24, 2},
            .{"caret_Offset", 26, 2},
            .{"Reserved", 28, 8},
            .{"metric_Data_Format", 36, 2},
            .{"number_Of_VMetrics", 38, 2},
            .{"long_metrics", 40, 8},
            .{"short_metrics", 48, 8},
        ], __bindings_generator_member_slots_119);
        if __bindings_generator_record_layout_failure_118 __bindings_generator_record_layout_valid_117 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_117, __bindings_generator_record_layout_failure_118);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_OS2_), 136, "TT_OS2_ has size % instead of 136");
        __bindings_generator_check_dimension(align_of(TT_OS2_), 8, "TT_OS2_ has alignment % instead of 8");
        __bindings_generator_record_info_120 := cast(*Type_Info_Struct) type_info(TT_OS2_);
        __bindings_generator_record_layout_valid_121 := true;
        __bindings_generator_record_layout_failure_122: string = "";
        __bindings_generator_member_slots_123: [39]s64;
        __bindings_generator_record_layout_failure_122 = __bindings_generator_check_rows(__bindings_generator_record_info_120, .[
            .{"version", 0, 2},
            .{"xAvgCharWidth", 2, 2},
            .{"usWeightClass", 4, 2},
            .{"usWidthClass", 6, 2},
            .{"fsType", 8, 2},
            .{"ySubscriptXSize", 10, 2},
            .{"ySubscriptYSize", 12, 2},
            .{"ySubscriptXOffset", 14, 2},
            .{"ySubscriptYOffset", 16, 2},
            .{"ySuperscriptXSize", 18, 2},
            .{"ySuperscriptYSize", 20, 2},
            .{"ySuperscriptXOffset", 22, 2},
            .{"ySuperscriptYOffset", 24, 2},
            .{"yStrikeoutSize", 26, 2},
            .{"yStrikeoutPosition", 28, 2},
            .{"sFamilyClass", 30, 2},
            .{"panose", 32, 10},
            .{"ulUnicodeRange1", 48, 8},
            .{"ulUnicodeRange2", 56, 8},
            .{"ulUnicodeRange3", 64, 8},
            .{"ulUnicodeRange4", 72, 8},
            .{"achVendID", 80, 4},
            .{"fsSelection", 84, 2},
            .{"usFirstCharIndex", 86, 2},
            .{"usLastCharIndex", 88, 2},
            .{"sTypoAscender", 90, 2},
            .{"sTypoDescender", 92, 2},
            .{"sTypoLineGap", 94, 2},
            .{"usWinAscent", 96, 2},
            .{"usWinDescent", 98, 2},
            .{"ulCodePageRange1", 104, 8},
            .{"ulCodePageRange2", 112, 8},
            .{"sxHeight", 120, 2},
            .{"sCapHeight", 122, 2},
            .{"usDefaultChar", 124, 2},
            .{"usBreakChar", 126, 2},
            .{"usMaxContext", 128, 2},
            .{"usLowerOpticalPointSize", 130, 2},
            .{"usUpperOpticalPointSize", 132, 2},
        ], __bindings_generator_member_slots_123);
        if __bindings_generator_record_layout_failure_122 __bindings_generator_record_layout_valid_121 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_121, __bindings_generator_record_layout_failure_122);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_Postscript_), 64, "TT_Postscript_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(TT_Postscript_), 8, "TT_Postscript_ has alignment % instead of 8");
        __bindings_generator_record_info_124 := cast(*Type_Info_Struct) type_info(TT_Postscript_);
        __bindings_generator_record_layout_valid_125 := true;
        __bindings_generator_record_layout_failure_126: string = "";
        __bindings_generator_member_slots_127: [9]s64;
        __bindings_generator_record_layout_failure_126 = __bindings_generator_check_rows(__bindings_generator_record_info_124, .[
            .{"FormatType", 0, 8},
            .{"italicAngle", 8, 8},
            .{"underlinePosition", 16, 2},
            .{"underlineThickness", 18, 2},
            .{"isFixedPitch", 24, 8},
            .{"minMemType42", 32, 8},
            .{"maxMemType42", 40, 8},
            .{"minMemType1", 48, 8},
            .{"maxMemType1", 56, 8},
        ], __bindings_generator_member_slots_127);
        if __bindings_generator_record_layout_failure_126 __bindings_generator_record_layout_valid_125 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_125, __bindings_generator_record_layout_failure_126);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_PCLT_), 64, "TT_PCLT_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(TT_PCLT_), 8, "TT_PCLT_ has alignment % instead of 8");
        __bindings_generator_record_info_128 := cast(*Type_Info_Struct) type_info(TT_PCLT_);
        __bindings_generator_record_layout_valid_129 := true;
        __bindings_generator_record_layout_failure_130: string = "";
        __bindings_generator_member_slots_131: [15]s64;
        __bindings_generator_record_layout_failure_130 = __bindings_generator_check_rows(__bindings_generator_record_info_128, .[
            .{"Version", 0, 8},
            .{"FontNumber", 8, 8},
            .{"Pitch", 16, 2},
            .{"xHeight", 18, 2},
            .{"Style", 20, 2},
            .{"TypeFamily", 22, 2},
            .{"CapHeight", 24, 2},
            .{"SymbolSet", 26, 2},
            .{"TypeFace", 28, 16},
            .{"CharacterComplement", 44, 8},
            .{"FileName", 52, 6},
            .{"StrokeWeight", 58, 1},
            .{"WidthType", 59, 1},
            .{"SerifStyle", 60, 1},
            .{"Reserved", 61, 1},
        ], __bindings_generator_member_slots_131);
        if __bindings_generator_record_layout_failure_130 __bindings_generator_record_layout_valid_129 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_129, __bindings_generator_record_layout_failure_130);
    }

    {
        __bindings_generator_check_dimension(size_of(TT_MaxProfile_), 40, "TT_MaxProfile_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(TT_MaxProfile_), 8, "TT_MaxProfile_ has alignment % instead of 8");
        __bindings_generator_record_info_132 := cast(*Type_Info_Struct) type_info(TT_MaxProfile_);
        __bindings_generator_record_layout_valid_133 := true;
        __bindings_generator_record_layout_failure_134: string = "";
        __bindings_generator_member_slots_135: [15]s64;
        __bindings_generator_record_layout_failure_134 = __bindings_generator_check_rows(__bindings_generator_record_info_132, .[
            .{"version", 0, 8},
            .{"numGlyphs", 8, 2},
            .{"maxPoints", 10, 2},
            .{"maxContours", 12, 2},
            .{"maxCompositePoints", 14, 2},
            .{"maxCompositeContours", 16, 2},
            .{"maxZones", 18, 2},
            .{"maxTwilightPoints", 20, 2},
            .{"maxStorage", 22, 2},
            .{"maxFunctionDefs", 24, 2},
            .{"maxInstructionDefs", 26, 2},
            .{"maxStackElements", 28, 2},
            .{"maxSizeOfInstructions", 30, 2},
            .{"maxComponentElements", 32, 2},
            .{"maxComponentDepth", 34, 2},
        ], __bindings_generator_member_slots_135);
        if __bindings_generator_record_layout_failure_134 __bindings_generator_record_layout_valid_133 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_133, __bindings_generator_record_layout_failure_134);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Module_Class_), 72, "FT_Module_Class_ has size % instead of 72");
        __bindings_generator_check_dimension(align_of(FT_Module_Class_), 8, "FT_Module_Class_ has alignment % instead of 8");
        __bindings_generator_record_info_136 := cast(*Type_Info_Struct) type_info(FT_Module_Class_);
        __bindings_generator_record_layout_valid_137 := true;
        __bindings_generator_record_layout_failure_138: string = "";
        __bindings_generator_member_slots_139: [9]s64;
        __bindings_generator_record_layout_failure_138 = __bindings_generator_check_rows(__bindings_generator_record_info_136, .[
            .{"module_flags", 0, 8},
            .{"module_size", 8, 8},
            .{"module_name", 16, 8},
            .{"module_version", 24, 8},
            .{"module_requires", 32, 8},
            .{"module_interface", 40, 8},
            .{"module_init", 48, 8},
            .{"module_done", 56, 8},
            .{"get_interface", 64, 8},
        ], __bindings_generator_member_slots_139);
        if __bindings_generator_record_layout_failure_138 __bindings_generator_record_layout_valid_137 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_137, __bindings_generator_record_layout_failure_138);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Color_), 4, "FT_Color_ has size % instead of 4");
        __bindings_generator_check_dimension(align_of(FT_Color_), 1, "FT_Color_ has alignment % instead of 1");
        __bindings_generator_record_info_140 := cast(*Type_Info_Struct) type_info(FT_Color_);
        __bindings_generator_record_layout_valid_141 := true;
        __bindings_generator_record_layout_failure_142: string = "";
        __bindings_generator_member_slots_143: [4]s64;
        __bindings_generator_record_layout_failure_142 = __bindings_generator_check_rows(__bindings_generator_record_info_140, .[
            .{"blue", 0, 1},
            .{"green", 1, 1},
            .{"red", 2, 1},
            .{"alpha", 3, 1},
        ], __bindings_generator_member_slots_143);
        if __bindings_generator_record_layout_failure_142 __bindings_generator_record_layout_valid_141 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_141, __bindings_generator_record_layout_failure_142);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Palette_Data_), 40, "FT_Palette_Data_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_Palette_Data_), 8, "FT_Palette_Data_ has alignment % instead of 8");
        __bindings_generator_record_info_144 := cast(*Type_Info_Struct) type_info(FT_Palette_Data_);
        __bindings_generator_record_layout_valid_145 := true;
        __bindings_generator_record_layout_failure_146: string = "";
        __bindings_generator_member_slots_147: [5]s64;
        __bindings_generator_record_layout_failure_146 = __bindings_generator_check_rows(__bindings_generator_record_info_144, .[
            .{"num_palettes", 0, 2},
            .{"palette_name_ids", 8, 8},
            .{"palette_flags", 16, 8},
            .{"num_palette_entries", 24, 2},
            .{"palette_entry_name_ids", 32, 8},
        ], __bindings_generator_member_slots_147);
        if __bindings_generator_record_layout_failure_146 __bindings_generator_record_layout_valid_145 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_145, __bindings_generator_record_layout_failure_146);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_LayerIterator_), 16, "FT_LayerIterator_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_LayerIterator_), 8, "FT_LayerIterator_ has alignment % instead of 8");
        __bindings_generator_record_info_148 := cast(*Type_Info_Struct) type_info(FT_LayerIterator_);
        __bindings_generator_record_layout_valid_149 := true;
        __bindings_generator_record_layout_failure_150: string = "";
        __bindings_generator_member_slots_151: [3]s64;
        __bindings_generator_record_layout_failure_150 = __bindings_generator_check_rows(__bindings_generator_record_info_148, .[
            .{"num_layers", 0, 4},
            .{"layer", 4, 4},
            .{"p", 8, 8},
        ], __bindings_generator_member_slots_151);
        if __bindings_generator_record_layout_failure_150 __bindings_generator_record_layout_valid_149 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_149, __bindings_generator_record_layout_failure_150);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ColorStopIterator_), 24, "FT_ColorStopIterator_ has size % instead of 24");
        __bindings_generator_check_dimension(align_of(FT_ColorStopIterator_), 8, "FT_ColorStopIterator_ has alignment % instead of 8");
        __bindings_generator_record_info_152 := cast(*Type_Info_Struct) type_info(FT_ColorStopIterator_);
        __bindings_generator_record_layout_valid_153 := true;
        __bindings_generator_record_layout_failure_154: string = "";
        __bindings_generator_member_slots_155: [4]s64;
        __bindings_generator_record_layout_failure_154 = __bindings_generator_check_rows(__bindings_generator_record_info_152, .[
            .{"num_color_stops", 0, 4},
            .{"current_color_stop", 4, 4},
            .{"p", 8, 8},
            .{"read_variable", 16, 1},
        ], __bindings_generator_member_slots_155);
        if __bindings_generator_record_layout_failure_154 __bindings_generator_record_layout_valid_153 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_153, __bindings_generator_record_layout_failure_154);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ColorIndex_), 4, "FT_ColorIndex_ has size % instead of 4");
        __bindings_generator_check_dimension(align_of(FT_ColorIndex_), 2, "FT_ColorIndex_ has alignment % instead of 2");
        __bindings_generator_record_info_156 := cast(*Type_Info_Struct) type_info(FT_ColorIndex_);
        __bindings_generator_record_layout_valid_157 := true;
        __bindings_generator_record_layout_failure_158: string = "";
        __bindings_generator_member_slots_159: [2]s64;
        __bindings_generator_record_layout_failure_158 = __bindings_generator_check_rows(__bindings_generator_record_info_156, .[
            .{"palette_index", 0, 2},
            .{"alpha", 2, 2},
        ], __bindings_generator_member_slots_159);
        if __bindings_generator_record_layout_failure_158 __bindings_generator_record_layout_valid_157 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_157, __bindings_generator_record_layout_failure_158);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ColorStop_), 16, "FT_ColorStop_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_ColorStop_), 8, "FT_ColorStop_ has alignment % instead of 8");
        __bindings_generator_record_info_160 := cast(*Type_Info_Struct) type_info(FT_ColorStop_);
        __bindings_generator_record_layout_valid_161 := true;
        __bindings_generator_record_layout_failure_162: string = "";
        __bindings_generator_member_slots_163: [2]s64;
        __bindings_generator_record_layout_failure_162 = __bindings_generator_check_rows(__bindings_generator_record_info_160, .[
            .{"stop_offset", 0, 8},
            .{"color", 8, 4},
        ], __bindings_generator_member_slots_163);
        if __bindings_generator_record_layout_failure_162 __bindings_generator_record_layout_valid_161 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_161, __bindings_generator_record_layout_failure_162);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ColorLine_), 32, "FT_ColorLine_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_ColorLine_), 8, "FT_ColorLine_ has alignment % instead of 8");
        __bindings_generator_record_info_164 := cast(*Type_Info_Struct) type_info(FT_ColorLine_);
        __bindings_generator_record_layout_valid_165 := true;
        __bindings_generator_record_layout_failure_166: string = "";
        __bindings_generator_member_slots_167: [2]s64;
        __bindings_generator_record_layout_failure_166 = __bindings_generator_check_rows(__bindings_generator_record_info_164, .[
            .{"extend", 0, 4},
            .{"color_stop_iterator", 8, 24},
        ], __bindings_generator_member_slots_167);
        if __bindings_generator_record_layout_failure_166 __bindings_generator_record_layout_valid_165 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_165, __bindings_generator_record_layout_failure_166);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Affine_23_), 48, "FT_Affine_23_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_Affine_23_), 8, "FT_Affine_23_ has alignment % instead of 8");
        __bindings_generator_record_info_168 := cast(*Type_Info_Struct) type_info(FT_Affine_23_);
        __bindings_generator_record_layout_valid_169 := true;
        __bindings_generator_record_layout_failure_170: string = "";
        __bindings_generator_member_slots_171: [6]s64;
        __bindings_generator_record_layout_failure_170 = __bindings_generator_check_rows(__bindings_generator_record_info_168, .[
            .{"_xx", 0, 8},
            .{"xy", 8, 8},
            .{"dx", 16, 8},
            .{"yx", 24, 8},
            .{"yy", 32, 8},
            .{"dy", 40, 8},
        ], __bindings_generator_member_slots_171);
        if __bindings_generator_record_layout_failure_170 __bindings_generator_record_layout_valid_169 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_169, __bindings_generator_record_layout_failure_170);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Opaque_Paint_), 16, "FT_Opaque_Paint_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Opaque_Paint_), 8, "FT_Opaque_Paint_ has alignment % instead of 8");
        __bindings_generator_record_info_172 := cast(*Type_Info_Struct) type_info(FT_Opaque_Paint_);
        __bindings_generator_record_layout_valid_173 := true;
        __bindings_generator_record_layout_failure_174: string = "";
        __bindings_generator_member_slots_175: [2]s64;
        __bindings_generator_record_layout_failure_174 = __bindings_generator_check_rows(__bindings_generator_record_info_172, .[
            .{"p", 0, 8},
            .{"insert_root_transform", 8, 1},
        ], __bindings_generator_member_slots_175);
        if __bindings_generator_record_layout_failure_174 __bindings_generator_record_layout_valid_173 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_173, __bindings_generator_record_layout_failure_174);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintColrLayers_), 16, "FT_PaintColrLayers_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_PaintColrLayers_), 8, "FT_PaintColrLayers_ has alignment % instead of 8");
        __bindings_generator_record_info_176 := cast(*Type_Info_Struct) type_info(FT_PaintColrLayers_);
        __bindings_generator_record_layout_valid_177 := true;
        __bindings_generator_record_layout_failure_178: string = "";
        __bindings_generator_member_slots_179: [1]s64;
        __bindings_generator_record_layout_failure_178 = __bindings_generator_check_rows(__bindings_generator_record_info_176, .[
            .{"layer_iterator", 0, 16},
        ], __bindings_generator_member_slots_179);
        if __bindings_generator_record_layout_failure_178 __bindings_generator_record_layout_valid_177 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_177, __bindings_generator_record_layout_failure_178);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintSolid_), 4, "FT_PaintSolid_ has size % instead of 4");
        __bindings_generator_check_dimension(align_of(FT_PaintSolid_), 2, "FT_PaintSolid_ has alignment % instead of 2");
        __bindings_generator_record_info_180 := cast(*Type_Info_Struct) type_info(FT_PaintSolid_);
        __bindings_generator_record_layout_valid_181 := true;
        __bindings_generator_record_layout_failure_182: string = "";
        __bindings_generator_member_slots_183: [1]s64;
        __bindings_generator_record_layout_failure_182 = __bindings_generator_check_rows(__bindings_generator_record_info_180, .[
            .{"color", 0, 4},
        ], __bindings_generator_member_slots_183);
        if __bindings_generator_record_layout_failure_182 __bindings_generator_record_layout_valid_181 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_181, __bindings_generator_record_layout_failure_182);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintLinearGradient_), 80, "FT_PaintLinearGradient_ has size % instead of 80");
        __bindings_generator_check_dimension(align_of(FT_PaintLinearGradient_), 8, "FT_PaintLinearGradient_ has alignment % instead of 8");
        __bindings_generator_record_info_184 := cast(*Type_Info_Struct) type_info(FT_PaintLinearGradient_);
        __bindings_generator_record_layout_valid_185 := true;
        __bindings_generator_record_layout_failure_186: string = "";
        __bindings_generator_member_slots_187: [4]s64;
        __bindings_generator_record_layout_failure_186 = __bindings_generator_check_rows(__bindings_generator_record_info_184, .[
            .{"colorline", 0, 32},
            .{"p0", 32, 16},
            .{"p1", 48, 16},
            .{"p2", 64, 16},
        ], __bindings_generator_member_slots_187);
        if __bindings_generator_record_layout_failure_186 __bindings_generator_record_layout_valid_185 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_185, __bindings_generator_record_layout_failure_186);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintRadialGradient_), 80, "FT_PaintRadialGradient_ has size % instead of 80");
        __bindings_generator_check_dimension(align_of(FT_PaintRadialGradient_), 8, "FT_PaintRadialGradient_ has alignment % instead of 8");
        __bindings_generator_record_info_188 := cast(*Type_Info_Struct) type_info(FT_PaintRadialGradient_);
        __bindings_generator_record_layout_valid_189 := true;
        __bindings_generator_record_layout_failure_190: string = "";
        __bindings_generator_member_slots_191: [5]s64;
        __bindings_generator_record_layout_failure_190 = __bindings_generator_check_rows(__bindings_generator_record_info_188, .[
            .{"colorline", 0, 32},
            .{"c0", 32, 16},
            .{"r0", 48, 8},
            .{"c1", 56, 16},
            .{"r1", 72, 8},
        ], __bindings_generator_member_slots_191);
        if __bindings_generator_record_layout_failure_190 __bindings_generator_record_layout_valid_189 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_189, __bindings_generator_record_layout_failure_190);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintSweepGradient_), 64, "FT_PaintSweepGradient_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(FT_PaintSweepGradient_), 8, "FT_PaintSweepGradient_ has alignment % instead of 8");
        __bindings_generator_record_info_192 := cast(*Type_Info_Struct) type_info(FT_PaintSweepGradient_);
        __bindings_generator_record_layout_valid_193 := true;
        __bindings_generator_record_layout_failure_194: string = "";
        __bindings_generator_member_slots_195: [4]s64;
        __bindings_generator_record_layout_failure_194 = __bindings_generator_check_rows(__bindings_generator_record_info_192, .[
            .{"colorline", 0, 32},
            .{"center", 32, 16},
            .{"start_angle", 48, 8},
            .{"end_angle", 56, 8},
        ], __bindings_generator_member_slots_195);
        if __bindings_generator_record_layout_failure_194 __bindings_generator_record_layout_valid_193 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_193, __bindings_generator_record_layout_failure_194);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintGlyph_), 24, "FT_PaintGlyph_ has size % instead of 24");
        __bindings_generator_check_dimension(align_of(FT_PaintGlyph_), 8, "FT_PaintGlyph_ has alignment % instead of 8");
        __bindings_generator_record_info_196 := cast(*Type_Info_Struct) type_info(FT_PaintGlyph_);
        __bindings_generator_record_layout_valid_197 := true;
        __bindings_generator_record_layout_failure_198: string = "";
        __bindings_generator_member_slots_199: [2]s64;
        __bindings_generator_record_layout_failure_198 = __bindings_generator_check_rows(__bindings_generator_record_info_196, .[
            .{"paint", 0, 16},
            .{"glyphID", 16, 4},
        ], __bindings_generator_member_slots_199);
        if __bindings_generator_record_layout_failure_198 __bindings_generator_record_layout_valid_197 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_197, __bindings_generator_record_layout_failure_198);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintColrGlyph_), 4, "FT_PaintColrGlyph_ has size % instead of 4");
        __bindings_generator_check_dimension(align_of(FT_PaintColrGlyph_), 4, "FT_PaintColrGlyph_ has alignment % instead of 4");
        __bindings_generator_record_info_200 := cast(*Type_Info_Struct) type_info(FT_PaintColrGlyph_);
        __bindings_generator_record_layout_valid_201 := true;
        __bindings_generator_record_layout_failure_202: string = "";
        __bindings_generator_member_slots_203: [1]s64;
        __bindings_generator_record_layout_failure_202 = __bindings_generator_check_rows(__bindings_generator_record_info_200, .[
            .{"glyphID", 0, 4},
        ], __bindings_generator_member_slots_203);
        if __bindings_generator_record_layout_failure_202 __bindings_generator_record_layout_valid_201 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_201, __bindings_generator_record_layout_failure_202);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintTransform_), 64, "FT_PaintTransform_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(FT_PaintTransform_), 8, "FT_PaintTransform_ has alignment % instead of 8");
        __bindings_generator_record_info_204 := cast(*Type_Info_Struct) type_info(FT_PaintTransform_);
        __bindings_generator_record_layout_valid_205 := true;
        __bindings_generator_record_layout_failure_206: string = "";
        __bindings_generator_member_slots_207: [2]s64;
        __bindings_generator_record_layout_failure_206 = __bindings_generator_check_rows(__bindings_generator_record_info_204, .[
            .{"paint", 0, 16},
            .{"affine", 16, 48},
        ], __bindings_generator_member_slots_207);
        if __bindings_generator_record_layout_failure_206 __bindings_generator_record_layout_valid_205 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_205, __bindings_generator_record_layout_failure_206);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintTranslate_), 32, "FT_PaintTranslate_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_PaintTranslate_), 8, "FT_PaintTranslate_ has alignment % instead of 8");
        __bindings_generator_record_info_208 := cast(*Type_Info_Struct) type_info(FT_PaintTranslate_);
        __bindings_generator_record_layout_valid_209 := true;
        __bindings_generator_record_layout_failure_210: string = "";
        __bindings_generator_member_slots_211: [3]s64;
        __bindings_generator_record_layout_failure_210 = __bindings_generator_check_rows(__bindings_generator_record_info_208, .[
            .{"paint", 0, 16},
            .{"dx", 16, 8},
            .{"dy", 24, 8},
        ], __bindings_generator_member_slots_211);
        if __bindings_generator_record_layout_failure_210 __bindings_generator_record_layout_valid_209 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_209, __bindings_generator_record_layout_failure_210);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintScale_), 48, "FT_PaintScale_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_PaintScale_), 8, "FT_PaintScale_ has alignment % instead of 8");
        __bindings_generator_record_info_212 := cast(*Type_Info_Struct) type_info(FT_PaintScale_);
        __bindings_generator_record_layout_valid_213 := true;
        __bindings_generator_record_layout_failure_214: string = "";
        __bindings_generator_member_slots_215: [5]s64;
        __bindings_generator_record_layout_failure_214 = __bindings_generator_check_rows(__bindings_generator_record_info_212, .[
            .{"paint", 0, 16},
            .{"scale_x", 16, 8},
            .{"scale_y", 24, 8},
            .{"center_x", 32, 8},
            .{"center_y", 40, 8},
        ], __bindings_generator_member_slots_215);
        if __bindings_generator_record_layout_failure_214 __bindings_generator_record_layout_valid_213 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_213, __bindings_generator_record_layout_failure_214);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintRotate_), 40, "FT_PaintRotate_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_PaintRotate_), 8, "FT_PaintRotate_ has alignment % instead of 8");
        __bindings_generator_record_info_216 := cast(*Type_Info_Struct) type_info(FT_PaintRotate_);
        __bindings_generator_record_layout_valid_217 := true;
        __bindings_generator_record_layout_failure_218: string = "";
        __bindings_generator_member_slots_219: [4]s64;
        __bindings_generator_record_layout_failure_218 = __bindings_generator_check_rows(__bindings_generator_record_info_216, .[
            .{"paint", 0, 16},
            .{"angle", 16, 8},
            .{"center_x", 24, 8},
            .{"center_y", 32, 8},
        ], __bindings_generator_member_slots_219);
        if __bindings_generator_record_layout_failure_218 __bindings_generator_record_layout_valid_217 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_217, __bindings_generator_record_layout_failure_218);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintSkew_), 48, "FT_PaintSkew_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_PaintSkew_), 8, "FT_PaintSkew_ has alignment % instead of 8");
        __bindings_generator_record_info_220 := cast(*Type_Info_Struct) type_info(FT_PaintSkew_);
        __bindings_generator_record_layout_valid_221 := true;
        __bindings_generator_record_layout_failure_222: string = "";
        __bindings_generator_member_slots_223: [5]s64;
        __bindings_generator_record_layout_failure_222 = __bindings_generator_check_rows(__bindings_generator_record_info_220, .[
            .{"paint", 0, 16},
            .{"x_skew_angle", 16, 8},
            .{"y_skew_angle", 24, 8},
            .{"center_x", 32, 8},
            .{"center_y", 40, 8},
        ], __bindings_generator_member_slots_223);
        if __bindings_generator_record_layout_failure_222 __bindings_generator_record_layout_valid_221 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_221, __bindings_generator_record_layout_failure_222);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_PaintComposite_), 40, "FT_PaintComposite_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_PaintComposite_), 8, "FT_PaintComposite_ has alignment % instead of 8");
        __bindings_generator_record_info_224 := cast(*Type_Info_Struct) type_info(FT_PaintComposite_);
        __bindings_generator_record_layout_valid_225 := true;
        __bindings_generator_record_layout_failure_226: string = "";
        __bindings_generator_member_slots_227: [3]s64;
        __bindings_generator_record_layout_failure_226 = __bindings_generator_check_rows(__bindings_generator_record_info_224, .[
            .{"source_paint", 0, 16},
            .{"composite_mode", 16, 4},
            .{"backdrop_paint", 24, 16},
        ], __bindings_generator_member_slots_227);
        if __bindings_generator_record_layout_failure_226 __bindings_generator_record_layout_valid_225 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_225, __bindings_generator_record_layout_failure_226);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_COLR_Paint_), 88, "FT_COLR_Paint_ has size % instead of 88");
        __bindings_generator_check_dimension(align_of(FT_COLR_Paint_), 8, "FT_COLR_Paint_ has alignment % instead of 8");
        __bindings_generator_record_info_228 := cast(*Type_Info_Struct) type_info(FT_COLR_Paint_);
        __bindings_generator_record_layout_valid_229 := true;
        __bindings_generator_record_layout_failure_230: string = "";
        __bindings_generator_member_slots_231: [2]s64;
        __bindings_generator_record_layout_failure_230 = __bindings_generator_check_rows(__bindings_generator_record_info_228, .[
            .{"format", 0, 4},
            .{"u", 8, 80},
        ], __bindings_generator_member_slots_231);
        if __bindings_generator_record_layout_failure_230 __bindings_generator_record_layout_valid_229 = false;
        if __bindings_generator_record_layout_valid_229 {
            __bindings_generator_nested_record_info_232 := cast(*Type_Info_Struct) __bindings_generator_record_info_228.members[__bindings_generator_member_slots_231[1]].type;
            if __bindings_generator_nested_record_info_232.type != .STRUCT {
__bindings_generator_record_layout_valid_229 = false;
__bindings_generator_record_layout_failure_230 = "u is not a reflected struct.";
            } else {
            __bindings_generator_nested_record_valid_233 := true;
            __bindings_generator_nested_record_failure_234: string = "";
        __bindings_generator_member_slots_235: [13]s64;
        __bindings_generator_nested_record_failure_234 = __bindings_generator_check_rows(__bindings_generator_nested_record_info_232, .[
            .{"colr_layers", 0, 16},
            .{"glyph", 0, 24},
            .{"solid", 0, 4},
            .{"linear_gradient", 0, 80},
            .{"radial_gradient", 0, 80},
            .{"sweep_gradient", 0, 64},
            .{"transform", 0, 64},
            .{"translate", 0, 32},
            .{"scale", 0, 48},
            .{"rotate", 0, 40},
            .{"skew", 0, 48},
            .{"composite", 0, 40},
            .{"colr_glyph", 0, 4},
        ], __bindings_generator_member_slots_235);
        if __bindings_generator_nested_record_failure_234 __bindings_generator_nested_record_valid_233 = false;
            if !__bindings_generator_nested_record_valid_233 {
                __bindings_generator_record_layout_valid_229 = false;
                __bindings_generator_record_layout_failure_230 = __bindings_generator_nested_record_failure_234;
            }
        }
        }
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_229, __bindings_generator_record_layout_failure_230);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_ClipBox_), 64, "FT_ClipBox_ has size % instead of 64");
        __bindings_generator_check_dimension(align_of(FT_ClipBox_), 8, "FT_ClipBox_ has alignment % instead of 8");
        __bindings_generator_record_info_236 := cast(*Type_Info_Struct) type_info(FT_ClipBox_);
        __bindings_generator_record_layout_valid_237 := true;
        __bindings_generator_record_layout_failure_238: string = "";
        __bindings_generator_member_slots_239: [4]s64;
        __bindings_generator_record_layout_failure_238 = __bindings_generator_check_rows(__bindings_generator_record_info_236, .[
            .{"bottom_left", 0, 16},
            .{"top_left", 16, 16},
            .{"top_right", 32, 16},
            .{"bottom_right", 48, 16},
        ], __bindings_generator_member_slots_239);
        if __bindings_generator_record_layout_failure_238 __bindings_generator_record_layout_valid_237 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_237, __bindings_generator_record_layout_failure_238);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_GlyphRec_), 40, "FT_GlyphRec_ has size % instead of 40");
        __bindings_generator_check_dimension(align_of(FT_GlyphRec_), 8, "FT_GlyphRec_ has alignment % instead of 8");
        __bindings_generator_record_info_240 := cast(*Type_Info_Struct) type_info(FT_GlyphRec_);
        __bindings_generator_record_layout_valid_241 := true;
        __bindings_generator_record_layout_failure_242: string = "";
        __bindings_generator_member_slots_243: [4]s64;
        __bindings_generator_record_layout_failure_242 = __bindings_generator_check_rows(__bindings_generator_record_info_240, .[
            .{"library", 0, 8},
            .{"clazz", 8, 8},
            .{"format", 16, 4},
            .{"advance", 24, 16},
        ], __bindings_generator_member_slots_243);
        if __bindings_generator_record_layout_failure_242 __bindings_generator_record_layout_valid_241 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_241, __bindings_generator_record_layout_failure_242);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_BitmapGlyphRec_), 88, "FT_BitmapGlyphRec_ has size % instead of 88");
        __bindings_generator_check_dimension(align_of(FT_BitmapGlyphRec_), 8, "FT_BitmapGlyphRec_ has alignment % instead of 8");
        __bindings_generator_record_info_244 := cast(*Type_Info_Struct) type_info(FT_BitmapGlyphRec_);
        __bindings_generator_record_layout_valid_245 := true;
        __bindings_generator_record_layout_failure_246: string = "";
        __bindings_generator_member_slots_247: [4]s64;
        __bindings_generator_record_layout_failure_246 = __bindings_generator_check_rows(__bindings_generator_record_info_244, .[
            .{"root", 0, 40},
            .{"left", 40, 4},
            .{"top", 44, 4},
            .{"bitmap", 48, 40},
        ], __bindings_generator_member_slots_247);
        if __bindings_generator_record_layout_failure_246 __bindings_generator_record_layout_valid_245 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_245, __bindings_generator_record_layout_failure_246);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_OutlineGlyphRec_), 80, "FT_OutlineGlyphRec_ has size % instead of 80");
        __bindings_generator_check_dimension(align_of(FT_OutlineGlyphRec_), 8, "FT_OutlineGlyphRec_ has alignment % instead of 8");
        __bindings_generator_record_info_248 := cast(*Type_Info_Struct) type_info(FT_OutlineGlyphRec_);
        __bindings_generator_record_layout_valid_249 := true;
        __bindings_generator_record_layout_failure_250: string = "";
        __bindings_generator_member_slots_251: [2]s64;
        __bindings_generator_record_layout_failure_250 = __bindings_generator_check_rows(__bindings_generator_record_info_248, .[
            .{"root", 0, 40},
            .{"outline", 40, 40},
        ], __bindings_generator_member_slots_251);
        if __bindings_generator_record_layout_failure_250 __bindings_generator_record_layout_valid_249 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_249, __bindings_generator_record_layout_failure_250);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_SvgGlyphRec_), 176, "FT_SvgGlyphRec_ has size % instead of 176");
        __bindings_generator_check_dimension(align_of(FT_SvgGlyphRec_), 8, "FT_SvgGlyphRec_ has alignment % instead of 8");
        __bindings_generator_record_info_252 := cast(*Type_Info_Struct) type_info(FT_SvgGlyphRec_);
        __bindings_generator_record_layout_valid_253 := true;
        __bindings_generator_record_layout_failure_254: string = "";
        __bindings_generator_member_slots_255: [10]s64;
        __bindings_generator_record_layout_failure_254 = __bindings_generator_check_rows(__bindings_generator_record_info_252, .[
            .{"root", 0, 40},
            .{"svg_document", 40, 8},
            .{"svg_document_length", 48, 8},
            .{"glyph_index", 56, 4},
            .{"metrics", 64, 56},
            .{"units_per_EM", 120, 2},
            .{"start_glyph_id", 122, 2},
            .{"end_glyph_id", 124, 2},
            .{"transform", 128, 32},
            .{"delta", 160, 16},
        ], __bindings_generator_member_slots_255);
        if __bindings_generator_record_layout_failure_254 __bindings_generator_record_layout_valid_253 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_253, __bindings_generator_record_layout_failure_254);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_MM_Axis_), 24, "FT_MM_Axis_ has size % instead of 24");
        __bindings_generator_check_dimension(align_of(FT_MM_Axis_), 8, "FT_MM_Axis_ has alignment % instead of 8");
        __bindings_generator_record_info_256 := cast(*Type_Info_Struct) type_info(FT_MM_Axis_);
        __bindings_generator_record_layout_valid_257 := true;
        __bindings_generator_record_layout_failure_258: string = "";
        __bindings_generator_member_slots_259: [3]s64;
        __bindings_generator_record_layout_failure_258 = __bindings_generator_check_rows(__bindings_generator_record_info_256, .[
            .{"name", 0, 8},
            .{"minimum", 8, 8},
            .{"maximum", 16, 8},
        ], __bindings_generator_member_slots_259);
        if __bindings_generator_record_layout_failure_258 __bindings_generator_record_layout_valid_257 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_257, __bindings_generator_record_layout_failure_258);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Multi_Master_), 104, "FT_Multi_Master_ has size % instead of 104");
        __bindings_generator_check_dimension(align_of(FT_Multi_Master_), 8, "FT_Multi_Master_ has alignment % instead of 8");
        __bindings_generator_record_info_260 := cast(*Type_Info_Struct) type_info(FT_Multi_Master_);
        __bindings_generator_record_layout_valid_261 := true;
        __bindings_generator_record_layout_failure_262: string = "";
        __bindings_generator_member_slots_263: [3]s64;
        __bindings_generator_record_layout_failure_262 = __bindings_generator_check_rows(__bindings_generator_record_info_260, .[
            .{"num_axis", 0, 4},
            .{"num_designs", 4, 4},
            .{"axis", 8, 96},
        ], __bindings_generator_member_slots_263);
        if __bindings_generator_record_layout_failure_262 __bindings_generator_record_layout_valid_261 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_261, __bindings_generator_record_layout_failure_262);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Var_Axis_), 48, "FT_Var_Axis_ has size % instead of 48");
        __bindings_generator_check_dimension(align_of(FT_Var_Axis_), 8, "FT_Var_Axis_ has alignment % instead of 8");
        __bindings_generator_record_info_264 := cast(*Type_Info_Struct) type_info(FT_Var_Axis_);
        __bindings_generator_record_layout_valid_265 := true;
        __bindings_generator_record_layout_failure_266: string = "";
        __bindings_generator_member_slots_267: [6]s64;
        __bindings_generator_record_layout_failure_266 = __bindings_generator_check_rows(__bindings_generator_record_info_264, .[
            .{"name", 0, 8},
            .{"minimum", 8, 8},
            .{"def", 16, 8},
            .{"maximum", 24, 8},
            .{"tag", 32, 8},
            .{"strid", 40, 4},
        ], __bindings_generator_member_slots_267);
        if __bindings_generator_record_layout_failure_266 __bindings_generator_record_layout_valid_265 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_265, __bindings_generator_record_layout_failure_266);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_Var_Named_Style_), 16, "FT_Var_Named_Style_ has size % instead of 16");
        __bindings_generator_check_dimension(align_of(FT_Var_Named_Style_), 8, "FT_Var_Named_Style_ has alignment % instead of 8");
        __bindings_generator_record_info_268 := cast(*Type_Info_Struct) type_info(FT_Var_Named_Style_);
        __bindings_generator_record_layout_valid_269 := true;
        __bindings_generator_record_layout_failure_270: string = "";
        __bindings_generator_member_slots_271: [3]s64;
        __bindings_generator_record_layout_failure_270 = __bindings_generator_check_rows(__bindings_generator_record_info_268, .[
            .{"coords", 0, 8},
            .{"strid", 8, 4},
            .{"psid", 12, 4},
        ], __bindings_generator_member_slots_271);
        if __bindings_generator_record_layout_failure_270 __bindings_generator_record_layout_valid_269 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_269, __bindings_generator_record_layout_failure_270);
    }

    {
        __bindings_generator_check_dimension(size_of(FT_MM_Var_), 32, "FT_MM_Var_ has size % instead of 32");
        __bindings_generator_check_dimension(align_of(FT_MM_Var_), 8, "FT_MM_Var_ has alignment % instead of 8");
        __bindings_generator_record_info_272 := cast(*Type_Info_Struct) type_info(FT_MM_Var_);
        __bindings_generator_record_layout_valid_273 := true;
        __bindings_generator_record_layout_failure_274: string = "";
        __bindings_generator_member_slots_275: [5]s64;
        __bindings_generator_record_layout_failure_274 = __bindings_generator_check_rows(__bindings_generator_record_info_272, .[
            .{"num_axis", 0, 4},
            .{"num_designs", 4, 4},
            .{"num_namedstyles", 8, 4},
            .{"axis", 16, 8},
            .{"namedstyle", 24, 8},
        ], __bindings_generator_member_slots_275);
        if __bindings_generator_record_layout_failure_274 __bindings_generator_record_layout_valid_273 = false;
        __bindings_generator_check_layout(__bindings_generator_record_layout_valid_273, __bindings_generator_record_layout_failure_274);
    }
}

