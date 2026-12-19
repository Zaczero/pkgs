#scope_export;

stb_image_resize :: #library "linux/stb_image_resize";

stbir_uint8 :: u8;
stbir_uint16 :: u16;
stbir_uint32 :: u32;

STBIR_ALPHA_CHANNEL_NONE :: -1;
STBIR_FLAG_ALPHA_PREMULTIPLIED :: 1;
STBIR_FLAG_ALPHA_USES_COLORSPACE :: 2;

// the C enum types and exported constants follow the generated-binding
// convention. Values and procedure signatures come from stb_image_resize v0.97.
stbir_edge :: enum s32 #specified {
    STBIR_EDGE_CLAMP :: 1;
    STBIR_EDGE_REFLECT :: 2;
    STBIR_EDGE_WRAP :: 3;
    STBIR_EDGE_ZERO :: 4;
}
STBIR_EDGE_CLAMP :: stbir_edge.STBIR_EDGE_CLAMP;
STBIR_EDGE_REFLECT :: stbir_edge.STBIR_EDGE_REFLECT;
STBIR_EDGE_WRAP :: stbir_edge.STBIR_EDGE_WRAP;
STBIR_EDGE_ZERO :: stbir_edge.STBIR_EDGE_ZERO;

stbir_filter :: enum s32 #specified {
    STBIR_FILTER_DEFAULT :: 0;
    STBIR_FILTER_BOX :: 1;
    STBIR_FILTER_TRIANGLE :: 2;
    STBIR_FILTER_CUBICBSPLINE :: 3;
    STBIR_FILTER_CATMULLROM :: 4;
    STBIR_FILTER_MITCHELL :: 5;
}
STBIR_FILTER_DEFAULT :: stbir_filter.STBIR_FILTER_DEFAULT;
STBIR_FILTER_BOX :: stbir_filter.STBIR_FILTER_BOX;
STBIR_FILTER_TRIANGLE :: stbir_filter.STBIR_FILTER_TRIANGLE;
STBIR_FILTER_CUBICBSPLINE :: stbir_filter.STBIR_FILTER_CUBICBSPLINE;
STBIR_FILTER_CATMULLROM :: stbir_filter.STBIR_FILTER_CATMULLROM;
STBIR_FILTER_MITCHELL :: stbir_filter.STBIR_FILTER_MITCHELL;

stbir_colorspace :: enum s32 #specified {
    STBIR_COLORSPACE_LINEAR :: 0;
    STBIR_COLORSPACE_SRGB :: 1;
    STBIR_MAX_COLORSPACES :: 2;
}
STBIR_COLORSPACE_LINEAR :: stbir_colorspace.STBIR_COLORSPACE_LINEAR;
STBIR_COLORSPACE_SRGB :: stbir_colorspace.STBIR_COLORSPACE_SRGB;
STBIR_MAX_COLORSPACES :: stbir_colorspace.STBIR_MAX_COLORSPACES;

stbir_datatype :: enum s32 #specified {
    STBIR_TYPE_UINT8 :: 0;
    STBIR_TYPE_UINT16 :: 1;
    STBIR_TYPE_UINT32 :: 2;
    STBIR_TYPE_FLOAT :: 3;
    STBIR_MAX_TYPES :: 4;
}
STBIR_TYPE_UINT8 :: stbir_datatype.STBIR_TYPE_UINT8;
STBIR_TYPE_UINT16 :: stbir_datatype.STBIR_TYPE_UINT16;
STBIR_TYPE_UINT32 :: stbir_datatype.STBIR_TYPE_UINT32;
STBIR_TYPE_FLOAT :: stbir_datatype.STBIR_TYPE_FLOAT;
STBIR_MAX_TYPES :: stbir_datatype.STBIR_MAX_TYPES;

stbir_resize_uint8 :: (input_pixels: *u8, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *u8, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32) -> s32 #foreign stb_image_resize;
stbir_resize_float :: (input_pixels: *float32, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *float32, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32) -> s32 #foreign stb_image_resize;
stbir_resize_uint8_srgb :: (input_pixels: *u8, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *u8, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32, alpha_channel: s32, flags: s32) -> s32 #foreign stb_image_resize;
stbir_resize_uint8_srgb_edgemode :: (input_pixels: *u8, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *u8, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32, alpha_channel: s32, flags: s32, edge_wrap_mode: stbir_edge) -> s32 #foreign stb_image_resize;
stbir_resize_uint8_generic :: (input_pixels: *u8, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *u8, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32, alpha_channel: s32, flags: s32, edge_wrap_mode: stbir_edge, filter: stbir_filter, space: stbir_colorspace, alloc_context: *void) -> s32 #foreign stb_image_resize;
stbir_resize_uint16_generic :: (input_pixels: *stbir_uint16, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *stbir_uint16, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32, alpha_channel: s32, flags: s32, edge_wrap_mode: stbir_edge, filter: stbir_filter, space: stbir_colorspace, alloc_context: *void) -> s32 #foreign stb_image_resize;
stbir_resize_float_generic :: (input_pixels: *float32, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *float32, output_w: s32, output_h: s32, output_stride_in_bytes: s32, num_channels: s32, alpha_channel: s32, flags: s32, edge_wrap_mode: stbir_edge, filter: stbir_filter, space: stbir_colorspace, alloc_context: *void) -> s32 #foreign stb_image_resize;
stbir_resize :: (input_pixels: *void, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *void, output_w: s32, output_h: s32, output_stride_in_bytes: s32, datatype: stbir_datatype, num_channels: s32, alpha_channel: s32, flags: s32, edge_mode_horizontal: stbir_edge, edge_mode_vertical: stbir_edge, filter_horizontal: stbir_filter, filter_vertical: stbir_filter, space: stbir_colorspace, alloc_context: *void) -> s32 #foreign stb_image_resize;
stbir_resize_subpixel :: (input_pixels: *void, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *void, output_w: s32, output_h: s32, output_stride_in_bytes: s32, datatype: stbir_datatype, num_channels: s32, alpha_channel: s32, flags: s32, edge_mode_horizontal: stbir_edge, edge_mode_vertical: stbir_edge, filter_horizontal: stbir_filter, filter_vertical: stbir_filter, space: stbir_colorspace, alloc_context: *void, x_scale: float32, y_scale: float32, x_offset: float32, y_offset: float32) -> s32 #foreign stb_image_resize;
stbir_resize_region :: (input_pixels: *void, input_w: s32, input_h: s32, input_stride_in_bytes: s32, output_pixels: *void, output_w: s32, output_h: s32, output_stride_in_bytes: s32, datatype: stbir_datatype, num_channels: s32, alpha_channel: s32, flags: s32, edge_mode_horizontal: stbir_edge, edge_mode_vertical: stbir_edge, filter_horizontal: stbir_filter, filter_vertical: stbir_filter, space: stbir_colorspace, alloc_context: *void, s0: float32, t0: float32, s1: float32, t1: float32) -> s32 #foreign stb_image_resize;
