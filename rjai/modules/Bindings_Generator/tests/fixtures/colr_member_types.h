typedef unsigned char FT_Byte;
typedef unsigned char FT_Bool;
typedef unsigned int FT_UInt;
typedef long FT_Pos;
typedef long FT_Fixed;

typedef struct FT_Vector_ {
    FT_Pos x;
    FT_Pos y;
} FT_Vector;

typedef enum FT_PaintExtend_ {
    FT_PAINT_EXTEND_PAD = 0,
    FT_PAINT_EXTEND_REPEAT = 1,
    FT_PAINT_EXTEND_REFLECT = 2
} FT_PaintExtend;
typedef FT_PaintExtend FT_PaintExtend_Alias;

typedef enum FT_Composite_Mode_ {
    FT_COMPOSITE_MODE_CLEAR = 0,
    FT_COMPOSITE_MODE_SRC = 1,
    FT_COMPOSITE_MODE_DEST = 2
} FT_Composite_Mode;

typedef enum FT_PaintFormat_ {
    FT_PAINT_FORMAT_COLR_LAYERS = 1,
    FT_PAINT_FORMAT_SOLID = 2,
    FT_PAINT_FORMAT_LINEAR_GRADIENT = 3,
    FT_PAINT_FORMAT_COMPOSITE = 4
} FT_PaintFormat;

typedef enum FT_Other_PaintFormat_ {
    FT_OTHER_PAINT_FORMAT_FIRST = 1,
    FT_OTHER_PAINT_FORMAT_SECOND = 2,
    FT_OTHER_PAINT_FORMAT_THIRD = 3,
    FT_OTHER_PAINT_FORMAT_FOURTH = 4
} FT_Other_PaintFormat;

typedef struct FT_Other_Vector_ {
    FT_Pos x;
    FT_Pos y;
} FT_Other_Vector;

typedef struct FT_ColorStopIterator_ {
    FT_UInt num_color_stops;
    FT_UInt current_color_stop;
    FT_Byte *p;
    FT_Bool read_variable;
} FT_ColorStopIterator;

typedef struct FT_ColorLine_ {
    FT_PaintExtend extend;
    FT_ColorStopIterator color_stop_iterator;
} FT_ColorLine;

typedef struct FT_PaintLinearGradient_ {
    FT_ColorLine colorline;
    FT_Vector p0;
    FT_Vector p1;
    FT_Vector p2;
} FT_PaintLinearGradient;

typedef struct FT_PaintRadialGradient_ {
    FT_ColorLine colorline;
    FT_Vector c0;
    FT_Pos r0;
    FT_Vector c1;
    FT_Pos r1;
} FT_PaintRadialGradient;

typedef struct FT_PaintSweepGradient_ {
    FT_ColorLine colorline;
    FT_Vector center;
    FT_Fixed start_angle;
    FT_Fixed end_angle;
} FT_PaintSweepGradient;

typedef struct FT_OpaquePaint_ {
    void *p;
    FT_UInt insert_root;
} FT_OpaquePaint;

typedef struct FT_PaintComposite_ {
    FT_OpaquePaint source_paint;
    FT_Composite_Mode composite_mode;
    FT_OpaquePaint backdrop_paint;
} FT_PaintComposite;

typedef struct FT_COLR_Paint_ {
    FT_PaintFormat format;
    union {
        FT_PaintLinearGradient linear_gradient;
        FT_PaintRadialGradient radial_gradient;
        FT_PaintSweepGradient sweep_gradient;
        FT_PaintComposite composite;
    } u;
} FT_COLR_Paint;

typedef struct FT_Enum_Controls_ {
    FT_PaintFormat format;
    FT_Other_PaintFormat other_format;
    FT_PaintExtend_Alias extend_alias;
} FT_Enum_Controls;

typedef struct FT_Record_Controls_ {
    FT_Vector vector;
    FT_Other_Vector other_vector;
} FT_Record_Controls;
