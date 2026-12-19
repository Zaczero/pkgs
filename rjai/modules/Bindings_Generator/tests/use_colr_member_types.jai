#import "Basic";
#load "colr_member_types.jai";

exercise_typed_colr_members :: () {
    paint: FT_COLR_Paint;
    paint.format = cast(FT_PaintFormat) 3;
    assert(type_of(paint.format) == FT_PaintFormat);
    assert(type_of(paint.u.linear_gradient) == FT_PaintLinearGradient);
    assert(type_of(paint.u.linear_gradient.colorline) == FT_ColorLine);
    assert(type_of(paint.u.linear_gradient.colorline.extend) == FT_PaintExtend);
    assert(type_of(paint.u.linear_gradient.p0) == FT_Vector);
    assert(type_of(paint.u.radial_gradient.r0) == FT_Pos);
    assert(type_of(paint.u.sweep_gradient.start_angle) == FT_Fixed);
    assert(type_of(paint.u.composite.composite_mode) == FT_Composite_Mode);

    paint.u.linear_gradient.colorline.extend = FT_PaintExtend.REPEAT;
    paint.u.linear_gradient.p0.x = 11;
    paint.u.linear_gradient.p1.y = 13;
    assert(paint.u.linear_gradient.colorline.extend == FT_PaintExtend.REPEAT);
    assert(paint.u.linear_gradient.p0.x == 11);
    assert(paint.u.linear_gradient.p1.y == 13);

    paint.u.radial_gradient.r0 = 17;
    paint.u.radial_gradient.c1.x = 19;
    assert(paint.u.radial_gradient.r0 == 17);
    assert(paint.u.radial_gradient.c1.x == 19);

    paint.u.sweep_gradient.start_angle = 23;
    paint.u.sweep_gradient.center.y = 29;
    assert(paint.u.sweep_gradient.start_angle == 23);
    assert(paint.u.sweep_gradient.center.y == 29);

    paint.u.composite.composite_mode = FT_Composite_Mode.DEST;
    paint.u.composite.source_paint.insert_root = 31;
    assert(paint.u.composite.composite_mode == FT_Composite_Mode.DEST);
    assert(paint.u.composite.source_paint.insert_root == 31);

    controls: FT_Enum_Controls;
    assert(type_of(controls.format) == FT_PaintFormat);
    assert(type_of(controls.other_format) == FT_Other_PaintFormat);
    assert(type_of(controls.format) != type_of(controls.other_format));
    assert(type_of(controls.extend_alias) == FT_PaintExtend_Alias);
    controls.extend_alias = FT_PaintExtend_Alias.REFLECT;
    assert(controls.extend_alias == FT_PaintExtend_Alias.REFLECT);
    records: FT_Record_Controls;
    assert(type_of(records.vector) == FT_Vector);
    assert(type_of(records.other_vector) == FT_Other_Vector);
    assert(type_of(records.vector) != type_of(records.other_vector));
}

#run exercise_typed_colr_members();

main :: () {
    exercise_typed_colr_members();
    print("typed COLR members execute at #run and native\n");
}
