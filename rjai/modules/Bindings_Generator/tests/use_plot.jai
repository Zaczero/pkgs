#import "Basic";
#load "generated.jai";

#assert size_of(Mark) == 16;
#assert INK_PEAR.r == 178 && INK_PEAR.coverage == 210;
#assert INK_PLUM.g == 48 && INK_PLUM.b == 96;
#assert cast(u32) (PlotFlags.SNAP | PlotFlags.FADE) == 5;
#assert !#exists(local_only);
#assert !#exists(not_in_archive);

coverage :: (mark: *Mark) -> s32 #c_call {
    return cast(s32) mark.shade.coverage;
}

main :: () {
    assert(plot_enabled(Stroke.DOT) && plot_previous() == 7);
    assert(!plot_enabled(Stroke.DASH) && plot_previous() == 313);
    raw: s32 = 19;
    assert(!plot_enabled(raw) && plot_previous() == 19);

    mark: Mark;
    mark.origin = plot_shift(.{2.5, 1.0}, .{-1.0, 3.25});
    assert(mark.origin.x == 1.5 && mark.origin.y == 4.25);
    mark.samples = 22;
    mark.shade = palette_tint(INK_PLUM, 2, cast(s32) 19, cast(s32) -7);
    assert(mark.shade.g == 60);
    assert(plot_score(*mark, coverage) == 260);
    print("plot bindings passed\n");
}
