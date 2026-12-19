probe :: () -> s32 {
    rect := get_rect(10, 20, 100, 60);
    if type_of(rect.x) != float32 return 1;
    top, top_rest := cut_top(rect, 15, margin = 2);
    bottom, bottom_rest := cut_bottom(rect, 10, margin = 3);
    #if GETRECT_LEFT_HANDED {
        if top.y != 20 || top_rest.y != 37 || top_rest.h != 43 return 2;
        if bottom.y != 70 || bottom_rest.y != 20 || bottom_rest.h != 47 return 3;
    } else {
        if top.y != 65 || top_rest.y != 20 || top_rest.h != 43 return 4;
        if bottom.y != 20 || bottom_rest.y != 33 || bottom_rest.h != 47 return 5;
    }
    if top.h != 15 || bottom.h != 10 return 6;
    left, left_rest := cut_left(rect, 12, margin = 3);
    if left.x != 10 || left.w != 12 || left_rest.x != 25 || left_rest.w != 85 return 7;
    right, right_rest := cut_right(rect, 14, margin = 4);
    if right.x != 96 || right.w != 14 || right_rest.x != 10 || right_rest.w != 82 return 8;
    oversized, remainder := cut_top(rect, 75);
    if oversized.h != 75 || remainder.h != -15 return 9;
    if !is_inside(110, 80, rect) || is_inside(111, 80, rect) return 10;
    expanded := expand(rect, 5);
    if expanded.x != 5 || expanded.y != 15 || expanded.w != 110 || expanded.h != 70 return 11;
    shrunk := shrink(rect, 5);
    if shrunk.x != 15 || shrunk.y != 25 || shrunk.w != 90 || shrunk.h != 50 return 12;
    overlap := intersect(rect, get_rect(50, 40, 80, 30));
    if overlap.x != 50 || overlap.y != 40 || overlap.w != 60 || overlap.h != 30 return 13;
    empty := intersect(rect, get_rect(120, 90, 5, 5));
    if empty.w != 0 || empty.h != 0 return 14;
    bounds := bound(rect, get_rect(5, 10, 15, 20));
    if bounds.x != 5 || bounds.y != 10 || bounds.w != 105 || bounds.h != 70 return 15;
    p0, p1, p2, p3 := get_quad(get_rect(1.4, 2.6, 3.1, 4.1), snap_coordinates = true);
    if p0.x != 1 || p0.y != 3 || p1.x != 5 || p2.y != 7 || p3.x != 1 return 16;
    render_target_width = 800;
    render_target_height = 600;
    scaled := rescale(rect, 400, 300);
    if scaled.x != 20 || scaled.y != 40 || scaled.w != 200 || scaled.h != 120 return 17;
    unchanged := rescale(rect, 0, 300);
    if unchanged.x != 10 || unchanged.y != 20 || unchanged.w != 100 || unchanged.h != 60 return 18;
    return 0;
}
