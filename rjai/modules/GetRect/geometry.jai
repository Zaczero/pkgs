#scope_export;

Rect :: struct {
    x, y, w, h: float;
}

// Both modules store positive extents; module policy selects which
// numerical y edge a vertical cut treats as physically top or bottom.
get_rect :: (x: float, y: float, w: float, h: float) -> Rect {
    return .{x, y, w, h};
}

get_quad :: (using r: Rect, snap_coordinates := false) -> (p0: Vector2, p1: Vector2, p2: Vector2, p3: Vector2) {
    p0: Vector2 = .{x, y};
    p1: Vector2 = .{x + w, y};
    p2: Vector2 = .{x + w, y + h};
    p3: Vector2 = .{x, y + h};

    // Snap each exposed corner to the nearest target pixel.
    if snap_coordinates {
        p0.x = floor(p0.x + 0.5);
        p0.y = floor(p0.y + 0.5);
        p1.x = floor(p1.x + 0.5);
        p1.y = floor(p1.y + 0.5);
        p2.x = floor(p2.x + 0.5);
        p2.y = floor(p2.y + 0.5);
        p3.x = floor(p3.x + 0.5);
        p3.y = floor(p3.y + 0.5);
    }

    return p0, p1, p2, p3;
}

is_inside :: (x: float, y: float, r: Rect) -> bool {
    // Points on rectangle edges count as inside.
    return x >= r.x && x <= r.x + r.w && y >= r.y && y <= r.y + r.h;
}

intersect :: (a: Rect, b: Rect) -> Rect {
    // Disjoint rectangles return a zero extent at the computed edge.
    x0 := max(a.x, b.x);
    y0 := max(a.y, b.y);
    x1 := min(a.x + a.w, b.x + b.w);
    y1 := min(a.y + a.h, b.y + b.h);
    return .{x0, y0, max(0.0, x1 - x0), max(0.0, y1 - y0)};
}

bound :: (a: Rect, b: Rect) -> Rect {
    // Bound is the minimum rectangle containing both input extents.
    x0 := min(a.x, b.x);
    y0 := min(a.y, b.y);
    x1 := max(a.x + a.w, b.x + b.w);
    y1 := max(a.y + a.h, b.y + b.h);
    return .{x0, y0, x1 - x0, y1 - y0};
}

expand :: (rect: Rect, amount: float) -> Rect {
    return .{rect.x - amount, rect.y - amount, rect.w + 2 * amount, rect.h + 2 * amount};
}

expand_x :: (rect: Rect, amount: float) -> Rect {
    return .{rect.x - amount, rect.y, rect.w + 2 * amount, rect.h};
}

expand_y :: (rect: Rect, amount: float) -> Rect {
    return .{rect.x, rect.y - amount, rect.w, rect.h + 2 * amount};
}

shrink :: (rect: Rect, amount: float) -> Rect {
    return expand(rect, -amount);
}

shrink_x :: (rect: Rect, amount: float) -> Rect {
    return expand_x(rect, -amount);
}

shrink_y :: (rect: Rect, amount: float) -> Rect {
    return expand_y(rect, -amount);
}

cut_left :: (rect: Rect, amount: float, margin := 0.0) -> (left: Rect, remainder: Rect) {
    left: Rect = .{rect.x, rect.y, amount, rect.h};
    remainder: Rect = .{rect.x + amount + margin, rect.y, rect.w - amount - margin, rect.h};
    return left, remainder;
}

cut_right :: (rect: Rect, amount: float, margin := 0.0) -> (right: Rect, remainder: Rect) {
    right: Rect = .{rect.x + rect.w - amount, rect.y, amount, rect.h};
    remainder: Rect = .{rect.x, rect.y, rect.w - amount - margin, rect.h};
    return right, remainder;
}

cut_bottom :: (rect: Rect, amount: float, margin := 0.0) -> (bottom: Rect, remainder: Rect) {
    bottom, remainder: Rect;
    // Vertical cuts select the physical edge in each module instance.
    #if GETRECT_LEFT_HANDED {
        bottom = .{rect.x, rect.y + rect.h - amount, rect.w, amount};
        remainder = .{rect.x, rect.y, rect.w, rect.h - amount - margin};
    } else {
        bottom = .{rect.x, rect.y, rect.w, amount};
        remainder = .{rect.x, rect.y + amount + margin, rect.w, rect.h - amount - margin};
    }
    return bottom, remainder;
}

cut_top :: (rect: Rect, amount: float, margin := 0.0) -> (top: Rect, remainder: Rect) {
    top, remainder: Rect;
    #if GETRECT_LEFT_HANDED {
        top = .{rect.x, rect.y, rect.w, amount};
        remainder = .{rect.x, rect.y + amount + margin, rect.w, rect.h - amount - margin};
    } else {
        top = .{rect.x, rect.y + rect.h - amount, rect.w, amount};
        remainder = .{rect.x, rect.y, rect.w, rect.h - amount - margin};
    }
    return top, remainder;
}

rescale :: (r: Rect, old_w: s32, old_h: s32) -> Rect {
    // Preserve the rectangle when either source or target extent is zero.
    if old_w <= 0 || old_h <= 0 || render_target_width <= 0 || render_target_height <= 0 {
        return r;
    }

    scale_x := cast(float) render_target_width / cast(float) old_w;
    scale_y := cast(float) render_target_height / cast(float) old_h;
    return .{r.x * scale_x, r.y * scale_y, r.w * scale_x, r.h * scale_y};
}

rescale :: (v: Vector2, old_w: s32, old_h: s32) -> Vector2 {
    if old_w <= 0 || old_h <= 0 || render_target_width <= 0 || render_target_height <= 0 {
        return v;
    }

    scale_x := cast(float) render_target_width / cast(float) old_w;
    scale_y := cast(float) render_target_height / cast(float) old_h;
    return .{v.x * scale_x, v.y * scale_y};
}
