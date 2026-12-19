#scope_export;

rgb_to_hsv :: (r: float, g: float, b: float) -> (h: float, s: float, v: float) {
    h: float;
    maximum := max(r, max(g, b));
    minimum := min(r, min(g, b));
    delta := maximum - minimum;
    v := maximum;
    if maximum <= 0 return 0, 0, 0;
    s := delta / maximum;
    if delta == 0 return 0, 0, v;
    if maximum == r {
        h = 60 * cast(float) fmod_cycling((g - b) / delta, 6);
    } else if maximum == g {
        h = 60 * ((b - r) / delta + 2);
    } else {
        h = 60 * ((r - g) / delta + 4);
    }
    return cast(float) fmod_cycling(h, 360), s, v;
}

rgb_to_hsv :: (rgb: Vector3) -> Vector3 {
    h, s, v := rgb_to_hsv(rgb.x, rgb.y, rgb.z);
    return .{h, s, v};
}

hsv_to_rgb :: (cx: float, cy: float, cz: float) -> (r: float, g: float, b: float) {
    chroma := cz * cy;
    h6 := cast(float) fmod_cycling(cx / 60, 6);
    x := chroma * (1 - abs(cast(float) fmod_cycling(h6, 2) - 1));
    m := cz - chroma;
    if h6 < 1 return chroma + m, x + m, m;
    if h6 < 2 return x + m, chroma + m, m;
    if h6 < 3 return m, chroma + m, x + m;
    if h6 < 4 return m, x + m, chroma + m;
    if h6 < 5 return x + m, m, chroma + m;
    return chroma + m, m, x + m;
}

hsv_to_rgb :: (hsv: Vector3) -> Vector3 {
    r, g, b := hsv_to_rgb(hsv.x, hsv.y, hsv.z);
    return .{r, g, b};
}
