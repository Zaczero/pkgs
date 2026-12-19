// HSV to RGB in the input color space. Hue is in degrees; saturation and
// value normally lie in [0, 1], but neither is clipped.
#scope_file;
Math :: #import "Math";

// Each primary has a flat peak and two 60-degree ramps. Keep the phase
// shift in float32 turns before wrapping, including the full turn for red:
// reducing the hue first changes rounding at the sector boundaries.
channel :: (phase: float, saturation: float, value: float) -> float {
    ramp := Math.abs(6 * fract(phase) - 3) - 1;
    primary := Math.clamp(ramp, 0, 1);
    return value * Math.lerp(1.0, primary, saturation);
}

#scope_export;

fract :: (x: float) -> float {
    return Math.frac(x);
}

hsv_to_rgb :: (cx: float, cy: float, cz: float) -> (r: float, g: float, b: float) {
    turns := cx / 360;
    return channel(turns + 1, cy, cz),
           channel(turns + 2.0 / 3.0, cy, cz),
           channel(turns + 1.0 / 3.0, cy, cz);
}

hsv_to_rgb :: (hsv: Math.Vector3) -> Math.Vector3 {
    r, g, b := hsv_to_rgb(hsv.x, hsv.y, hsv.z);
    return .{r, g, b};
}
