#scope_file;

Math :: #import "Math";

SRGB_DECODE_THRESHOLD : float64 : 0.04045;
SRGB_ENCODE_THRESHOLD : float64 : 0.0031308;
SRGB_LINEAR_SCALE : float64 : 12.92;
SRGB_POWER_SCALE : float64 : 1.055;
SRGB_POWER_OFFSET : float64 : 0.055;
SRGB_GAMMA : float64 : 2.4;
SRGB_INVERSE_GAMMA : float64 : 1.0 / 2.4;

#scope_export;

// The sRGB transfer functions preserve Vector4 alpha.
srgb_to_linear :: (value: float64) -> float64 {
    negative := value < 0.0;
    magnitude := value;
    if negative magnitude = -value;

    if magnitude <= SRGB_DECODE_THRESHOLD {
        return value / SRGB_LINEAR_SCALE;
    }

    powered := Math.pow((magnitude + SRGB_POWER_OFFSET) / SRGB_POWER_SCALE, SRGB_GAMMA);
    if negative return -powered;
    return powered;
}

srgb_to_linear :: (value: float32) -> float32 {
    wide := cast(float64) value;
    converted := srgb_to_linear(wide);
    // Retain IEEE float narrowing, including overflow to infinity.
    return cast, no_check(float32) converted;
}

srgb_to_linear :: (value: Math.Vector3) -> Math.Vector3 {
    result := value;
    result.x = srgb_to_linear(value.x);
    result.y = srgb_to_linear(value.y);
    result.z = srgb_to_linear(value.z);
    return result;
}

srgb_to_linear :: (value: Math.Vector4) -> Math.Vector4 {
    result := value;
    result.x = srgb_to_linear(value.x);
    result.y = srgb_to_linear(value.y);
    result.z = srgb_to_linear(value.z);
    return result;
}

linear_to_srgb :: (value: float64) -> float64 {
    negative := value < 0.0;
    magnitude := value;
    if negative magnitude = -value;

    if magnitude <= SRGB_ENCODE_THRESHOLD {
        return SRGB_LINEAR_SCALE * value;
    }

    powered := SRGB_POWER_SCALE * Math.pow(magnitude, SRGB_INVERSE_GAMMA) - SRGB_POWER_OFFSET;
    if negative return -powered;
    return powered;
}

linear_to_srgb :: (value: float32) -> float32 {
    wide := cast(float64) value;
    converted := linear_to_srgb(wide);
    // Retain IEEE float narrowing, including overflow to infinity.
    return cast, no_check(float32) converted;
}

linear_to_srgb :: (value: Math.Vector3) -> Math.Vector3 {
    result := value;
    result.x = linear_to_srgb(value.x);
    result.y = linear_to_srgb(value.y);
    result.z = linear_to_srgb(value.z);
    return result;
}

linear_to_srgb :: (value: Math.Vector4) -> Math.Vector4 {
    result := value;
    result.x = linear_to_srgb(value.x);
    result.y = linear_to_srgb(value.y);
    result.z = linear_to_srgb(value.z);
    return result;
}
