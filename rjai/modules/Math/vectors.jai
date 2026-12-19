#scope_export;

Complex :: #type,isa Vector2;
AnyVector2 :: struct { x: float; y: float; }

make_vector2 :: (x: float, y: float) -> Vector2 { return .{x = x, y = y}; }
make_vector2 :: (x: float) -> Vector2 { return .{x = x, y = x}; }
make_vector3 :: (x: float, y: float, z: float) -> Vector3 { return .{x = x, y = y, z = z}; }
make_vector3 :: (x: float) -> Vector3 { return .{x = x, y = x, z = x}; }
make_vector3 :: (c: [3]float) -> Vector3 { return .{x = c[0], y = c[1], z = c[2]}; }
make_vector3 :: (using v: Vector2, z: float) -> Vector3 { return .{x = v.x, y = v.y, z = z}; }
make_vector4 :: (x: float, y: float, z: float, w: float) -> Vector4 { return .{x = x, y = y, z = z, w = w}; }
make_vector4 :: (x: float) -> Vector4 { return .{x = x, y = x, z = x, w = x}; }
make_vector4 :: (using v: Vector2, z: float, w: float) -> Vector4 { return .{x = v.x, y = v.y, z = z, w = w}; }
make_vector4 :: (using v: Vector3, w: float) -> Vector4 { return .{x = v.x, y = v.y, z = v.z, w = w}; }

xy :: (x: float, y: float) -> Vector2 { return .{x = x, y = y}; }
xy :: (x: float) -> Vector2 { return .{x = x, y = x}; }
xyz :: (x: float, y: float, z: float) -> Vector3 { return .{x = x, y = y, z = z}; }
xyz :: (x: float) -> Vector3 { return .{x = x, y = x, z = x}; }
xyz :: (c: [3]float) -> Vector3 { return .{x = c[0], y = c[1], z = c[2]}; }
xyz :: (using v: Vector2, z: float) -> Vector3 { return .{x = v.x, y = v.y, z = z}; }
xyzw :: (x: float, y: float, z: float, w: float) -> Vector4 { return .{x = x, y = y, z = z, w = w}; }
xyzw :: (x: float) -> Vector4 { return .{x = x, y = x, z = x, w = x}; }
xyzw :: (using v: Vector2, z: float, w: float) -> Vector4 { return .{x = v.x, y = v.y, z = z, w = w}; }
xyzw :: (using v: Vector3, w: float) -> Vector4 { return .{x = v.x, y = v.y, z = v.z, w = w}; }
rgb :: xyz;
rgba :: xyzw;

// Fresh bodies use exact component arithmetic/equality and
// ordered comparisons, not approximate geometric comparisons.
operator + :: (a: Vector2, b: Vector2) -> Vector2 { return .{x = a.x+b.x, y = a.y+b.y}; }
operator - :: (a: Vector2, b: Vector2) -> Vector2 { return .{x = a.x-b.x, y = a.y-b.y}; }
operator - :: (a: Vector2) -> Vector2 { return .{x = -a.x, y = -a.y}; }
operator * :: (a: Vector2, b: Vector2) -> Vector2 { return .{x = a.x*b.x, y = a.y*b.y}; }
operator / :: (a: Vector2, b: Vector2) -> Vector2 { return .{x = a.x/b.x, y = a.y/b.y}; }
operator * :: (a: Vector2, k: float) -> Vector2 #symmetric { return .{x = a.x*k, y = a.y*k}; }
operator / :: (a: Vector2, k: float) -> Vector2 { return .{x = a.x/k, y = a.y/k}; }
operator / :: (k: float, a: Vector2) -> Vector2 { return .{x = k/a.x, y = k/a.y}; }
operator == :: (a: Vector2, b: Vector2) -> bool { return a.x == b.x && a.y == b.y; }

operator + :: (a: Vector3, b: Vector3) -> Vector3 { return .{x = a.x+b.x, y = a.y+b.y, z = a.z+b.z}; }
operator - :: (a: Vector3, b: Vector3) -> Vector3 { return .{x = a.x-b.x, y = a.y-b.y, z = a.z-b.z}; }
operator - :: (a: Vector3) -> Vector3 { return .{x = -a.x, y = -a.y, z = -a.z}; }
operator * :: (a: Vector3, b: Vector3) -> Vector3 { return .{x = a.x*b.x, y = a.y*b.y, z = a.z*b.z}; }
operator / :: (a: Vector3, b: Vector3) -> Vector3 { return .{x = a.x/b.x, y = a.y/b.y, z = a.z/b.z}; }
operator * :: (a: Vector3, k: float) -> Vector3 #symmetric { return .{x = a.x*k, y = a.y*k, z = a.z*k}; }
operator * :: (a: Vector3, k: float64) -> Vector3 #symmetric {
    return .{x = cast(float) (cast(float64) a.x*k), y = cast(float) (cast(float64) a.y*k), z = cast(float) (cast(float64) a.z*k)};
}
operator / :: (a: Vector3, k: float) -> Vector3 { return .{x = a.x/k, y = a.y/k, z = a.z/k}; }
operator / :: (k: float, a: Vector3) -> Vector3 { return .{x = k/a.x, y = k/a.y, z = k/a.z}; }
operator == :: (a: Vector3, b: Vector3) -> bool { return a.x == b.x && a.y == b.y && a.z == b.z; }

operator + :: (a: Vector4, b: Vector4) -> Vector4 { return .{x = a.x+b.x, y = a.y+b.y, z = a.z+b.z, w = a.w+b.w}; }
operator - :: (a: Vector4, b: Vector4) -> Vector4 { return .{x = a.x-b.x, y = a.y-b.y, z = a.z-b.z, w = a.w-b.w}; }
operator - :: (a: Vector4) -> Vector4 { return .{x = -a.x, y = -a.y, z = -a.z, w = -a.w}; }
operator * :: (a: Vector4, b: Vector4) -> Vector4 { return .{x = a.x*b.x, y = a.y*b.y, z = a.z*b.z, w = a.w*b.w}; }
operator / :: (a: Vector4, b: Vector4) -> Vector4 { return .{x = a.x/b.x, y = a.y/b.y, z = a.z/b.z, w = a.w/b.w}; }
operator * :: (a: Vector4, k: float) -> Vector4 #symmetric { return .{x = a.x*k, y = a.y*k, z = a.z*k, w = a.w*k}; }
operator / :: (a: Vector4, k: float) -> Vector4 { return .{x = a.x/k, y = a.y/k, z = a.z/k, w = a.w/k}; }
operator / :: (k: float, a: Vector4) -> Vector4 { return .{x = k/a.x, y = k/a.y, z = k/a.z, w = k/a.w}; }
operator == :: (a: Vector4, b: Vector4) -> bool { return a.x == b.x && a.y == b.y && a.z == b.z && a.w == b.w; }

// Complex multiplication uses the standard complex product rather
// than Vector2's componentwise product.
operator * :: (a: Complex, b: Complex) -> Complex { return .{x = a.x*b.x - a.y*b.y, y = a.y*b.x + a.x*b.y}; }
dot_product :: (a: Vector2, b: Vector2) -> float { return a.x*b.x + a.y*b.y; }
dot_product :: (a: Vector3, b: Vector3) -> float { return a.x*b.x + a.y*b.y + a.z*b.z; }
dot_product :: (a: Vector4, b: Vector4) -> float { return a.x*b.x + a.y*b.y + a.z*b.z + a.w*b.w; }
dot_product :: (a: Quaternion, b: Quaternion) -> float { return a.x*b.x + a.y*b.y + a.z*b.z + a.w*b.w; }
dot :: dot_product;
cross_product :: (a: Vector3, b: Vector3) -> Vector3 { return .{x = a.y*b.z-a.z*b.y, y = a.z*b.x-a.x*b.z, z = a.x*b.y-a.y*b.x}; }
cross :: cross_product;

length_squared :: (a: Vector2) -> float { return dot_product(a, a); }
length_squared :: (a: Vector3) -> float { return dot_product(a, a); }
length_squared :: (a: Vector4) -> float { return dot_product(a, a); }
length_squared :: (a: Quaternion) -> float { return dot_product(a, a); }
length :: (a: Vector2) -> float { return cast(float) numeric_length32(a.component); }
length :: (a: Vector3) -> float { return cast(float) numeric_length32(a.component); }
length :: (a: Vector4) -> float { return cast(float) numeric_length32(a.component); }
length :: (a: Quaternion) -> float { return cast(float) numeric_length32(a.component); }

// Retain the unrounded norm for division. A reported float length
// may overflow even when all inputs and the normalized direction are finite.
// The original length <= epsilon branch returns the one fallback value
// unchanged; the fallback is not normalized.
normalize :: (v: *$T/MyVectors, epsilon := 0.0, fallback := T.{}) -> float {
    magnitude := numeric_length32(v.component);
    if magnitude <= cast(float64) epsilon {
        v.* = fallback;
    } else {
        for i: 0..v.component.count-1 {
            v.component[i] = cast(float) (cast(float64) v.component[i] / magnitude);
        }
    }
    return cast(float) magnitude;
}
normalize :: (v: $T/MyVectors, epsilon := 0.0, fallback := T.{}) -> T {
    result := v;
    normalize(*result, epsilon, fallback);
    return result;
}
normalize_or_identity :: (using q: *Quaternion) -> float { return normalize(q); }
unit_vector :: (v: Vector2) -> Vector2 { return normalize(v); }
unit_vector :: (v: Vector3) -> Vector3 { return normalize(v); }

min :: inline (v1: Vector2, v2: Vector2) -> Vector2 { return .{x = ifx v1.x < v2.x then v1.x else v2.x, y = ifx v1.y < v2.y then v1.y else v2.y}; }
min :: inline (v1: Vector3, v2: Vector3) -> Vector3 { return .{x = ifx v1.x < v2.x then v1.x else v2.x, y = ifx v1.y < v2.y then v1.y else v2.y, z = ifx v1.z < v2.z then v1.z else v2.z}; }
min :: inline (v1: Vector4, v2: Vector4) -> Vector4 { return .{x = ifx v1.x < v2.x then v1.x else v2.x, y = ifx v1.y < v2.y then v1.y else v2.y, z = ifx v1.z < v2.z then v1.z else v2.z, w = ifx v1.w < v2.w then v1.w else v2.w}; }
max :: inline (v1: Vector2, v2: Vector2) -> Vector2 { return .{x = ifx v1.x > v2.x then v1.x else v2.x, y = ifx v1.y > v2.y then v1.y else v2.y}; }
max :: inline (v1: Vector3, v2: Vector3) -> Vector3 { return .{x = ifx v1.x > v2.x then v1.x else v2.x, y = ifx v1.y > v2.y then v1.y else v2.y, z = ifx v1.z > v2.z then v1.z else v2.z}; }
max :: inline (v1: Vector4, v2: Vector4) -> Vector4 { return .{x = ifx v1.x > v2.x then v1.x else v2.x, y = ifx v1.y > v2.y then v1.y else v2.y, z = ifx v1.z > v2.z then v1.z else v2.z, w = ifx v1.w > v2.w then v1.w else v2.w}; }
abs :: (using v: Vector2) -> Vector2 { return .{x = abs(v.x), y = abs(v.y)}; }
abs :: (using v: Vector3) -> Vector3 { return .{x = abs(v.x), y = abs(v.y), z = abs(v.z)}; }
abs :: (using v: Vector4) -> Vector4 { return .{x = abs(v.x), y = abs(v.y), z = abs(v.z), w = abs(v.w)}; }
multiply :: (v: Vector2, f: float) -> Vector2 { return v*f; }
multiply :: (v: Vector3, f: float) -> Vector3 { return v*f; }
saturate :: (a: Vector2) -> Vector2 { return .{x = vector_saturate_component(a.x), y = vector_saturate_component(a.y)}; }
saturate :: (a: Vector3) -> Vector3 { return .{x = vector_saturate_component(a.x), y = vector_saturate_component(a.y), z = vector_saturate_component(a.z)}; }
saturate :: (a: Vector4) -> Vector4 { return .{x = vector_saturate_component(a.x), y = vector_saturate_component(a.y), z = vector_saturate_component(a.z), w = vector_saturate_component(a.w)}; }

distance :: (a: Vector2, b: Vector2) -> float { return cast(float) numeric_distance32(a.component, b.component); }
distance :: (a: Vector3, b: Vector3) -> float { return cast(float) numeric_distance32(a.component, b.component); }
distance :: (a: Vector4, b: Vector4) -> float { return cast(float) numeric_distance32(a.component, b.component); }
distance_squared :: inline (a: Vector2, b: Vector2) -> float { return length_squared(a-b); }
distance_squared :: inline (a: Vector3, b: Vector3) -> float { return length_squared(a-b); }

// Lerp is affine, does not clamp t, and does not reinterpret signed
// quaternion representatives as equivalent rotations.
lerp :: inline (a: float, b: float, t: float) -> float { return a + (b-a)*t; }
lerp :: inline (a: float64, b: float64, t: float64) -> float64 { return a + (b-a)*t; }
lerp :: (a: $R, b: R, t: float) -> R
#modify { return R == Vector2 || R == Vector3 || R == Vector4 || R == Quaternion; }
{ return a + (b-a)*t; }
lerp :: (a: Vector2, b: Vector2, t: float) -> Vector2 { return .{x = a.x+(b.x-a.x)*t, y = a.y+(b.y-a.y)*t}; }
lerp :: (a: Vector3, b: Vector3, t: float) -> Vector3 { return .{x = a.x+(b.x-a.x)*t, y = a.y+(b.y-a.y)*t, z = a.z+(b.z-a.z)*t}; }
lerp :: (a: Vector4, b: Vector4, t: float) -> Vector4 { return .{x = a.x+(b.x-a.x)*t, y = a.y+(b.y-a.y)*t, z = a.z+(b.z-a.z)*t, w = a.w+(b.w-a.w)*t}; }
lerp :: (a: Quaternion, b: Quaternion, t: float) -> Quaternion { return .{x = a.x+(b.x-a.x)*t, y = a.y+(b.y-a.y)*t, z = a.z+(b.z-a.z)*t, w = a.w+(b.w-a.w)*t}; }

#scope_module;

MyVectors :: Type.[Vector2, Vector3, Vector4, Quaternion];

// Comparisons clamp finite values while NaNs and signed zero pass
// through the same ordered-comparison behavior as Basic's min/max helpers.
vector_saturate_component :: (x: float) -> float {
    if x < 0 return 0;
    if x > 1 return 1;
    return x;
}
