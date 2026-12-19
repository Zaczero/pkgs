#scope_export;
Basic :: #import "Basic";

using,only(clamp, S8_MIN, S8_MAX, U8_MAX, S16_MIN, S16_MAX, U16_MAX,
           S32_MIN, S32_MAX, U32_MAX, S64_MIN, S64_MAX, U64_MAX,
           FLOAT32_MIN, FLOAT32_MAX, FLOAT64_MIN, FLOAT64_MAX) Basic;

#load "numeric_core.jai";
#load "cephes.jai";
#load "vectors.jai";
#load "quaternion.jai";
#load "print.jai";

PI :: cast(float32) 3.1415927;
PI64 :: 3.141592653589793;
TAU :: cast(float32) 6.283185;
TAU64 :: 6.28318530717958648;

Vector2 :: struct {
    table_hash_key :: (key: Vector2) -> Vector2 { canonicalize_hash_zeros(key.component); return key; }
    x: float; y: float;
    #overlay(x) component: [2]float = ---;
}
Vector3 :: struct {
    table_hash_key :: (key: Vector3) -> Vector3 { canonicalize_hash_zeros(key.component); return key; }
    x: float; y: float; z: float;
    #overlay(x) xy: Vector2 = ---;
    #overlay(y) yz: Vector2 = ---;
    #overlay(x) component: [3]float = ---;
    #overlay(x) forward: float = ---;
    #overlay(y) left: float = ---;
    #overlay(z) up: float = ---;
}
Vector4 :: struct {
    table_hash_key :: (key: Vector4) -> Vector4 { canonicalize_hash_zeros(key.component); return key; }
    x: float; y: float; z: float; w: float;
    #overlay(x) xy: Vector2 = ---;
    #overlay(y) yz: Vector2 = ---;
    #overlay(z) zw: Vector2 = ---;
    #overlay(x) xyz: Vector3 = ---;
    #overlay(y) yzw: Vector3 = ---;
    #overlay(x) component: [4]float = ---;
    #overlay(x) forward: float = ---;
    #overlay(y) left: float = ---;
    #overlay(z) up: float = ---;
}
Plane3 :: struct {
    a: float; b: float; c: float; d: float;
    #overlay(a) #as vector4: Vector4;
    #overlay(a) normal: Vector3;
}
Quaternion :: struct {
    table_hash_key :: (key: Quaternion) -> Quaternion { canonicalize_hash_zeros(key.component); return key; }
    x: float; y: float; z: float;
    w := 1.0;
    #overlay(x) component: [4]float = ---;
    #overlay(x) xyz: Vector3 = ---;
}

#load "matrix.jai";
#load "polar.jai";

// Plane operations use dot(normal, point) + d = 0. Normal extraction
// and normalization use +Z for zero normals; degenerate point triples yield zero.
make_plane :: (a: float, b: float, c: float, d: float) -> Plane3 {
    return .{a = a, b = b, c = c, d = d};
}

make_plane :: (v: Vector3, d: float) -> Plane3 {
    return make_plane(v.x, v.y, v.z, d);
}

make_plane :: (v: Vector3, x: Vector3) -> Plane3 {
    return plane_from_point_and_normal(x, v);
}

plane_from_point_and_normal :: (point: Vector3, normal: Vector3) -> Plane3 {
    return make_plane(normal, -dot_product(point, normal));
}

make_plane :: (v: Vector4) -> Plane3 {
    return make_plane(v.x, v.y, v.z, v.w);
}

get_normal :: (p: Plane3) -> Vector3 {
    return normalize(p.normal, fallback = Vector3.{z = 1});
}

normalize :: (using p: Plane3) -> Plane3 {
    magnitude := numeric_length32(p.normal.component);
    if magnitude == 0 return .{c = 1};
    return make_plane(cast(float) (p.a / magnitude), cast(float) (p.b / magnitude),
                      cast(float) (p.c / magnitude), cast(float) (p.d / magnitude));
}

normalized_plane_from_points :: (p0: Vector3, p1: Vector3, p2: Vector3) -> Plane3 {
    normal := unit_vector(cross_product(p1 - p0, p2 - p0));
    return plane_from_point_and_normal(p0, normal);
}

plane_dot :: (plane: Plane3, v: Vector3) -> float #symmetric {
    return dot_product(plane.normal, v) + plane.d;
}

operator - :: (p: Plane3) -> Plane3 {
    return make_plane(-p.a, -p.b, -p.c, -p.d);
}

FLOAT16_MAX : float : 65504.0;
FLOAT32_INFINITY :: 0h7F800000;
FLOAT64_INFINITY :: 0h7FF00000_00000000;
FLOAT32_NAN :: 0h7FBFFFFF;
FLOAT64_NAN :: 0h7FF7FFFF_FFFFFFFF;

clamp_s :: (value: $T, low: T, high: T) -> T {
    return clamp(value, low, high);
}

// Sign of a scalar: -1, 0, or +1.
sign :: (value: int) -> int {
    if value < 0 return -1;
    if value > 0 return 1;
    return 0;
}

sign :: (value: float) -> float {
    if value < 0 return -1.0;
    if value > 0 return 1.0;
    return 0.0;
}

sign :: (value: float64) -> float64 {
    if value < 0 return -1.0;
    if value > 0 return 1.0;
    return 0.0;
}

#scope_module;
canonicalize_hash_zeros :: (components: []float) {
    for * components if it.* == 0 it.* = 0;
}

struct_hash_mode :: (key: *Vector2) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Vector3) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Vector4) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Quaternion) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Matrix2) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Matrix3) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Matrix4) -> Basic.Table_Hash_Mode { return .PROJECT; }
struct_hash_mode :: (key: *Matrix4x3) -> Basic.Table_Hash_Mode { return .PROJECT; }
#poke_name Basic struct_hash_mode;
