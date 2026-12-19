#scope_export;

operator + :: (a: Quaternion, b: Quaternion) -> Quaternion {
    return .{a.x + b.x, a.y + b.y, a.z + b.z, a.w + b.w};
}

operator - :: (a: Quaternion, b: Quaternion) -> Quaternion {
    return .{a.x - b.x, a.y - b.y, a.z - b.z, a.w - b.w};
}

operator - :: (using a: Quaternion) -> Quaternion {
    return .{-a.x, -a.y, -a.z, -a.w};
}

operator * :: (a: Quaternion, k: float) -> Quaternion #symmetric {
    return .{a.x * k, a.y * k, a.z * k, a.w * k};
}

operator == :: (a: Quaternion, b: Quaternion) -> bool {
    return a.x == b.x && a.y == b.y && a.z == b.z && a.w == b.w;
}

// Hamilton product: m*a applies a first, then m, to column vectors.
operator * :: (m: Quaternion, a: Quaternion) -> Quaternion {
    return .{
        m.w*a.x + m.x*a.w + m.y*a.z - m.z*a.y,
        m.w*a.y - m.x*a.z + m.y*a.w + m.z*a.x,
        m.w*a.z + m.x*a.y - m.y*a.x + m.z*a.w,
        m.w*a.w - m.x*a.x - m.y*a.y - m.z*a.z,
    };
}

conjugate :: (using q: Quaternion) -> Quaternion {
    return .{-q.x, -q.y, -q.z, q.w};
}

set_from_axis_and_angle :: (using q: *Quaternion, v: Vector3, theta: float) {
    axis := normalize(v);
    half := cast(float64) theta * 0.5;
    s, c := fdlibm_sin_cos64(half);
    sine := cast(float) s;
    q.* = .{axis.x * sine, axis.y * sine, axis.z * sine, cast(float) c};
}

set_from_axis_and_angle :: inline (q: *Quaternion, x: float, y: float, z: float, theta: float) {
    set_from_axis_and_angle(q, Vector3.{x, y, z}, theta);
}

get_axis_and_angle :: (using q: Quaternion) -> x: float64, y: float64, z: float64, theta: float64 {
    safe_w := clamp(cast(float64) q.w, -1.0, 1.0);
    half := acos(safe_w);
    sine := sin(half);
    // The public copy's 0.0001 sine threshold and +X completion.
    if abs(sine) < 0.0001 return 1.0, 0.0, 0.0, 2.0 * half;
    return cast(float64) q.x / sine, cast(float64) q.y / sine,
           cast(float64) q.z / sine, 2.0 * half;
}

nlerp :: inline (p0: Quaternion, p1: Quaternion, fraction: float) -> Quaternion {
    result := lerp(p0, p1, fraction);
    normalize_or_identity(*result);
    return result;
}

// Unit inputs are signed S3 representatives, not shortest-path orientations.
slerp :: (start: Quaternion, end: Quaternion, t: float) -> Quaternion {
    if t == 0 return start;
    if t == 1 return end;
    a := normalize(start);
    b := normalize(end);
    ab: float64 = 0; aa: float64 = 0; bb: float64 = 0;
    for i: 0..3 {
        ai := cast(float64) a.component[i];
        bi := cast(float64) b.component[i];
        ab += ai * bi; aa += ai * ai; bb += bi * bi;
    }
    d := clamp(ab / sqrt(aa * bb), -1.0, 1.0);
    if d > 0.9995 return nlerp(start, end, t);

    tangent: Quaternion = .{w = 0};
    // The f32 unit representatives retain rounding drift. Remove the actual
    // projection in f64 so that drift cannot choose a near-antipodal plane.
    for i: 0..3 tangent.component[i] = cast(float)
        (cast(float64) b.component[i] - (ab / aa) * cast(float64) a.component[i]);
    tangent_length := normalize_or_identity(*tangent);
    angle := atan2(cast(float64) tangent_length / sqrt(bb), d);
    if end == -start || tangent_length == 0 {
        // Antipodes use the least-absolute-component coordinate,
        // with ties in x,y,z,w order. No endpoint sign is changed.
        index := 0;
        for i: 1..3 {
            if abs(a.component[i]) < abs(a.component[index]) index = i;
        }
        tangent = .{w = 0};
        projection := cast(float64) a.component[index] / aa;
        for i: 0..3 tangent.component[i] = cast(float)
            ((ifx i == index then 1.0 else 0.0) - projection * cast(float64) a.component[i]);
        normalize_or_identity(*tangent);
        angle = PI64;
    }
    phase := angle * cast(float64) t;
    sine, cosine := fdlibm_sin_cos64(phase);
    result := a * cast(float) cosine + tangent * cast(float) sine;
    normalize_or_identity(*result);
    return result;
}

rotate :: (v: *Vector2, theta: float) {
    v.* = rotate(v.*, theta);
}

rotate :: (v: Vector2, theta: float) -> Vector2 {
    sine, cosine := fdlibm_sin_cos64(cast(float64) theta);
    return .{
        cast(float) (cast(float64) v.x * cosine - cast(float64) v.y * sine),
        cast(float) (cast(float64) v.x * sine + cast(float64) v.y * cosine),
    };
}

rotate :: (v: Vector3, q: Quaternion) -> Vector3 {
    // Unit q: v + 2*w*(q.xyz cross v) + 2*(q.xyz cross (q.xyz cross v)).
    // Widen before doubling: a half-turn can have a finite result even when
    // the doubled cross product does not fit in binary32.
    x := cast(float64) v.x; y := cast(float64) v.y; z := cast(float64) v.z;
    qx := cast(float64) q.x; qy := cast(float64) q.y;
    qz := cast(float64) q.z; qw := cast(float64) q.w;
    tx := 2.0 * (qy*z - qz*y);
    ty := 2.0 * (qz*x - qx*z);
    tz := 2.0 * (qx*y - qy*x);
    return .{
        cast(float) (x + qw*tx + qy*tz - qz*ty),
        cast(float) (y + qw*ty + qz*tx - qx*tz),
        cast(float) (z + qw*tz + qx*ty - qy*tx),
    };
}

rotate :: (v: *Vector3, q: Quaternion) {
    v.* = rotate(v.*, q);
}

set_rotation :: (using m: *$T/interface AnyMatrix3, q: Quaternion) {
    two_xx := 2.0*q.x*q.x; two_yy := 2.0*q.y*q.y; two_zz := 2.0*q.z*q.z;
    xy := 2.0*q.x*q.y; xz := 2.0*q.x*q.z; yz := 2.0*q.y*q.z;
    wx := 2.0*q.w*q.x; wy := 2.0*q.w*q.y; wz := 2.0*q.w*q.z;
    m._11 = 1.0 - two_yy - two_zz; m._12 = xy - wz; m._13 = xz + wy;
    m._21 = xy + wz; m._22 = 1.0 - two_xx - two_zz; m._23 = yz - wx;
    m._31 = xz - wy; m._32 = yz + wx; m._33 = 1.0 - two_xx - two_yy;
}

get_rotation :: (using m: $T/interface AnyMatrix3) -> Quaternion {
    // Named interface fields are sufficient; the caller need not expose coef.
    m11 := cast(float64) m._11; m22 := cast(float64) m._22; m33 := cast(float64) m._33;
    m12 := cast(float64) m._12; m13 := cast(float64) m._13;
    m21 := cast(float64) m._21; m23 := cast(float64) m._23;
    m31 := cast(float64) m._31; m32 := cast(float64) m._32;
    trace := m11 + m22 + m33;
    q: Quaternion;
    if trace > 0 {
        s := sqrt(trace + 1.0);
        q.w = cast(float) (0.5 * s);
        q.x = cast(float) ((m32 - m23) * (0.5 / s));
        q.y = cast(float) ((m13 - m31) * (0.5 / s));
        q.z = cast(float) ((m21 - m12) * (0.5 / s));
    } else if m11 >= m22 && m11 >= m33 {
        s := sqrt(1.0 + m11 - m22 - m33);
        q.x = cast(float) (0.5 * s);
        q.y = cast(float) ((m12 + m21) * (0.5 / s));
        q.z = cast(float) ((m13 + m31) * (0.5 / s));
        q.w = cast(float) ((m32 - m23) * (0.5 / s));
    } else if m22 >= m33 {
        s := sqrt(1.0 + m22 - m11 - m33);
        q.x = cast(float) ((m12 + m21) * (0.5 / s));
        q.y = cast(float) (0.5 * s);
        q.z = cast(float) ((m23 + m32) * (0.5 / s));
        q.w = cast(float) ((m13 - m31) * (0.5 / s));
    } else {
        s := sqrt(1.0 + m33 - m11 - m22);
        q.x = cast(float) ((m13 + m31) * (0.5 / s));
        q.y = cast(float) ((m23 + m32) * (0.5 / s));
        q.z = cast(float) (0.5 * s);
        q.w = cast(float) ((m21 - m12) * (0.5 / s));
    }
    normalize_or_identity(*q);
    return q;
}

make_an_orthonormal_basis :: (x_axis: Vector3) -> (y_axis: Vector3, z_axis: Vector3) {
    return make_an_orthonormal_basis(x_axis, Vector3.{});
}

make_an_orthonormal_basis :: (x_axis: Vector3, approximate_axis: Vector3) -> (y_axis: Vector3, z_axis: Vector3) {
    x := x_axis;
    // Zero direction is +X, with the canonical +Y,+Z completion.
    if normalize(*x) == 0 return Vector3.{0, 1, 0}, Vector3.{0, 0, 1};
    suggested := normalize(approximate_axis);
    y := cross_product(suggested, x);
    if normalize(*y) == 0 {
        // least-aligned coordinate, ties in Z,Y,X order.
        independent := Vector3.{0, 0, 1};
        if abs(x.y) < abs(x.z) independent = .{0, 1, 0};
        if abs(x.x) < abs(x.y) && abs(x.x) < abs(x.z) independent = .{1, 0, 0};
        y = normalize(cross_product(independent, x));
    }
    z := normalize(cross_product(x, y));
    return y, z;
}
