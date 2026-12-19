// Matrices store row-major fields and multiply column vectors.
#scope_export;

Matrix2 :: struct {
    table_hash_key :: (key: Matrix2) -> Matrix2 { canonicalize_hash_zeros(key.floats); return key; }
    _11: float; _12: float;
    _21: float; _22: float;
    #overlay(_11) v: [2]Vector2;
    #overlay(_11) coef: [2][2]float;
    #overlay(_11) floats: [4]float;
    Row_Type :: Vector2;
    Column_Type :: Vector2;
    IsMatrixFromMathModule :: true;
}

Matrix3 :: struct {
    table_hash_key :: (key: Matrix3) -> Matrix3 { canonicalize_hash_zeros(key.floats); return key; }
    _11: float; _12: float; _13: float;
    _21: float; _22: float; _23: float;
    _31: float; _32: float; _33: float;
    #overlay(_11) v: [3]Vector3;
    #overlay(_11) coef: [3][3]float;
    #overlay(_11) floats: [9]float;
    Row_Type :: Vector3;
    Column_Type :: Vector3;
    IsMatrixFromMathModule :: true;
}

Matrix4 :: struct {
    table_hash_key :: (key: Matrix4) -> Matrix4 { canonicalize_hash_zeros(key.floats); return key; }
    _11: float; _12: float; _13: float; _14: float;
    _21: float; _22: float; _23: float; _24: float;
    _31: float; _32: float; _33: float; _34: float;
    _41: float; _42: float; _43: float; _44: float;
    #overlay(_11) mat4x3: Matrix4x3;
    #overlay(_11) v: [4]Vector4;
    #overlay(_11) coef: [4][4]float;
    #overlay(_11) floats: [16]float;
    Row_Type :: Vector4;
    Column_Type :: Vector4;
    IsMatrixFromMathModule :: true;
}

// The omitted fourth row is mathematically (0, 0, 0, 1).
Matrix4x3 :: struct {
    table_hash_key :: (key: Matrix4x3) -> Matrix4x3 { canonicalize_hash_zeros(key.floats); return key; }
    _11: float; _12: float; _13: float; _14: float;
    _21: float; _22: float; _23: float; _24: float;
    _31: float; _32: float; _33: float; _34: float;
    #overlay(_11) v: [3]Vector4;
    #overlay(_11) coef: [3][4]float;
    #overlay(_11) floats: [12]float;
    Row_Type :: Vector4;
    Column_Type :: Vector3;
    IsMatrixFromMathModule :: true;
}

Matrix2_Identity :: Matrix2.{_11=1, _22=1};
Matrix3_Identity :: Matrix3.{_11=1, _22=1, _33=1};
Matrix4_Identity :: Matrix4.{_11=1, _22=1, _33=1, _44=1};
Matrix4x3_Identity :: Matrix4x3.{_11=1, _22=1, _33=1};

AnyMatrix2 :: struct {
    _11: float; _12: float;
    _21: float; _22: float;
}

AnyMatrix3 :: struct {
    _11: float; _12: float; _13: float;
    _21: float; _22: float; _23: float;
    _31: float; _32: float; _33: float;
}

AnyMatrix4x3 :: struct {
    _11: float; _12: float; _13: float; _14: float;
    _21: float; _22: float; _23: float; _24: float;
    _31: float; _32: float; _33: float; _34: float;
}

AnyMatrix :: struct {
    IsMatrixFromMathModule :: true;
}

row :: (m: Matrix4, i: int) -> Vector4 {
    return m.v[i];
}

column :: (m: Matrix4, i: int) -> Vector4 {
    return .{m.coef[0][i], m.coef[1][i], m.coef[2][i], m.coef[3][i]};
}

multiply :: (m: Matrix2, v: Vector2) -> Vector2 {
    return .{m._11*v.x + m._12*v.y,
             m._21*v.x + m._22*v.y};
}

multiply :: (m: $T/interface AnyMatrix3, v: Vector3) -> Vector3 {
    return .{m._11*v.x + m._12*v.y + m._13*v.z,
             m._21*v.x + m._22*v.y + m._23*v.z,
             m._31*v.x + m._32*v.y + m._33*v.z};
}

multiply :: (m: Matrix4, v: Vector4) -> Vector4 {
    return .{m._11*v.x + m._12*v.y + m._13*v.z + m._14*v.w,
             m._21*v.x + m._22*v.y + m._23*v.z + m._24*v.w,
             m._31*v.x + m._32*v.y + m._33*v.z + m._34*v.w,
             m._41*v.x + m._42*v.y + m._43*v.z + m._44*v.w};
}

multiply :: (m: Matrix4x3, v: Vector4) -> Vector3 {
    return .{m._11*v.x + m._12*v.y + m._13*v.z + m._14*v.w,
             m._21*v.x + m._22*v.y + m._23*v.z + m._24*v.w,
             m._31*v.x + m._32*v.y + m._33*v.z + m._34*v.w};
}

transform_point :: (m: $T/interface AnyMatrix4x3, v: Vector3) -> Vector3 {
    return .{m._11*v.x + m._12*v.y + m._13*v.z + m._14,
             m._21*v.x + m._22*v.y + m._23*v.z + m._24,
             m._31*v.x + m._32*v.y + m._33*v.z + m._34};
}

transform_vector :: (m: $T/interface AnyMatrix3, v: Vector3) -> Vector3 {
    return inline multiply(m, v);
}

multiply :: (m: Matrix2, n: Matrix2) -> Matrix2 {
    return inline multiply_matrix_storage(*m, *n, Matrix2);
}

multiply :: (m: Matrix3, n: Matrix3) -> Matrix3 {
    return inline multiply_matrix_storage(*m, *n, Matrix3);
}

multiply :: (m: Matrix4, n: Matrix3) -> Matrix4 {
    return inline multiply_matrix_storage(*m, *n, Matrix4);
}

multiply :: (m: Matrix4, n: Matrix4) -> Matrix4 {
    return inline multiply_matrix_storage(*m, *n, Matrix4);
}

multiply :: (m: Matrix4x3, n: Matrix4x3) -> Matrix4x3 {
    return inline multiply_matrix_storage(*m, *n, Matrix4x3);
}

multiply :: (m: Matrix4, n: Matrix4x3) -> Matrix4 {
    return inline multiply_matrix_storage(*m, *n, Matrix4);
}

multiply :: (m: Matrix4x3, n: Matrix4) -> Matrix4 {
    return inline multiply_matrix_storage(*m, *n, Matrix4);
}

operator * :: (a: Matrix2, b: Matrix2) -> Matrix2 { return inline multiply(a, b); }
operator * :: (a: Matrix3, b: Matrix3) -> Matrix3 { return inline multiply(a, b); }
operator * :: (a: Matrix4, b: Matrix3) -> Matrix4 { return inline multiply(a, b); }
operator * :: (a: Matrix4, b: Matrix4) -> Matrix4 { return inline multiply(a, b); }
operator * :: (a: Matrix4x3, b: Matrix4x3) -> Matrix4x3 { return inline multiply(a, b); }
operator * :: (a: Matrix4, b: Matrix4x3) -> Matrix4 { return inline multiply(a, b); }
operator * :: (a: Matrix4x3, b: Matrix4) -> Matrix4 { return inline multiply(a, b); }

operator * :: (m: Matrix2, v: Vector2) -> Vector2 { return inline multiply(m, v); }
operator * :: (m: Matrix3, v: Vector3) -> Vector3 { return inline multiply(m, v); }
operator * :: (m: Matrix4, v: Vector4) -> Vector4 { return inline multiply(m, v); }
operator * :: (m: Matrix4x3, v: Vector4) -> Vector3 { return inline multiply(m, v); }

operator * :: (a: $T/interface AnyMatrix, t: float) -> T #symmetric {
    result: T = ---;
    for i: 0..a.floats.count-1 result.floats[i] = a.floats[i] * t;
    return result;
}

operator + :: (a: $T/interface AnyMatrix, b: T) -> T {
    result: T = ---;
    for i: 0..a.floats.count-1 result.floats[i] = a.floats[i] + b.floats[i];
    return result;
}

operator - :: (a: $T/interface AnyMatrix, b: T) -> T {
    result: T = ---;
    for i: 0..a.floats.count-1 result.floats[i] = a.floats[i] - b.floats[i];
    return result;
}

operator == :: (a: $T/interface AnyMatrix, b: T) -> bool {
    for i: 0..a.floats.count-1 {
        if a.floats[i] != b.floats[i] return false;
    }
    return true;
}

make_matrix3 :: (m: $T/interface AnyMatrix3) -> Matrix3 {
    return .{m._11, m._12, m._13,
             m._21, m._22, m._23,
             m._31, m._32, m._33};
}

make_matrix4 :: (m: $T/interface AnyMatrix3) -> Matrix4 {
    result := Matrix4_Identity;
    result._11 = m._11; result._12 = m._12; result._13 = m._13;
    result._21 = m._21; result._22 = m._22; result._23 = m._23;
    result._31 = m._31; result._32 = m._32; result._33 = m._33;
    // Structural matrices preserve their optional homogeneous cells
    // without requiring a coef overlay or a particular nominal type.
    #if #run matrix_has_float_field(T, "_14") result._14 = m._14;
    #if #run matrix_has_float_field(T, "_24") result._24 = m._24;
    #if #run matrix_has_float_field(T, "_34") result._34 = m._34;
    #if #run matrix_has_float_field(T, "_41") result._41 = m._41;
    #if #run matrix_has_float_field(T, "_42") result._42 = m._42;
    #if #run matrix_has_float_field(T, "_43") result._43 = m._43;
    #if #run matrix_has_float_field(T, "_44") result._44 = m._44;
    return result;
}

transpose :: (m: Matrix2) -> Matrix2 {
    return .{m._11, m._21, m._12, m._22};
}

transpose :: (m: Matrix3) -> Matrix3 {
    result: Matrix3 = ---;
    for i: 0..2 for j: 0..2 result.coef[i][j] = m.coef[j][i];
    return result;
}

transpose :: (m: Matrix4) -> Matrix4 {
    result: Matrix4 = ---;
    for i: 0..3 for j: 0..3 result.coef[i][j] = m.coef[j][i];
    return result;
}

transpose :: (m: *Matrix3) {
    for i: 0..1 for j: i+1..2 {
        value := m.coef[i][j];
        m.coef[i][j] = m.coef[j][i];
        m.coef[j][i] = value;
    }
}

transpose :: (m: *Matrix4) {
    for i: 0..2 for j: i+1..3 {
        value := m.coef[i][j];
        m.coef[i][j] = m.coef[j][i];
        m.coef[j][i] = value;
    }
}

identity :: (m: *$T/interface AnyMatrix) {
    for i: 0..m.floats.count-1 m.floats[i] = 0;
    for i: 0..m.coef.count-1 {
        if i < m.coef[i].count m.coef[i][i] = 1;
    }
}

identity_of :: ($T: Type) -> T {
    result: T = ---;
    identity(*result);
    return result;
}

make_scale_matrix4 :: (v: Vector3) -> Matrix4 {
    result := Matrix4_Identity;
    result._11 = v.x; result._22 = v.y; result._33 = v.z;
    return result;
}

scale :: (m: $T/interface AnyMatrix3, s: float) -> T {
    result := m;
    scale(*result, s);
    return result;
}

scale :: (m: *$T/interface AnyMatrix3, s: float) {
    scale(m, Vector3.{s, s, s});
}

scale :: (m: $T/interface AnyMatrix3, v: Vector3) -> T {
    result := m;
    scale(*result, v);
    return result;
}

scale :: (m: *$T/interface AnyMatrix3, v: Vector3) {
    // Scale changes only the linear 3x3 block. For non-affine
    // matrices the bottom row is preserved; on affine matrices this matches
    // postcomposition by scale.
    m._11 *= v.x; m._21 *= v.x; m._31 *= v.x;
    m._12 *= v.y; m._22 *= v.y; m._32 *= v.y;
    m._13 *= v.z; m._23 *= v.z; m._33 *= v.z;
}

make_translation_matrix4 :: (v: Vector3) -> Matrix4 {
    result := Matrix4_Identity;
    result._14 = v.x; result._24 = v.y; result._34 = v.z;
    return result;
}

translate :: (using m: Matrix4, t: Vector3) -> Matrix4 {
    result := m;
    translate(*result, t);
    return result;
}

translate :: (using m: *Matrix4, t: Vector3) {
    _14 += _11*t.x + _12*t.y + _13*t.z;
    _24 += _21*t.x + _22*t.y + _23*t.z;
    _34 += _31*t.x + _32*t.y + _33*t.z;
    _44 += _41*t.x + _42*t.y + _43*t.z;
}

rotate :: (m: Matrix3, q: Quaternion) -> Matrix3 {
    return multiply(m, rotation_matrix(Matrix3, q));
}

rotate :: (m: Matrix4, q: Quaternion) -> Matrix4 {
    return multiply(m, rotation_matrix(Matrix3, q));
}

rotation_matrix :: ($T: Type, q: Quaternion) -> T {
    result: T;
    #if #run matrix_has_float_field(T, "_44") result._44 = 1;
    set_rotation(*result, q);
    return result;
}

make_matrix_from_rows :: (xprime: Vector3, yprime: Vector3, zprime: Vector3, $T := Matrix4) -> T {
    result: T;
    result._11 = xprime.x; result._12 = xprime.y; result._13 = xprime.z;
    result._21 = yprime.x; result._22 = yprime.y; result._23 = yprime.z;
    result._31 = zprime.x; result._32 = zprime.y; result._33 = zprime.z;
    #if #run matrix_has_float_field(T, "_44") result._44 = 1;
    return result;
}

make_matrix_from_columns :: (xprime: Vector3, yprime: Vector3, zprime: Vector3, $T := Matrix4) -> T {
    result: T;
    result._11 = xprime.x; result._21 = xprime.y; result._31 = xprime.z;
    result._12 = yprime.x; result._22 = yprime.y; result._32 = yprime.z;
    result._13 = zprime.x; result._23 = zprime.y; result._33 = zprime.z;
    #if #run matrix_has_float_field(T, "_44") result._44 = 1;
    return result;
}

make_look_at_matrix :: (viewpoint: Vector3, look_at: Vector3,
                       reference_up_vector: Vector3, $x_is_forward := true) -> Matrix4 {
    // false selects a right-handed -Z-forward view. The shared basis
    // owner supplies deterministic degenerate completion.
    forward := normalize(look_at - viewpoint, fallback=.{z=1});
    left, up := make_an_orthonormal_basis(forward, reference_up_vector);
    rotation: Matrix4;
    #if x_is_forward {
        rotation = make_matrix_from_rows(forward, left, up);
    } else {
        rotation = make_matrix_from_rows(-left, up, -forward);
    }
    return translate(rotation, -viewpoint);
}

orthographic_projection_matrix :: (left: float, right: float, bottom: float, top: float,
                                   near: float, far: float, depth_range_01:=false) -> Matrix4 {
    // depth_range_01 remaps the default [-1, 1] clip depth to [0, 1].
    result: Matrix4;
    result._11 = 2 / (right - left);
    result._14 = -(right + left) / (right - left);
    result._22 = 2 / (top - bottom);
    result._24 = -(top + bottom) / (top - bottom);
    result._33 = -2 / (far - near);
    result._34 = -(far + near) / (far - near);
    result._44 = 1;
    if depth_range_01 {
        result._33 *= 0.5;
        result._34 = result._34 * 0.5 + 0.5;
    }
    return result;
}

make_projection_matrix :: (fov_vertical: float, aspect_ratio_horizontal_over_vertical: float,
                           z_near: float, z_far: float, x_offset:=0.0, y_offset:=0.0,
                           depth_range_01:=false) -> Matrix4 {
    // right-handed perspective looks along -Z with positive near/far
    // distances and clip-space offsets.
    result: Matrix4;
    cotangent := cast(float) (1 / tan(cast(float64) fov_vertical * 0.5));
    reciprocal_depth := 1 / (z_far - z_near);
    result._11 = cotangent / aspect_ratio_horizontal_over_vertical;
    result._22 = cotangent;
    result._13 = x_offset;
    result._23 = y_offset;
    result._33 = -(z_far + z_near) * reciprocal_depth;
    result._34 = -2 * z_far * z_near * reciprocal_depth;
    result._43 = -1;
    if depth_range_01 {
        result._33 = result._33 * 0.5 - 0.5;
        result._34 *= 0.5;
    }
    return result;
}

make_frustum_matrix :: (l: float, r: float, b: float, t: float, n: float, f: float,
                        depth_range_01:=false) -> Matrix4 {
    // Share the perspective field-of-view constructor's clip convention.
    result: Matrix4;
    result._11 = 2*n / (r - l);
    result._22 = 2*n / (t - b);
    result._13 = (r + l) / (r - l);
    result._23 = (t + b) / (t - b);
    result._33 = -(f + n) / (f - n);
    result._34 = -2*f*n / (f - n);
    result._43 = -1;
    if depth_range_01 {
        result._33 = result._33 * 0.5 - 0.5;
        result._34 *= 0.5;
    }
    return result;
}

lerp :: (a: Matrix3, b: Matrix3, t: float) -> Matrix3 {
    result: Matrix3 = ---;
    for i: 0..8 result.floats[i] = a.floats[i] + (b.floats[i] - a.floats[i])*t;
    return result;
}

#scope_export;

// Retain Matrix2's source-only API and widen every determinant
// calculation before arithmetic; the public determinant remains float32.
determinant :: (a: Matrix2) -> float {
    a11 := cast(float64) a._11;
    a12 := cast(float64) a._12;
    a21 := cast(float64) a._21;
    a22 := cast(float64) a._22;
    return cast(float) (a11*a22 - a12*a21);
}

determinant :: (a: Matrix3) -> float {
    return cast(float) matrix_determinant3_64(matrix3_to_f64(a));
}

determinant :: (a: Matrix4) -> float {
    return cast(float) matrix_determinant4_64(matrix4_to_f64(a));
}

inverse :: (a: Matrix2) -> bool, Matrix2 {
    // Preserve this no-epsilon extension and zero sentinel; certify
    // success only after narrowing and checking both actual-float32 residuals.
    wide := matrix2_to_f64(a);
    det := wide[0][0]*wide[1][1] - wide[0][1]*wide[1][0];
    det_class := numeric_class64(det);
    if det_class == .INFINITY || det_class == .NAN || det == 0.0 {
        return false, Matrix2.{};
    }

    wide_inverse: [2][2]float64;
    wide_inverse[0][0] = wide[1][1] / det;
    wide_inverse[0][1] = -wide[0][1] / det;
    wide_inverse[1][0] = -wide[1][0] / det;
    wide_inverse[1][1] = wide[0][0] / det;
    success, narrow_inverse := matrix_narrow_candidate64(wide_inverse);
    if !success return false, Matrix2.{};

    result: Matrix2 = ---;
    for row: 0..1 for column: 0..1 result.coef[row][column] = narrow_inverse[row][column];
    if !matrix_inverse_candidate_is_certified(a.coef, result.coef) return false, Matrix2.{};
    return true, result;
}

// Matrix3 keeps an absolute determinant threshold and returns the
// original input on failure. A successful result must also pass the shared
// actual-float32 two-sided nonsingularity check.
inverse :: (a: Matrix3, epsilon := 0.001) -> (success: bool, result: Matrix3) {
    wide := matrix3_to_f64(a);
    cofactors := matrix_cofactor3_64(wide);
    det := matrix_determinant3_from_cofactors(wide, cofactors);
    det_class := numeric_class64(det);
    if det_class == .INFINITY || det_class == .NAN || det == 0.0 return false, a;
    if abs(det) < cast(float64) epsilon return false, a;

    wide_inverse: [3][3]float64 = ---;
    for row: 0..2 for column: 0..2 {
        wide_inverse[row][column] = cofactors[column][row] / det;
    }
    success, narrow_inverse := matrix_narrow_candidate64(wide_inverse);
    if !success return false, a;

    result: Matrix3 = ---;
    for row: 0..2 for column: 0..2 result.coef[row][column] = narrow_inverse[row][column];
    if !matrix_inverse_candidate_is_certified(a.coef, result.coef) return false, a;
    return true, result;
}

// Failure returns identity; success requires the two-sided
// actual-float32 residual guard rather than a partial elimination result.
inverse :: (m: Matrix4) -> (success: bool, result: Matrix4) {
    return matrix4_inverse_candidate(m);
}

inverse_gaussian_elimination :: (m: Matrix4) -> (success: bool, result: Matrix4) {
    return matrix4_inverse_candidate(m);
}

// Epsilon is an absolute determinant threshold; failure returns
// identity, while success requires certification after narrowing to float32.
inverse_lengyel :: (m: Matrix4, epsilon := 0.0001) -> (success: bool, result: Matrix4) {
    wide := matrix4_to_f64(m);
    cofactors := matrix_cofactor4_64(wide);
    det := matrix_determinant4_from_cofactors(wide, cofactors);
    det_class := numeric_class64(det);
    if det_class == .INFINITY || det_class == .NAN || det == 0.0 {
        return false, Matrix4_Identity;
    }
    if abs(det) < cast(float64) epsilon return false, Matrix4_Identity;

    wide_inverse: [4][4]float64 = ---;
    for row: 0..3 for column: 0..3 {
        wide_inverse[row][column] = cofactors[column][row] / det;
    }
    success, narrow_inverse := matrix_narrow_candidate64(wide_inverse);
    if !success return false, Matrix4_Identity;

    result: Matrix4 = ---;
    for row: 0..3 for column: 0..3 result.coef[row][column] = narrow_inverse[row][column];
    if !matrix_inverse_candidate_is_certified(m.coef, result.coef) {
        return false, Matrix4_Identity;
    }
    return true, result;
}

adjoint_transpose :: (m: Matrix3) -> Matrix3 {
    cofactors := matrix_cofactor3_64(matrix3_to_f64(m));
    result: Matrix3 = ---;
    for row: 0..2 for column: 0..2 {
        result.coef[row][column] = cast(float) cofactors[row][column];
    }
    return result;
}

adjugate_lengyel :: (m: Matrix4) -> Matrix4 {
    cofactors := matrix_cofactor4_64(matrix4_to_f64(m));
    result: Matrix4 = ---;
    for row: 0..3 for column: 0..3 {
        result.coef[row][column] = cast(float) cofactors[column][row];
    }
    return result;
}

adjugate :: adjugate_lengyel;

isometry_inverse :: (m: Matrix4) -> Matrix4 {
    // Callers supply an orthogonal affine transform; reflections are valid.
    result := Matrix4_Identity;
    for row: 0..2 for column: 0..2 {
        result.coef[row][column] = m.coef[column][row];
    }
    inverse_translation_x: float64 =
        cast(float64) m._11*cast(float64) m._14
        + cast(float64) m._21*cast(float64) m._24
        + cast(float64) m._31*cast(float64) m._34;
    inverse_translation_y: float64 =
        cast(float64) m._12*cast(float64) m._14
        + cast(float64) m._22*cast(float64) m._24
        + cast(float64) m._32*cast(float64) m._34;
    inverse_translation_z: float64 =
        cast(float64) m._13*cast(float64) m._14
        + cast(float64) m._23*cast(float64) m._24
        + cast(float64) m._33*cast(float64) m._34;
    result._14 = cast(float) (-inverse_translation_x);
    result._24 = cast(float) (-inverse_translation_y);
    result._34 = cast(float) (-inverse_translation_z);
    return result;
}

mat_norm :: (M: Matrix3, tpose: bool) -> float {
    wide := matrix3_to_f64(M);
    return cast(float) matrix_norm64(wide, tpose);
}

norm_inf :: #bake_arguments mat_norm(tpose=false);
norm_one :: #bake_arguments mat_norm(tpose=true);

make_reflector :: (v: Vector3) -> (u: Vector3) {
    // The zero input returns zero and nonfinite input returns NaNs.
    x_class := numeric_class32(v.x);
    y_class := numeric_class32(v.y);
    z_class := numeric_class32(v.z);
    if x_class == .NAN || x_class == .INFINITY
        || y_class == .NAN || y_class == .INFINITY
        || z_class == .NAN || z_class == .INFINITY {
        nan := NUMERIC_QNAN32;
        return .{nan, nan, nan};
    }

    if x_class == .ZERO && y_class == .ZERO && z_class == .ZERO return .{};

    magnitude := numeric_length32(v.component);
    sigma: float64 = 1.0;
    if v.z < 0.0 sigma = -1.0;
    w: [3]float64;
    w[0] = cast(float64) v.x;
    w[1] = cast(float64) v.y;
    w[2] = cast(float64) v.z + sigma*magnitude;
    direction := numeric_unit64(w);
    scale := numeric_sqrt64(2.0);
    return .{
        cast(float) (scale*direction[0]),
        cast(float) (scale*direction[1]),
        cast(float) (scale*direction[2]),
    };
}

reflect_cols :: (M: *Matrix3, u: Vector3) {
    for column: 0..2 {
        x := cast(float64) M.coef[0][column];
        y := cast(float64) M.coef[1][column];
        z := cast(float64) M.coef[2][column];
        ux := cast(float64) u.x;
        uy := cast(float64) u.y;
        uz := cast(float64) u.z;
        projection := ux*x + uy*y + uz*z;
        M.coef[0][column] = cast(float) (x - ux*projection);
        M.coef[1][column] = cast(float) (y - uy*projection);
        M.coef[2][column] = cast(float) (z - uz*projection);
    }
}

reflect_rows :: (M: *Matrix3, u: Vector3) {
    for row: 0..2 {
        x := cast(float64) M.coef[row][0];
        y := cast(float64) M.coef[row][1];
        z := cast(float64) M.coef[row][2];
        ux := cast(float64) u.x;
        uy := cast(float64) u.y;
        uz := cast(float64) u.z;
        projection := x*ux + y*uy + z*uz;
        M.coef[row][0] = cast(float) (x - projection*ux);
        M.coef[row][1] = cast(float) (y - projection*uy);
        M.coef[row][2] = cast(float) (z - projection*uz);
    }
}

#scope_module;

matrix_inverse64 :: (a: [$N][N]float64) -> (success: bool, result: [N][N]float64)
#modify { return N == 3 || N == 4; }
{
    // first-maximum partial pivoting rejects exact zero pivots only.
    result: [N][N]float64;
    augmented: [N][2*N]float64;

    for row: 0..N-1 {
        for column: 0..N-1 {
            value := a[row][column];
            value_class := numeric_class64(value);
            if value_class == .INFINITY || value_class == .NAN return false, result;
            augmented[row][column] = value;
        }
        augmented[row][N + row] = 1.0;
    }

    for pivot_column: 0..N-1 {
        pivot_row := pivot_column;
        largest: float64 = 0.0;
        for row: pivot_column..N-1 {
            magnitude := abs(augmented[row][pivot_column]);
            if magnitude > largest {
                largest = magnitude;
                pivot_row = row;
            }
        }
        if largest == 0.0 return false, result;
        if numeric_class64(largest) == .INFINITY return false, result;

        if pivot_row != pivot_column {
            for column: 0..2*N-1 {
                saved := augmented[pivot_column][column];
                augmented[pivot_column][column] = augmented[pivot_row][column];
                augmented[pivot_row][column] = saved;
            }
        }

        pivot := augmented[pivot_column][pivot_column];
        pivot_class := numeric_class64(pivot);
        if pivot == 0.0 || pivot_class == .INFINITY || pivot_class == .NAN {
            return false, result;
        }
        for column: 0..2*N-1 {
            value := augmented[pivot_column][column] / pivot;
            value_class := numeric_class64(value);
            if value_class == .INFINITY || value_class == .NAN return false, result;
            augmented[pivot_column][column] = value;
        }

        for row: 0..N-1 {
            if row == pivot_column continue;
            multiplier := augmented[row][pivot_column];
            multiplier_class := numeric_class64(multiplier);
            if multiplier_class == .INFINITY || multiplier_class == .NAN return false, result;
            for column: 0..2*N-1 {
                value := augmented[row][column]
                    - multiplier*augmented[pivot_column][column];
                value_class := numeric_class64(value);
                if value_class == .INFINITY || value_class == .NAN return false, result;
                augmented[row][column] = value;
            }
            augmented[row][pivot_column] = 0.0;
        }
    }

    for row: 0..N-1 for column: 0..N-1 {
        value := augmented[row][N + column];
        value_class := numeric_class64(value);
        if value_class == .INFINITY || value_class == .NAN return false, result;
        result[row][column] = value;
    }
    return true, result;
}

matrix_norm64 :: (M: [3][3]float64, tpose: bool) -> float64 {
    // NaN takes precedence over infinity in the public norm result.
    has_nan := false;
    has_infinity := false;
    for row: 0..2 for column: 0..2 {
        value_class := numeric_class64(M[row][column]);
        if value_class == .NAN has_nan = true;
        if value_class == .INFINITY has_infinity = true;
    }
    if has_nan return NUMERIC_QNAN64;
    if has_infinity return FLOAT64_INFINITY;

    largest: float64 = 0.0;
    for outer: 0..2 {
        sum: float64 = 0.0;
        for inner: 0..2 {
            value := ifx tpose then M[inner][outer] else M[outer][inner];
            if value < 0.0 value = -value;
            sum += value;
        }
        if sum > largest largest = sum;
    }
    return largest;
}

#scope_file;

matrix2_to_f64 :: (m: Matrix2) -> [2][2]float64 {
    result: [2][2]float64 = ---;
    for row: 0..1 for column: 0..1 result[row][column] = cast(float64) m.coef[row][column];
    return result;
}

matrix3_to_f64 :: (m: Matrix3) -> [3][3]float64 {
    result: [3][3]float64 = ---;
    for row: 0..2 for column: 0..2 result[row][column] = cast(float64) m.coef[row][column];
    return result;
}

matrix4_to_f64 :: (m: Matrix4) -> [4][4]float64 {
    result: [4][4]float64 = ---;
    for row: 0..3 for column: 0..3 result[row][column] = cast(float64) m.coef[row][column];
    return result;
}

matrix_cofactor3_64 :: (a: [3][3]float64) -> [3][3]float64 {
    result: [3][3]float64 = ---;
    result[0][0] = a[1][1]*a[2][2] - a[1][2]*a[2][1];
    result[0][1] = a[1][2]*a[2][0] - a[1][0]*a[2][2];
    result[0][2] = a[1][0]*a[2][1] - a[1][1]*a[2][0];
    result[1][0] = a[0][2]*a[2][1] - a[0][1]*a[2][2];
    result[1][1] = a[0][0]*a[2][2] - a[0][2]*a[2][0];
    result[1][2] = a[0][1]*a[2][0] - a[0][0]*a[2][1];
    result[2][0] = a[0][1]*a[1][2] - a[0][2]*a[1][1];
    result[2][1] = a[0][2]*a[1][0] - a[0][0]*a[1][2];
    result[2][2] = a[0][0]*a[1][1] - a[0][1]*a[1][0];
    return result;
}

matrix_determinant3_from_cofactors :: (a: [3][3]float64, cofactors: [3][3]float64) -> float64 {
    return a[0][0]*cofactors[0][0]
         + a[0][1]*cofactors[0][1]
         + a[0][2]*cofactors[0][2];
}

matrix_determinant3_64 :: (a: [3][3]float64) -> float64 {
    return matrix_determinant3_from_cofactors(a, matrix_cofactor3_64(a));
}

matrix_minor4_64 :: (a: [4][4]float64, skipped_row: int, skipped_column: int) -> [3][3]float64 {
    result: [3][3]float64 = ---;
    result_row := 0;
    for row: 0..3 {
        if row == skipped_row continue;
        result_column := 0;
        for column: 0..3 {
            if column == skipped_column continue;
            result[result_row][result_column] = a[row][column];
            result_column += 1;
        }
        result_row += 1;
    }
    return result;
}

matrix_cofactor4_64 :: (a: [4][4]float64) -> [4][4]float64 {
    result: [4][4]float64 = ---;
    for row: 0..3 for column: 0..3 {
        minor := matrix_minor4_64(a, row, column);
        cofactor := matrix_determinant3_64(minor);
        if (row + column) % 2 != 0 cofactor = -cofactor;
        result[row][column] = cofactor;
    }
    return result;
}

matrix_determinant4_from_cofactors :: (a: [4][4]float64, cofactors: [4][4]float64) -> float64 {
    determinant: float64 = 0.0;
    for column: 0..3 determinant += a[0][column]*cofactors[0][column];
    return determinant;
}

matrix_determinant4_64 :: (a: [4][4]float64) -> float64 {
    return matrix_determinant4_from_cofactors(a, matrix_cofactor4_64(a));
}

matrix_narrow_candidate64 :: (wide: [$N][N]float64) -> (success: bool, result: [N][N]float)
#modify { return N == 2 || N == 3 || N == 4; }
{
    result: [N][N]float;
    narrowed: [N][N]float = ---;

    for row: 0..N-1 for column: 0..N-1 {
        value := wide[row][column];
        value_class := numeric_class64(value);
        if value_class == .INFINITY || value_class == .NAN {
            return false, result;
        }
        // Just beyond FLOAT32_MAX, rounding can still produce a finite coefficient.
        // Reject overflow based on the actual narrowed value.
        value32 := cast(float) value;
        value32_class := numeric_class32(value32);
        if value32_class == .INFINITY || value32_class == .NAN return false, result;
        narrowed[row][column] = value32;
    }
    return true, narrowed;
}

matrix_inverse_residual_max64 :: (a: [$N][N]float, b: [N][N]float, reverse: bool) -> float64
#modify { return N == 2 || N == 3 || N == 4; }
{
    largest_row: float64 = 0.0;
    rounding_factor: float64 = cast(float64) (2*N) / 9007199254740992.0;

    for row: 0..N-1 {
        row_bound: float64 = 0.0;
        for column: 0..N-1 {
            diagonal: float64 = 0.0;
            if row == column diagonal = 1.0;
            residual: float64 = diagonal;
            magnitude_bound: float64 = diagonal;

            for inner: 0..N-1 {
                left: float;
                right: float;
                if reverse {
                    left = b[row][inner];
                    right = a[inner][column];
                } else {
                    left = a[row][inner];
                    right = b[inner][column];
                }
                left64 := cast(float64) left;
                right64 := cast(float64) right;
                left_class := numeric_class64(left64);
                right_class := numeric_class64(right64);
                if left_class == .INFINITY || left_class == .NAN
                    || right_class == .INFINITY || right_class == .NAN {
                    return FLOAT64_INFINITY;
                }

                product := left64*right64;
                product_class := numeric_class64(product);
                if product_class == .INFINITY || product_class == .NAN return FLOAT64_INFINITY;
                residual -= product;
                residual_class := numeric_class64(residual);
                if residual_class == .INFINITY || residual_class == .NAN return FLOAT64_INFINITY;

                magnitude_bound = numeric_add_up64(magnitude_bound, abs(product));
                magnitude_class := numeric_class64(magnitude_bound);
                if magnitude_class == .INFINITY || magnitude_class == .NAN return FLOAT64_INFINITY;
            }

            entry_error := numeric_mul_up64(magnitude_bound, rounding_factor);
            error_class := numeric_class64(entry_error);
            if error_class == .INFINITY || error_class == .NAN return FLOAT64_INFINITY;
            entry_bound := numeric_add_up64(abs(residual), entry_error);
            entry_class := numeric_class64(entry_bound);
            if entry_class == .INFINITY || entry_class == .NAN return FLOAT64_INFINITY;

            row_bound = numeric_add_up64(row_bound, entry_bound);
            row_class := numeric_class64(row_bound);
            if row_class == .INFINITY || row_class == .NAN return FLOAT64_INFINITY;
        }
        if row_bound > largest_row largest_row = row_bound;
    }
    return largest_row;
}

matrix_inverse_candidate_is_certified :: (a: [$N][N]float, b: [N][N]float) -> bool
#modify { return N == 2 || N == 3 || N == 4; }
{
    left_bound := matrix_inverse_residual_max64(a, b, false);
    right_bound := matrix_inverse_residual_max64(a, b, true);
    left_class := numeric_class64(left_bound);
    right_class := numeric_class64(right_bound);
    if left_class == .INFINITY || left_class == .NAN
        || right_class == .INFINITY || right_class == .NAN {
        return false;
    }
    return left_bound < 1.0 && right_bound < 1.0;
}

matrix4_inverse_candidate :: (m: Matrix4) -> (success: bool, result: Matrix4) {
    input := matrix4_to_f64(m);
    inverse_success, wide_inverse := matrix_inverse64(input);
    if !inverse_success return false, Matrix4_Identity;

    narrow_success, narrow_inverse := matrix_narrow_candidate64(wide_inverse);
    if !narrow_success return false, Matrix4_Identity;

    result: Matrix4 = ---;
    for row: 0..3 for column: 0..3 result.coef[row][column] = narrow_inverse[row][column];
    if !matrix_inverse_candidate_is_certified(m.coef, result.coef) {
        return false, Matrix4_Identity;
    }
    return true, result;
}

matrix_has_float_field :: ($T: Type, name: string) -> bool {
    type_info_value := type_info(T);
    if type_info_value.type != .STRUCT return false;
    info := cast(*Type_Info_Struct) type_info_value;
    for info.members {
        if it.name == name && it.type == type_info(float) && !(it.flags & .CONSTANT) return true;
    }
    return false;
}

// Embedded Matrix3 and affine Matrix4x3 operands supply identity
// outside their storage.
matrix_storage_element :: inline (m: *$T, row: int, column: int) -> float {
    if row < m.coef.count && column < m.coef[0].count return m.coef[row][column];
    return ifx row == column then 1.0 else 0.0;
}

multiply_matrix_storage :: inline (m: *$M, n: *$N, $R: Type) -> R {
    result: R = ---;
    for i: 0..result.coef.count-1 for j: 0..result.coef[0].count-1 {
        value: float = 0;
        for k: 0..result.coef[0].count-1 {
            value += inline matrix_storage_element(m, i, k) * inline matrix_storage_element(n, k, j);
        }
        result.coef[i][j] = value;
    }
    return result;
}
