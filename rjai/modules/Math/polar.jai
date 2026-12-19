#scope_file;

// Validate candidate factors in float64 and again after narrowing for output.
Basic :: #import "Basic";

POLAR_WORK_TOL64 : float64 : 2.3283064365386963e-10;
POLAR_JACOBI_STOP64 : float64 : 1.4551915228366852e-11;
POLAR_NEWTON_STEP64 : float64 : 0.000001;
POLAR_OUTPUT_TOL64 : float64 : 0.000005;

Polar_Candidate_Status :: enum {
    VALIDATION_FAILED;
    NARROWED_OUTPUT_FAILED;
    FACTOR_UNREPRESENTABLE;
    ACCEPTED;
}

polar_abs64 :: (value: float64) -> float64 {
    if value == 0.0 return 0.0;
    if value < 0.0 return -value;
    return value;
}

polar_is_finite64 :: (value: float64) -> bool {
    class := numeric_class64(value);
    return class != .INFINITY && class != .NAN;
}

polar_is_finite32 :: (value: float) -> bool {
    class := numeric_class32(value);
    return class != .INFINITY && class != .NAN;
}

polar_pair_finite64 :: (values: [2][2]float64) -> bool {
    for i: 0..1 for j: 0..1 if !polar_is_finite64(values[i][j]) return false;
    return true;
}

polar_matrix3_finite :: (values: [3][3]float64) -> bool {
    for i: 0..2 for j: 0..2 {
        if !polar_is_finite64(values[i][j]) return false;
    }
    return true;
}

polar_matrix3_identity64 :: () -> [3][3]float64 {
    result: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 result[i][j] = ifx i == j then 1.0 else 0.0;
    return result;
}

polar_dot2_64 :: (a: [2]float64, b: [2]float64) -> float64 {
    first := a[0] * b[0];
    second := a[1] * b[1];
    return first + second;
}

polar_dot3_64 :: (a: [3]float64, b: [3]float64) -> float64 {
    first := a[0] * b[0];
    second := a[1] * b[1];
    third := a[2] * b[2];
    partial := first + second;
    return partial + third;
}

polar_transpose64 :: (matrix: [3][3]float64) -> [3][3]float64 {
    result: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 result[i][j] = matrix[j][i];
    return result;
}

polar_multiply64 :: (left: [3][3]float64, right: [3][3]float64) -> [3][3]float64 {
    result: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 {
        column: [3]float64 = .{right[0][j], right[1][j], right[2][j]};
        row: [3]float64 = .{left[i][0], left[i][1], left[i][2]};
        result[i][j] = polar_dot3_64(row, column);
    }
    return result;
}

polar_determinant64 :: (matrix: [3][3]float64) -> float64 {
    minor0 := matrix[1][1] * matrix[2][2] - matrix[1][2] * matrix[2][1];
    minor1 := matrix[1][0] * matrix[2][2] - matrix[1][2] * matrix[2][0];
    minor2 := matrix[1][0] * matrix[2][1] - matrix[1][1] * matrix[2][0];
    term0 := matrix[0][0] * minor0;
    term1 := matrix[0][1] * minor1;
    term2 := matrix[0][2] * minor2;
    partial := term0 - term1;
    return partial + term2;
}

polar_nonnegative_add_down64 :: (a: float64, b: float64) -> float64 {
    result := numeric_add_down64(a, b);
    if result < 0.0 return 0.0;
    return result;
}

polar_nonnegative_mul_down64 :: (a: float64, b: float64) -> float64 {
    result := numeric_mul_down64(a, b);
    if result < 0.0 return 0.0;
    return result;
}

polar_matrix_norm_inf_lower64 :: (matrix: [3][3]float64) -> float64 {
    result: float64 = 0.0;
    for i: 0..2 {
        row: float64 = 0.0;
        for j: 0..2 {
            row = polar_nonnegative_add_down64(row, polar_abs64(matrix[i][j]));
        }
        if row > result result = row;
    }
    return result;
}

polar_row_product_bounds64 :: (left: [3][3]float64, right: [3][3]float64,
                               row: int, column: int)
    -> (success: bool, lower: float64, upper: float64) {
    a: [3]float64 = .{left[row][0], left[row][1], left[row][2]};
    b: [3]float64 = .{right[0][column], right[1][column], right[2][column]};
    lower, upper := numeric_dot_bounds64(a, b);
    if !polar_is_finite64(lower) || !polar_is_finite64(upper) return false, 0.0, 0.0;
    return true, lower, upper;
}

polar_reconstruction_upper64 :: (original: [3][3]float64,
                                 q: [3][3]float64, s: [3][3]float64)
    -> (success: bool, upper: float64) {
    residuals: [9]float64 = ---;
    index := 0;
    for i: 0..2 for j: 0..2 {
        success, product_lower, product_upper := polar_row_product_bounds64(q, s, i, j);
        if !success return false, 0.0;
        lower := numeric_add_down64(original[i][j], -product_upper);
        upper := numeric_add_up64(original[i][j], -product_lower);
        if !polar_is_finite64(lower) || !polar_is_finite64(upper) return false, 0.0;
        residuals[index] = polar_abs64(lower);
        if polar_abs64(upper) > residuals[index] residuals[index] = polar_abs64(upper);
        index += 1;
    }
    _, upper := numeric_norm_bounds64(residuals);
    if !polar_is_finite64(upper) return false, 0.0;
    return true, upper;
}

polar_orthogonality_upper64 :: (q: [3][3]float64) -> (success: bool, upper: float64) {
    row_bounds: [3]float64 = ---;
    for i: 0..2 {
        row_bounds[i] = 0.0;
        for j: 0..2 {
            column_i: [3]float64 = .{q[0][i], q[1][i], q[2][i]};
            column_j: [3]float64 = .{q[0][j], q[1][j], q[2][j]};
            lower, upper := numeric_dot_bounds64(column_i, column_j);
            expected: float64 = ifx i == j then 1.0 else 0.0;
            residual_lower := numeric_add_down64(expected, -upper);
            residual_upper := numeric_add_up64(expected, -lower);
            if !polar_is_finite64(residual_lower) || !polar_is_finite64(residual_upper) {
                return false, 0.0;
            }
            residual_bound := polar_abs64(residual_lower);
            if polar_abs64(residual_upper) > residual_bound {
                residual_bound = polar_abs64(residual_upper);
            }
            row_bounds[i] = numeric_add_up64(row_bounds[i], residual_bound);
            if !polar_is_finite64(row_bounds[i]) return false, 0.0;
        }
    }
    upper := row_bounds[0];
    if row_bounds[1] > upper upper = row_bounds[1];
    if row_bounds[2] > upper upper = row_bounds[2];
    return true, upper;
}

polar_raw_symmetry_upper64 :: (matrix: [3][3]float64)
    -> (success: bool, upper: float64) {
    residuals: [9]float64 = ---;
    index := 0;
    for i: 0..2 for j: 0..2 {
        lower := numeric_add_down64(matrix[i][j], -matrix[j][i]);
        upper := numeric_add_up64(matrix[i][j], -matrix[j][i]);
        if !polar_is_finite64(lower) || !polar_is_finite64(upper) return false, 0.0;
        residuals[index] = polar_abs64(lower);
        if polar_abs64(upper) > residuals[index] residuals[index] = polar_abs64(upper);
        index += 1;
    }
    _, upper := numeric_norm_bounds64(residuals);
    if !polar_is_finite64(upper) return false, 0.0;
    return true, upper;
}

polar_exact_symmetric64 :: (matrix: [3][3]float64) -> bool {
    for i: 0..2 for j: i+1..2 {
        if numeric_bits64(matrix[i][j]) != numeric_bits64(matrix[j][i]) return false;
    }
    return true;
}

polar_exact_symmetric32 :: (matrix: Matrix3) -> bool {
    for i: 0..2 for j: i+1..2 {
        if numeric_bits32(matrix.coef[i][j]) != numeric_bits32(matrix.coef[j][i]) return false;
    }
    return true;
}

polar_cholesky_residual_upper64 :: (h: [3][3]float64, delta: float64,
                                    l: [3][3]float64)
    -> (success: bool, upper: float64) {
    lower: [3][3]float64 = ---;
    upper: [3][3]float64 = ---;
    for i: 0..2 for j: i..2 {
        if i == j {
            lower[i][j] = numeric_add_down64(h[i][j], delta);
            upper[i][j] = numeric_add_up64(h[i][j], delta);
        } else {
            lower[i][j] = h[i][j];
            upper[i][j] = h[i][j];
        }
        if !polar_is_finite64(lower[i][j]) || !polar_is_finite64(upper[i][j]) {
            return false, 0.0;
        }
        for k: 0..2 {
            product_lower := numeric_mul_down64(l[i][k], l[j][k]);
            product_upper := numeric_mul_up64(l[i][k], l[j][k]);
            if !polar_is_finite64(product_lower) || !polar_is_finite64(product_upper) {
                return false, 0.0;
            }
            lower[i][j] = numeric_add_down64(lower[i][j], -product_upper);
            upper[i][j] = numeric_add_up64(upper[i][j], -product_lower);
            if !polar_is_finite64(lower[i][j]) || !polar_is_finite64(upper[i][j]) {
                return false, 0.0;
            }
        }
        lower[j][i] = lower[i][j];
        upper[j][i] = upper[i][j];
    }

    row_bounds: [3]float64 = .{0.0, 0.0, 0.0};
    for i: 0..2 for j: 0..2 {
        bound := polar_abs64(lower[i][j]);
        if polar_abs64(upper[i][j]) > bound bound = polar_abs64(upper[i][j]);
        row_bounds[i] = numeric_add_up64(row_bounds[i], bound);
        if !polar_is_finite64(row_bounds[i]) return false, 0.0;
    }
    residual_upper := row_bounds[0];
    if row_bounds[1] > residual_upper residual_upper = row_bounds[1];
    if row_bounds[2] > residual_upper residual_upper = row_bounds[2];
    return true, residual_upper;
}

polar_cholesky_with_shift64 :: (h: [3][3]float64, delta: float64,
                                residual_budget: float64) -> bool {
    k: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 {
        if i == j {
            k[i][j] = h[i][j] + delta;
        } else {
            k[i][j] = h[i][j];
        }
        if !polar_is_finite64(k[i][j]) return false;
    }

    // Keep the Cholesky operations in order: rounding in the shifted matrix
    // and in each pivot affects the positive-definiteness check.
    l: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 l[i][j] = 0.0;
    l[0][0] = numeric_sqrt64(k[0][0]);
    if !polar_is_finite64(l[0][0]) || l[0][0] <= 0.0 return false;
    l[1][0] = k[1][0] / l[0][0];
    l[2][0] = k[2][0] / l[0][0];
    if !polar_is_finite64(l[1][0]) || !polar_is_finite64(l[2][0]) return false;
    p11_product := l[1][0] * l[1][0];
    p11 := k[1][1] - p11_product;
    if !polar_is_finite64(p11) || p11 <= 0.0 return false;
    l[1][1] = numeric_sqrt64(p11);
    if !polar_is_finite64(l[1][1]) || l[1][1] <= 0.0 return false;
    numerator21_product := l[2][0] * l[1][0];
    numerator21 := k[2][1] - numerator21_product;
    l[2][1] = numerator21 / l[1][1];
    if !polar_is_finite64(numerator21) || !polar_is_finite64(l[2][1]) return false;
    partial22_product := l[2][0] * l[2][0];
    partial22 := k[2][2] - partial22_product;
    p22_product := l[2][1] * l[2][1];
    p22 := partial22 - p22_product;
    if !polar_is_finite64(p22) || p22 <= 0.0 return false;
    l[2][2] = numeric_sqrt64(p22);
    if !polar_is_finite64(l[2][2]) || l[2][2] <= 0.0 return false;

    success, residual_upper := polar_cholesky_residual_upper64(h, delta, l);
    if !success return false;
    return residual_upper <= residual_budget;
}

polar_psd_certificate64 :: (h: [3][3]float64, input_norm_lower: float64,
                            qbar: float64, narrowed: bool) -> bool {
    if !polar_matrix3_finite(h) || !polar_is_finite64(input_norm_lower) return false;
    h_norm_lower := polar_matrix_norm_inf_lower64(h);
    if !polar_is_finite64(h_norm_lower) return false;

    delta: float64;
    residual_budget: float64;
    if narrowed {
        tau_rounded := POLAR_OUTPUT_TOL64;
        tau_lower := numeric_next_down64(tau_rounded);
        product_lower := polar_nonnegative_mul_down64(tau_lower, h_norm_lower);
        two_q := qbar * 2.0;
        allowance := polar_nonnegative_add_down64(product_lower, two_q);
        delta = polar_nonnegative_mul_down64(allowance, 0.75);
        residual_budget = polar_nonnegative_mul_down64(allowance, 0.25);
    } else {
        norm_scale := ifx h_norm_lower > input_norm_lower then h_norm_lower else input_norm_lower;
        delta = polar_nonnegative_mul_down64(POLAR_WORK_TOL64, norm_scale);
        residual_budget = delta;
    }
    if !polar_is_finite64(delta) || !polar_is_finite64(residual_budget) return false;
    if delta <= 0.0 || residual_budget < 0.0 return false;
    return polar_cholesky_with_shift64(h, delta, residual_budget);
}

polar_working_candidate_valid64 :: (original: [3][3]float64,
                                    q: [3][3]float64, s: [3][3]float64,
                                    input_norm_lower: float64,
                                    raw_t: [3][3]float64,
                                    check_raw_symmetry: bool) -> bool {
    if !polar_matrix3_finite(q) || !polar_matrix3_finite(s) return false;
    if !polar_exact_symmetric64(s) return false;
    reconstruction_success, reconstruction_upper := polar_reconstruction_upper64(original, q, s);
    if !reconstruction_success return false;
    reconstruction_limit := polar_nonnegative_mul_down64(POLAR_WORK_TOL64, input_norm_lower);
    if reconstruction_upper > reconstruction_limit return false;
    orthogonality_success, orthogonality_upper := polar_orthogonality_upper64(q);
    if !orthogonality_success || orthogonality_upper > POLAR_WORK_TOL64 return false;
    if check_raw_symmetry {
        if !polar_matrix3_finite(raw_t) return false;
        symmetry_success, symmetry_upper := polar_raw_symmetry_upper64(raw_t);
        if !symmetry_success || symmetry_upper > reconstruction_limit return false;
    }
    return polar_psd_certificate64(s, input_norm_lower, 0.0, false);
}

polar_narrow_and_validate64 :: (original: [3][3]float64,
                               q64: [3][3]float64, s64: [3][3]float64,
                               exponent: s32, input_norm_lower: float64)
    -> (status: Polar_Candidate_Status, q32: Matrix3, stretch32: Matrix3) {
    if !polar_matrix3_finite(q64) || !polar_matrix3_finite(s64) {
        return .VALIDATION_FAILED, ---, ---;
    }
    q32: Matrix3 = ---;
    stretch32: Matrix3 = ---;
    for i: 0..2 for j: 0..2 {
        q_value := cast(float) q64[i][j];
        s_physical := numeric_ldexp64(s64[i][j], exponent);
        if !polar_is_finite64(s_physical) return .FACTOR_UNREPRESENTABLE, ---, ---;
        s_value := cast(float) s_physical;
        if !polar_is_finite32(q_value) || !polar_is_finite32(s_value) {
            return .FACTOR_UNREPRESENTABLE, ---, ---;
        }
        q32.coef[i][j] = q_value;
        stretch32.coef[i][j] = s_value;
    }
    for i: 0..2 for j: i+1..2 stretch32.coef[j][i] = stretch32.coef[i][j];
    if !polar_exact_symmetric32(stretch32) return .NARROWED_OUTPUT_FAILED, --- , ---;

    q_actual: [3][3]float64 = ---;
    s_actual: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 {
        q_actual[i][j] = cast(float64) q32.coef[i][j];
        s_actual[i][j] = numeric_ldexp64(cast(float64) stretch32.coef[i][j], -exponent);
        if !polar_is_finite64(s_actual[i][j]) return .NARROWED_OUTPUT_FAILED, ---, ---;
    }
    for i: 0..2 for j: i+1..2 s_actual[j][i] = s_actual[i][j];
    if !polar_exact_symmetric64(s_actual) return .NARROWED_OUTPUT_FAILED, ---, ---;

    qbar_exponent: s32 = -149 - exponent;
    qbar := numeric_ldexp64(1.0, qbar_exponent);
    if !polar_is_finite64(qbar) || qbar <= 0.0 return .NARROWED_OUTPUT_FAILED, ---, ---;
    tau_rounded := POLAR_OUTPUT_TOL64;
    tau_lower := numeric_next_down64(tau_rounded);

    reconstruction_success, reconstruction_upper := polar_reconstruction_upper64(original, q_actual, s_actual);
    if !reconstruction_success return .NARROWED_OUTPUT_FAILED, ---, ---;
    reconstruction_tolerance := polar_nonnegative_add_down64(
        polar_nonnegative_mul_down64(tau_lower, input_norm_lower),
        qbar * 4.0);
    if reconstruction_upper > reconstruction_tolerance return .NARROWED_OUTPUT_FAILED, ---, ---;

    orthogonality_success, orthogonality_upper := polar_orthogonality_upper64(q_actual);
    if !orthogonality_success || orthogonality_upper > tau_lower return .NARROWED_OUTPUT_FAILED, ---, ---;
    if !polar_psd_certificate64(s_actual, input_norm_lower, qbar, true) {
        return .NARROWED_OUTPUT_FAILED, ---, ---;
    }
    return .ACCEPTED, q32, stretch32;
}

polar_validate_candidate64 :: (original: [3][3]float64,
                               q: [3][3]float64, s: [3][3]float64,
                               exponent: s32, input_norm_lower: float64,
                               raw_t: [3][3]float64, check_raw_symmetry: bool)
    -> (status: Polar_Candidate_Status, q32: Matrix3, s32: Matrix3) {
    if !polar_working_candidate_valid64(
        original, q, s, input_norm_lower, raw_t, check_raw_symmetry
    ) {
        return .VALIDATION_FAILED, --- , ---;
    }
    return polar_narrow_and_validate64(original, q, s, exponent, input_norm_lower);
}

polar_matrix_difference64 :: (a: [3][3]float64, b: [3][3]float64)
    -> [3][3]float64 {
    result: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 result[i][j] = a[i][j] - b[i][j];
    return result;
}

polar_newton_scale64 :: (x_one: float64, x_inf: float64,
                         y_one: float64, y_inf: float64)
    -> (success: bool, scale: float64) {
    if x_one <= 0.0 || x_inf <= 0.0 || y_one <= 0.0 || y_inf <= 0.0 {
        return false, 0.0;
    }
    if !polar_is_finite64(x_one) || !polar_is_finite64(x_inf)
        || !polar_is_finite64(y_one) || !polar_is_finite64(y_inf) {
        return false, 0.0;
    }

    x_one_fraction: float64; x_one_exponent: s32;
    x_inf_fraction: float64; x_inf_exponent: s32;
    y_one_fraction: float64; y_one_exponent: s32;
    y_inf_fraction: float64; y_inf_exponent: s32;
    x_one_fraction, x_one_exponent = numeric_frexp64(x_one);
    x_inf_fraction, x_inf_exponent = numeric_frexp64(x_inf);
    y_one_fraction, y_one_exponent = numeric_frexp64(y_one);
    y_inf_fraction, y_inf_exponent = numeric_frexp64(y_inf);

    numerator_fraction := y_one_fraction * y_inf_fraction;
    denominator_fraction := x_one_fraction * x_inf_fraction;
    fraction := numerator_fraction / denominator_fraction;
    exponent: s64 = cast(s64) y_one_exponent + cast(s64) y_inf_exponent
                  - cast(s64) x_one_exponent - cast(s64) x_inf_exponent;
    if fraction >= 2.0 {
        fraction /= 2.0;
        exponent += 1;
    }
    if fraction >= 1.0 {
        fraction /= 2.0;
        exponent += 1;
    }
    if fraction < 0.5 {
        fraction *= 2.0;
        exponent -= 1;
    }
    if !polar_is_finite64(fraction) || fraction < 0.5 || fraction >= 1.0 {
        return false, 0.0;
    }

    h: s64; r: s64;
    if exponent >= 0 {
        h = exponent / 4;
        r = exponent - h * 4;
    } else {
        magnitude := -exponent;
        quotient := magnitude / 4;
        remainder := magnitude - quotient * 4;
        if remainder == 0 {
            h = -quotient;
            r = 0;
        } else {
            h = -quotient - 1;
            r = 4 - remainder;
        }
    }
    bounded_fraction := fraction * numeric_ldexp64(1.0, cast(s32) r);
    first_root := numeric_sqrt64(bounded_fraction);
    mantissa_root := numeric_sqrt64(first_root);
    if !polar_is_finite64(mantissa_root) || mantissa_root <= 0.0 return false, 0.0;
    scale := numeric_ldexp64(mantissa_root, cast(s32) h);
    if !polar_is_finite64(scale) || scale <= 0.0 return false, 0.0;
    return true, scale;
}

polar_try_newton64 :: (original: [3][3]float64, input: Matrix3,
                       exponent: s32, input_norm_lower: float64)
    -> (status: Polar_Candidate_Status, q: Matrix3, s: Matrix3, diagnostic: float64) {
    x: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 x[i][j] = cast(float64) input.coef[j][i];

    diagnostic: float64 = 0.0;
    have_diagnostic := false;
    previous_eta: float64 = 2.0;
    refusal_status: Polar_Candidate_Status = .VALIDATION_FAILED;
    for attempt: 0..23 {
        determinant := polar_determinant64(x);
        if !polar_is_finite64(determinant) break;
        diagnostic = determinant;
        have_diagnostic = true;

        inverse_ok: bool;
        inverse_x: [3][3]float64;
        inverse_ok, inverse_x = matrix_inverse64(x);
        if !inverse_ok || !polar_matrix3_finite(inverse_x) break;
        y := polar_transpose64(inverse_x);
        if !polar_matrix3_finite(y) break;

        x_one := matrix_norm64(x, true);
        x_inf := matrix_norm64(x, false);
        y_one := matrix_norm64(y, true);
        y_inf := matrix_norm64(y, false);
        scale_ok, mu := polar_newton_scale64(x_one, x_inf, y_one, y_inf);
        if !scale_ok break;

        x_next: [3][3]float64 = ---;
        for i: 0..2 for j: 0..2 {
            first := mu * x[i][j];
            second := y[i][j] / mu;
            sum := first + second;
            x_next[i][j] = 0.5 * sum;
        }
        if !polar_matrix3_finite(x_next) break;
        difference := polar_matrix_difference64(x_next, x);
        if !polar_matrix3_finite(difference) break;

        error_one := matrix_norm64(difference, true);
        a := matrix_norm64(x, true);
        b := matrix_norm64(x_next, true);
        if !polar_is_finite64(error_one) || !polar_is_finite64(a)
            || !polar_is_finite64(b) || a <= 0.0 || b <= 0.0 {
            break;
        }
        denominator_scale := ifx a > b then a else b;
        eta_numerator := error_one / denominator_scale;
        eta_denominator := a / denominator_scale + b / denominator_scale;
        if !polar_is_finite64(eta_numerator) || !polar_is_finite64(eta_denominator)
            || eta_denominator <= 0.0 {
            break;
        }
        eta := eta_numerator / eta_denominator;
        if !polar_is_finite64(eta) || eta > previous_eta * 0.5 break;
        previous_eta = eta;

        if error_one <= POLAR_NEWTON_STEP64 * b {
            raw_t := polar_multiply64(x_next, original);
            if !polar_matrix3_finite(raw_t) break;
            q := polar_transpose64(x_next);
            s: [3][3]float64 = ---;
            for i: 0..2 for j: i..2 {
                sum := raw_t[i][j] + raw_t[j][i];
                s[i][j] = 0.5 * sum;
                s[j][i] = s[i][j];
            }
            status, q32, s32 := polar_validate_candidate64(
                original, q, s, exponent, input_norm_lower, raw_t, true
            );
            if status == .ACCEPTED return .ACCEPTED, q32, s32, diagnostic;
            refusal_status = status;
            break;
        }
        x = x_next;
    }
    if !have_diagnostic return .VALIDATION_FAILED, --- , --- , 0.0;
    return refusal_status, --- , --- , diagnostic;
}

polar_rotate_rows64 :: (matrix: *[3][3]float64, p: int, q: int,
                        rotation: [3][3]float64) {
    old_p: [3]float64 = .{matrix.*[p][0], matrix.*[p][1], matrix.*[p][2]};
    old_q: [3]float64 = .{matrix.*[q][0], matrix.*[q][1], matrix.*[q][2]};
    for j: 0..2 {
        matrix.*[p][j] = polar_dot2_64(
            .{rotation[p][p], rotation[p][q]}, .{old_p[j], old_q[j]}
        );
        matrix.*[q][j] = polar_dot2_64(
            .{rotation[q][p], rotation[q][q]}, .{old_p[j], old_q[j]}
        );
    }
}

polar_right_multiply_pair64 :: (matrix: *[3][3]float64, p: int, q: int,
                                rotation: [3][3]float64) {
    old_p: [3]float64 = .{matrix.*[0][p], matrix.*[1][p], matrix.*[2][p]};
    old_q: [3]float64 = .{matrix.*[0][q], matrix.*[1][q], matrix.*[2][q]};
    for i: 0..2 {
        matrix.*[i][p] = polar_dot2_64(
            .{old_p[i], old_q[i]}, .{rotation[p][p], rotation[q][p]}
        );
        matrix.*[i][q] = polar_dot2_64(
            .{old_p[i], old_q[i]}, .{rotation[p][q], rotation[q][q]}
        );
    }
}

polar_off_diagonal_bounds64 :: (matrix: [3][3]float64)
    -> (success: bool, lower: float64, upper: float64) {
    values: [6]float64 = .{
        matrix[0][1], matrix[0][2], matrix[1][0],
        matrix[1][2], matrix[2][0], matrix[2][1],
    };
    lower, upper := numeric_norm_bounds64(values);
    if !polar_is_finite64(lower) || !polar_is_finite64(upper) return false, 0.0, 0.0;
    return true, lower, upper;
}

polar_pair_weight64 :: (matrix: [3][3]float64, p: int, q: int) -> float64 {
    forward := matrix[p][q] * matrix[p][q];
    reverse := matrix[q][p] * matrix[q][p];
    return forward + reverse;
}

polar_local_rotations64 :: (block: [2][2]float64)
    -> (success: bool, left: [2][2]float64, right: [2][2]float64) {
    maximum := polar_abs64(block[0][0]);
    if polar_abs64(block[0][1]) > maximum maximum = polar_abs64(block[0][1]);
    if polar_abs64(block[1][0]) > maximum maximum = polar_abs64(block[1][0]);
    if polar_abs64(block[1][1]) > maximum maximum = polar_abs64(block[1][1]);
    left: [2][2]float64 = ---;
    right: [2][2]float64 = ---;
    left[0][0] = 1.0; left[0][1] = 0.0; left[1][0] = 0.0; left[1][1] = 1.0;
    right[0][0] = 1.0; right[0][1] = 0.0; right[1][0] = 0.0; right[1][1] = 1.0;
    if maximum == 0.0 return true, left, right;

    w: [2][2]float64 = ---;
    for i: 0..1 for j: 0..1 w[i][j] = block[i][j] / maximum;
    t := w[0][0] + w[1][1];
    z := w[1][0] - w[0][1];

    cg: float64 = 1.0;
    sg: float64 = 0.0;
    if t != 0.0 || z != 0.0 {
        direction := numeric_unit64(.[t, z]);
        cg = direction[0];
        sg = direction[1];
    }

    c00 := polar_dot2_64(.{cg, sg}, .{w[0][0], w[1][0]});
    c01 := polar_dot2_64(.{cg, sg}, .{w[0][1], w[1][1]});
    c10 := polar_dot2_64(.{-sg, cg}, .{w[0][0], w[1][0]});
    c11 := polar_dot2_64(.{-sg, cg}, .{w[0][1], w[1][1]});
    h := (c01 + c10) * 0.5;
    delta := (c11 - c00) * 0.5;
    if !polar_is_finite64(h) || !polar_is_finite64(delta) return false, left, right;
    if h == 0.0 {
        left[0][0] = cg; left[0][1] = sg; left[1][0] = -sg; left[1][1] = cg;
        return true, left, right;
    }

    scale := polar_abs64(h);
    if polar_abs64(delta) > scale scale = polar_abs64(delta);
    if scale == 0.0 return false, left, right;
    normalized_h := h / scale;
    normalized_delta := delta / scale;
    delta_squared := normalized_delta * normalized_delta;
    h_squared := normalized_h * normalized_h;
    sum_squares := delta_squared + h_squared;
    radius := numeric_sqrt64(sum_squares);
    denominator := polar_abs64(normalized_delta) + radius;
    sign_delta: float64 = ifx delta < 0.0 then -1.0 else 1.0;
    tangent := sign_delta * normalized_h / denominator;
    tangent_squared := tangent * tangent;
    cosine_denominator := 1.0 + tangent_squared;
    cosine := 1.0 / numeric_sqrt64(cosine_denominator);
    sine := tangent * cosine;
    if !polar_is_finite64(cosine) || !polar_is_finite64(sine) return false, left, right;
    right[0][0] = cosine; right[0][1] = sine;
    right[1][0] = -sine; right[1][1] = cosine;

    // L=J^T*G, evaluated as four dot2 products with saved inputs.
    left[0][0] = polar_dot2_64(.{cosine, -sine}, .{cg, -sg});
    left[0][1] = polar_dot2_64(.{cosine, -sine}, .{sg, cg});
    left[1][0] = polar_dot2_64(.{sine, cosine}, .{cg, -sg});
    left[1][1] = polar_dot2_64(.{sine, cosine}, .{sg, cg});
    return polar_pair_finite64(left) && polar_pair_finite64(right), left, right;
}

polar_jacobi_step64 :: (b: *[3][3]float64, u: *[3][3]float64,
                        v: *[3][3]float64, p: int, q: int) -> bool {
    block: [2][2]float64 = ---;
    block[0][0] = b.*[p][p]; block[0][1] = b.*[p][q];
    block[1][0] = b.*[q][p]; block[1][1] = b.*[q][q];
    success, left_pair, right_pair := polar_local_rotations64(block);
    if !success return false;
    left := polar_matrix3_identity64();
    right := polar_matrix3_identity64();
    left[p][p] = left_pair[0][0]; left[p][q] = left_pair[0][1];
    left[q][p] = left_pair[1][0]; left[q][q] = left_pair[1][1];
    right[p][p] = right_pair[0][0]; right[p][q] = right_pair[0][1];
    right[q][p] = right_pair[1][0]; right[q][q] = right_pair[1][1];

    polar_rotate_rows64(b, p, q, left);
    polar_right_multiply_pair64(b, p, q, right);
    polar_right_multiply_pair64(u, p, q, polar_transpose64(left));
    polar_right_multiply_pair64(v, p, q, right);
    b.*[p][q] = 0.0;
    b.*[q][p] = 0.0;
    return polar_matrix3_finite(b.*) && polar_matrix3_finite(u.*) && polar_matrix3_finite(v.*);
}

polar_assemble_jacobi64 :: (b: [3][3]float64, u: [3][3]float64,
                            v: [3][3]float64)
    -> (success: bool, q: [3][3]float64, s: [3][3]float64) {
    signs: [3]float64 = ---;
    magnitudes: [3]float64 = ---;
    for i: 0..2 {
        diagonal := b[i][i];
        if !polar_is_finite64(diagonal) return false, --- , ---;
        signs[i] = ifx diagonal < 0.0 then -1.0 else 1.0;
        magnitudes[i] = polar_abs64(diagonal);
    }

    signed_vt: [3][3]float64 = ---;
    weighted_vt: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 {
        signed_vt[i][j] = ifx signs[i] < 0.0 then -v[j][i] else v[j][i];
        weighted_vt[i][j] = magnitudes[i] * v[j][i];
    }
    q := polar_multiply64(u, signed_vt);
    s: [3][3]float64 = ---;
    for i: 0..2 for j: i..2 {
        row: [3]float64 = .{v[i][0], v[i][1], v[i][2]};
        column: [3]float64 = .{weighted_vt[0][j], weighted_vt[1][j], weighted_vt[2][j]};
        s[i][j] = polar_dot3_64(row, column);
        s[j][i] = s[i][j];
    }
    if !polar_matrix3_finite(q) || !polar_matrix3_finite(s) return false, --- , ---;
    return true, q, s;
}

polar_try_jacobi64 :: (original: [3][3]float64, exponent: s32,
                       input_norm_lower: float64)
    -> (success: bool, unrepresentable: bool, q: Matrix3, s: Matrix3) {
    b := original;
    u := polar_matrix3_identity64();
    v := polar_matrix3_identity64();
    stop_limit := polar_nonnegative_mul_down64(POLAR_JACOBI_STOP64, input_norm_lower);
    if stop_limit <= 0.0 || !polar_is_finite64(stop_limit) return false, false, --- , ---;

    converged := false;
    for rotation: 0..127 {
        norm_ok, _, off_upper := polar_off_diagonal_bounds64(b);
        if !norm_ok return false, false, --- , ---;
        if off_upper <= stop_limit {
            converged = true;
            break;
        }

        p: s32 = 0;
        q: s32 = 1;
        selected_weight := polar_pair_weight64(b, p, q);
        weight02 := polar_pair_weight64(b, 0, 2);
        if weight02 > selected_weight {
            p = 0; q = 2; selected_weight = weight02;
        }
        weight12 := polar_pair_weight64(b, 1, 2);
        if weight12 > selected_weight {
            p = 1; q = 2; selected_weight = weight12;
        }
        if !polar_is_finite64(selected_weight) || selected_weight < 0.0 {
            return false, false, --- , ---;
        }
        if !polar_jacobi_step64(*b, *u, *v, p, q) {
            return false, false, --- , ---;
        }
    }
    if !converged {
        norm_ok, _, off_upper := polar_off_diagonal_bounds64(b);
        if !norm_ok || off_upper > stop_limit return false, false, --- , ---;
    }

    success, q64, s64 := polar_assemble_jacobi64(b, u, v);
    if !success return false, false, --- , ---;
    status, q32, s32 := polar_validate_candidate64(
        original, q64, s64, exponent, input_norm_lower, original, false
    );
    if status == .ACCEPTED return true, false, q32, s32;
    if status == .FACTOR_UNREPRESENTABLE return false, true, --- , ---;
    return false, false, --- , ---;
}

polar_retry_jacobi_after_newton64 :: (original: [3][3]float64, exponent: s32,
                                      input_norm_lower: float64,
                                      newton_status: Polar_Candidate_Status,
                                      newton_q: Matrix3, newton_s: Matrix3,
                                      diagnostic: float64)
    -> (status: Polar_Candidate_Status, q: Matrix3, s: Matrix3,
        saved_diagnostic: float64) {
    if newton_status == .ACCEPTED {
        return .ACCEPTED, newton_q, newton_s, diagnostic;
    }
    jacobi_success, jacobi_unrepresentable, jacobi_q, jacobi_s :=
        polar_try_jacobi64(original, exponent, input_norm_lower);
    if jacobi_success return .ACCEPTED, jacobi_q, jacobi_s, diagnostic;
    if jacobi_unrepresentable return .FACTOR_UNREPRESENTABLE, --- , --- , diagnostic;
    return .VALIDATION_FAILED, --- , --- , diagnostic;
}

polar_nan_matrix3 :: () -> Matrix3 {
    result: Matrix3 = ---;
    nan_value := NUMERIC_QNAN32;
    for i: 0..8 result.floats[i] = nan_value;
    return result;
}

polar_failure :: (message: string) -> Matrix3, Matrix3, float {
    Basic.log_error(message);
    nan_q := polar_nan_matrix3();
    nan_s := polar_nan_matrix3();
    nan_diagnostic := NUMERIC_QNAN32;
    return nan_q, nan_s, nan_diagnostic;
}

#scope_export;

// If Newton fails, try signed Jacobi before reporting failure. The fallback
// also handles rank-deficient inputs.
polar_decomp :: (M: Matrix3) -> (Q: Matrix3, S: Matrix3, det: float) {
    maximum: float64 = 0.0;
    nonzero := false;
    for i: 0..8 {
        value := M.floats[i];
        class := numeric_class32(value);
        if class == .INFINITY || class == .NAN {
            return polar_failure("polar_decomp(): nonfinite input.\n");
        }
        widened := cast(float64) value;
        magnitude := polar_abs64(widened);
        if magnitude > maximum maximum = magnitude;
        if value != 0.0 nonzero = true;
    }
    if !nonzero {
        q := Matrix3_Identity;
        s: Matrix3;
        zero_diagnostic: float = 0.0;
        return q, s, zero_diagnostic;
    }

    maximum_fraction: float64; exponent: s32;
    maximum_fraction, exponent = numeric_frexp64(maximum);
    if maximum_fraction < 0.5 || maximum_fraction >= 1.0 {
        return polar_failure("polar_decomp(): numerical convergence or validation failure.\n");
    }

    original: [3][3]float64 = ---;
    for i: 0..2 for j: 0..2 {
        value := cast(float64) M.coef[i][j];
        original[i][j] = numeric_ldexp64(value, -exponent);
        if !polar_is_finite64(original[i][j]) {
            return polar_failure("polar_decomp(): numerical convergence or validation failure.\n");
        }
    }
    input_norm_lower, _ := numeric_norm_bounds64(
        .[original[0][0], original[0][1], original[0][2],
          original[1][0], original[1][1], original[1][2],
          original[2][0], original[2][1], original[2][2]]
    );
    if !polar_is_finite64(input_norm_lower) || input_norm_lower <= 0.0 {
        return polar_failure("polar_decomp(): numerical convergence or validation failure.\n");
    }

    newton_status, newton_q, newton_s, diagnostic := polar_try_newton64(
        original, M, exponent, input_norm_lower
    );
    final_status, final_q, final_s, final_diagnostic :=
        polar_retry_jacobi_after_newton64(
            original, exponent, input_norm_lower, newton_status,
            newton_q, newton_s, diagnostic
    );
    if final_status == .ACCEPTED {
        return final_q, final_s, cast(float) final_diagnostic;
    }
    if final_status == .FACTOR_UNREPRESENTABLE {
        return polar_failure("polar_decomp(): factor is not representable as float32.\n");
    }
    return polar_failure("polar_decomp(): numerical convergence or validation failure.\n");
}
