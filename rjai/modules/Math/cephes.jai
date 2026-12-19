#scope_file;
Basic :: #import "Basic";
Half :: #import "Float16";

// FDLIBM's algorithms use split high/low words. Keep those accesses in the
// shared, equal-width bit owner rather than importing C pointer-alias tricks.
FDLIBM_WORD_MASK :: cast(u64) 0x0000_0000_ffff_ffff;
FDLIBM_HIGH_FRACTION_MASK :: cast(u32) (NUMERIC_FRAC64 >> 32);
FDLIBM_HIGH_EXPONENT_MASK :: cast(u32) (NUMERIC_EXP64 >> 32);
FDLIBM_EXPONENT_FIELD_MASK :: cast(u32) (NUMERIC_EXP64 >> 52);

fdlibm_high_word :: (x: float64) -> u32 {
    return cast(u32) (numeric_bits64(x) >> 32);
}

fdlibm_low_word :: (x: float64) -> u32 {
    return cast(u32) (numeric_bits64(x) & FDLIBM_WORD_MASK);
}

fdlibm_set_high_word :: (x: float64, high: u32) -> float64 {
    bits := numeric_bits64(x);
    bits = (bits & FDLIBM_WORD_MASK) | (cast(u64) high << 32);
    return numeric_from_bits64(bits);
}

fdlibm_set_low_word :: (x: float64, low: u32) -> float64 {
    bits := numeric_bits64(x);
    bits = (bits & ~FDLIBM_WORD_MASK) | cast(u64) low;
    return numeric_from_bits64(bits);
}

fdlibm_abs64 :: (x: float64) -> float64 {
    return numeric_from_bits64(numeric_bits64(x) & ~NUMERIC_SIGN64);
}

fdlibm_negative64 :: (x: float64) -> bool {
    return (numeric_bits64(x) & NUMERIC_SIGN64) != 0;
}

fdlibm_quiet_nan64 :: () -> float64 {
    return NUMERIC_QNAN64;
}

fdlibm_floor64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO || class == .INFINITY || class == .NAN return x;

    bits := numeric_bits64(x);
    exponent := cast(s32) ((bits & NUMERIC_EXP64) >> 52) - 1023;
    negative := (bits & NUMERIC_SIGN64) != 0;
    if exponent < 0 {
        if negative return -1.0;
        return numeric_from_bits64(0);
    }
    if exponent >= 52 return x;

    shift := cast(u64) (52 - exponent);
    fraction_mask := (cast(u64) 1 << shift) - 1;
    if (bits & fraction_mask) == 0 return x;

    truncated := numeric_from_bits64(bits & ~fraction_mask);
    if negative return truncated - 1.0;
    return truncated;
}

fdlibm_ceil64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO || class == .INFINITY || class == .NAN return x;

    bits := numeric_bits64(x);
    exponent := cast(s32) ((bits & NUMERIC_EXP64) >> 52) - 1023;
    negative := (bits & NUMERIC_SIGN64) != 0;
    if exponent < 0 {
        if negative return numeric_from_bits64(NUMERIC_SIGN64);
        return 1.0;
    }
    if exponent >= 52 return x;

    shift := cast(u64) (52 - exponent);
    fraction_mask := (cast(u64) 1 << shift) - 1;
    if (bits & fraction_mask) == 0 return x;

    truncated := numeric_from_bits64(bits & ~fraction_mask);
    if negative return truncated;
    return truncated + 1.0;
}

fdlibm_round64 :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .ZERO || class == .INFINITY || class == .NAN return x;

    bits := numeric_bits64(x);
    negative := (bits & NUMERIC_SIGN64) != 0;
    magnitude := bits & ~NUMERIC_SIGN64;
    exponent := cast(s32) ((magnitude & NUMERIC_EXP64) >> 52) - 1023;
    if exponent >= 52 return x;

    if exponent < 0 {
        rounded: u64;
        if magnitude < 0x3fe0_0000_0000_0000 {
            rounded = 0;
        } else {
            rounded = 0x3ff0_0000_0000_0000;
        }
        if negative rounded |= NUMERIC_SIGN64;
        return numeric_from_bits64(rounded);
    }

    shift := cast(u64) (52 - exponent);
    fraction_mask := (cast(u64) 1 << shift) - 1;
    discarded := magnitude & fraction_mask;
    if discarded == 0 return x;

    rounded := magnitude & ~fraction_mask;
    halfway := cast(u64) 1 << (shift - 1);
    if discarded >= halfway {
        integral := numeric_from_bits64(rounded);
        integral += 1.0;
        rounded = numeric_bits64(integral);
    }
    if negative rounded |= NUMERIC_SIGN64;
    return numeric_from_bits64(rounded);
}

/*
 * Derived from Netlib FDLIBM 5.3 e_fmod.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
fdlibm_fmod_finite64 :: (x: float64, y: float64) -> float64 {
    if numeric_class64(x) == .ZERO return numeric_from_bits64(0);

    x_negative := fdlibm_negative64(x);
    x_magnitude := fdlibm_abs64(x);
    y_magnitude := fdlibm_abs64(y);
    _, x_significand, x_exponent := numeric_decode64(x_magnitude);
    _, y_significand, y_exponent := numeric_decode64(y_magnitude);

    if x_exponent < y_exponent
        || (x_exponent == y_exponent && x_significand < y_significand) {
        if x_negative return -x_magnitude;
        return x_magnitude;
    }

    remainder := x_significand;
    distance := x_exponent - y_exponent;
    while distance > 0 {
        if remainder >= y_significand remainder -= y_significand;
        if remainder == 0 return numeric_from_bits64(0);
        remainder <<= 1;
        distance -= 1;
    }
    if remainder >= y_significand remainder -= y_significand;
    if remainder == 0 return numeric_from_bits64(0);

    result := numeric_ldexp64(cast(float64) remainder, y_exponent - 52);
    if x_negative return -result;
    return result;
}

fdlibm_fmod_cycling64 :: (x: float64, y: float64) -> float64 {
    if numeric_class64(y) == .ZERO {
        Basic.log_error("Cannot fmod_cycling with denominator 0.\n");
        return FLOAT64_INFINITY;
    }

    x_class := numeric_class64(x);
    y_class := numeric_class64(y);
    if x_class == .NAN return x;
    if y_class == .NAN return y;
    // Nonfinite operands other than a zero divisor return NaN
    // without another diagnostic.
    if x_class == .INFINITY || y_class == .INFINITY return fdlibm_quiet_nan64();

    remainder := fdlibm_fmod_finite64(x, y);
    if remainder != 0.0 && fdlibm_negative64(remainder) != fdlibm_negative64(y) {
        return remainder + y;
    }
    return remainder;
}

/*
 * Derived from Netlib FDLIBM 5.3 e_rem_pio2.c (revision 1.4, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_TWO_OVER_PI :: u32.[
    0xA2F983, 0x6E4E44, 0x1529FC, 0x2757D1, 0xF534DD, 0xC0DB62,
    0x95993C, 0x439041, 0xFE5163, 0xABDEBB, 0xC561B7, 0x246E3A,
    0x424DD2, 0xE00649, 0x2EEA09, 0xD1921C, 0xFE1DEB, 0x1CB129,
    0xA73EE8, 0x8235F5, 0x2EBB44, 0x84E99C, 0x7026B4, 0x5F7E41,
    0x3991D6, 0x398353, 0x39F49C, 0x845F8B, 0xBDF928, 0x3B1FF8,
    0x97FFDE, 0x05980F, 0xEF2F11, 0x8B5A0A, 0x6D1F6D, 0x367ECF,
    0x27CB09, 0xB74F46, 0x3F669E, 0x5FEA2D, 0x7527BA, 0xC7EBE5,
    0xF17B3D, 0x0739F7, 0x8A5292, 0xEA6BFB, 0x5FB11F, 0x8D5D08,
    0x560330, 0x46FC7B, 0x6BABF0, 0xCFBC20, 0x9AF436, 0x1DA9E3,
    0x91615E, 0xE61B08, 0x659985, 0x5F14A0, 0x68408D, 0xFFD880,
    0x4D7327, 0x310606, 0x1556CA, 0x73A8C9, 0x60E27B, 0xC08C6B,
];

FDLIBM_NPIO2_HIGH_WORD :: u32.[
    0x3FF921FB, 0x400921FB, 0x4012D97C, 0x401921FB, 0x401F6A7A, 0x4022D97C,
    0x4025FDBB, 0x402921FB, 0x402C463A, 0x402F6A7A, 0x4031475C, 0x4032D97C,
    0x40346B9C, 0x4035FDBB, 0x40378FDB, 0x403921FB, 0x403AB41B, 0x403C463A,
    0x403DD85A, 0x403F6A7A, 0x40407E4C, 0x4041475C, 0x4042106C, 0x4042D97C,
    0x4043A28C, 0x40446B9C, 0x404534AC, 0x4045FDBB, 0x4046C6CB, 0x40478FDB,
    0x404858EB, 0x404921FB,
];

FDLIBM_INV_PIO2 :: 0h3fe4_5f30_6dc9_c883;
FDLIBM_PIO2_1 :: 0h3ff9_21fb_5440_0000;
FDLIBM_PIO2_1T :: 0h3dd0_b461_1a62_6331;
FDLIBM_PIO2_2 :: 0h3dd0_b461_1a60_0000;
FDLIBM_PIO2_2T :: 0h3ba3_198a_2e03_7073;
FDLIBM_PIO2_3 :: 0h3ba3_198a_2e00_0000;
FDLIBM_PIO2_3T :: 0h397b_839a_2520_49c1;
FDLIBM_TWO24 :: 0h4170_0000_0000_0000;

FDLIBM_PIO4_HIGH :: 0x3fe9_21fb;

/*
 * Derived from Netlib FDLIBM 5.3 k_rem_pio2.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_INITIAL_REMAINDER_TERMS :: s32.[2, 3, 4, 6];
FDLIBM_PIO2_CHUNKS :: float64.[
    0h3ff9_21fb_4000_0000,
    0h3e74_442d_0000_0000,
    0h3cf8_4698_8000_0000,
    0h3b78_cc51_6000_0000,
    0h39f0_1b83_8000_0000,
    0h387a_2520_4000_0000,
    0h36e3_8222_8000_0000,
    0h3569_f31d_0000_0000,
];
FDLIBM_TWO_NEG24 :: 0h3e70_0000_0000_0000;

fdlibm_kernel_rem_pio2 :: (scaled: float64, e0: s32)
    -> (n: s32, y0: float64, y1: float64) {
    n: s32;
    y0, y1: float64;
    // Split the scaled magnitude into at most three 24-bit digits.
    z := scaled;
    x: [3]float64;
    for index: 0..1 {
        x[index] = cast(float64) cast(s32) z;
        z = (z - x[index]) * FDLIBM_TWO24;
    }
    x[2] = z;
    nx: s32 = 3;
    while x[nx - 1] == 0.0 nx -= 1;

    // e_rem_pio2 passes prec=2 for its binary64 path.
    jk := FDLIBM_INITIAL_REMAINDER_TERMS[2];
    jp := jk;
    jx := nx - 1;
    // e0 is -3..1000. Division truncates toward zero, so jv >= 0.
    // Express e0 - 24 * (jv + 1) as a remainder to expose q0 <= 2
    // for the shifts extracting the leading bits of the 24-bit digit.
    jv := (e0 - 3) / 24;
    q0 := (e0 - 3) % 24 - 21;

    f: [20]float64;
    q: [20]float64;
    fq: [20]float64;
    iq: [20]s32;
    j := jv - jx;
    m := jx + jk;
    for i: 0..m {
        if j < 0 {
            f[i] = 0.0;
        } else {
            f[i] = cast(float64) FDLIBM_TWO_OVER_PI[j];
        }
        j += 1;
    }

    for i: 0..jk {
        fw: float64 = 0.0;
        for column: 0..jx fw += x[column] * f[jx + i - column];
        q[i] = fw;
    }

    jz := jk;
    distill_i: s32 = 0;
    distill_j: s32 = 0;
    distill_z: float64 = 0.0;
    distill_fw: float64 = 0.0;
    ih: s32 = 0;
    while true {
        distill_i = 0;
        distill_j = jz;
        distill_z = q[jz];
        while distill_j > 0 {
            distill_fw = cast(float64) cast(s32) (FDLIBM_TWO_NEG24 * distill_z);
            iq[distill_i] = cast(s32) (distill_z - FDLIBM_TWO24 * distill_fw);
            distill_z = q[distill_j - 1] + distill_fw;
            distill_i += 1;
            distill_j -= 1;
        }

        distill_z = numeric_ldexp64(distill_z, q0);
        distill_z -= 8.0 * fdlibm_floor64(distill_z * 0.125);
        n = cast(s32) distill_z;
        distill_z -= cast(float64) n;
        ih = 0;
        if q0 > 0 {
            distill_i = iq[jz - 1] >> (24 - q0);
            n += distill_i;
            iq[jz - 1] -= distill_i << (24 - q0);
            ih = iq[jz - 1] >> (23 - q0);
        } else if q0 == 0 {
            ih = iq[jz - 1] >> 23;
        } else if distill_z >= 0.5 {
            ih = 2;
        }

        if ih > 0 {
            n += 1;
            carry := 0;
            for index: 0..jz-1 {
                digit := iq[index];
                if carry == 0 {
                    if digit != 0 {
                        carry = 1;
                        iq[index] = 0x100_0000 - digit;
                    }
                } else {
                    iq[index] = 0x00ff_ffff - digit;
                }
            }
            if q0 == 1 {
                iq[jz - 1] &= 0x007f_ffff;
            } else if q0 == 2 {
                iq[jz - 1] &= 0x003f_ffff;
            }
            if ih == 2 {
                distill_z = 1.0 - distill_z;
                if carry != 0 distill_z -= numeric_ldexp64(1.0, q0);
            }
        }

        if distill_z == 0.0 {
            recompute_or := 0;
            for index: jk..jz-1 recompute_or |= iq[index];
            if recompute_or == 0 {
                k: s32 = 1;
                while iq[jk - k] == 0 k += 1;
                recompute_i := jz + 1;
                while recompute_i <= jz + k {
                    f[jx + recompute_i] =
                        cast(float64) FDLIBM_TWO_OVER_PI[jv + recompute_i];
                    recompute_fw: float64 = 0.0;
                    for index: 0..jx {
                        recompute_fw += x[index] * f[jx + recompute_i - index];
                    }
                    q[recompute_i] = recompute_fw;
                    recompute_i += 1;
                }
                jz += k;
                continue;
            }
        }
        break;
    }

    if distill_z == 0.0 {
        jz -= 1;
        q0 -= 24;
        while iq[jz] == 0 {
            jz -= 1;
            q0 -= 24;
        }
    } else {
        distill_z = numeric_ldexp64(distill_z, -q0);
        if distill_z >= FDLIBM_TWO24 {
            distill_fw = cast(float64) cast(s32) (FDLIBM_TWO_NEG24 * distill_z);
            iq[jz] = cast(s32) (distill_z - FDLIBM_TWO24 * distill_fw);
            jz += 1;
            q0 += 24;
            iq[jz] = cast(s32) distill_fw;
        } else {
            iq[jz] = cast(s32) distill_z;
        }
    }

    distill_fw = numeric_ldexp64(1.0, q0);
    convert_i := jz;
    while convert_i >= 0 {
        q[convert_i] = distill_fw * cast(float64) iq[convert_i];
        distill_fw *= FDLIBM_TWO_NEG24;
        convert_i -= 1;
    }

    convert_i = jz;
    while convert_i >= 0 {
        distill_fw = 0.0;
        chunk_i := 0;
        while chunk_i <= jp && chunk_i <= jz - convert_i {
            distill_fw += FDLIBM_PIO2_CHUNKS[chunk_i] * q[convert_i + chunk_i];
            chunk_i += 1;
        }
        fq[jz - convert_i] = distill_fw;
        convert_i -= 1;
    }

    distill_fw = 0.0;
    convert_i = jz;
    while convert_i >= 0 {
        distill_fw += fq[convert_i];
        convert_i -= 1;
    }
    y0 = ifx ih == 0 then distill_fw else -distill_fw;
    distill_fw = fq[0] - distill_fw;
    if jz >= 1 {
        for index: 1..jz distill_fw += fq[index];
    }
    y1 = ifx ih == 0 then distill_fw else -distill_fw;
    return n & 7, y0, y1;
}

fdlibm_rem_pio2 :: (x: float64) -> (n: s32, y0: float64, y1: float64) {
    n: s32;
    y0, y1: float64;
    high := fdlibm_high_word(x);
    magnitude_high := high & ~NUMERIC_SIGN32;

    if magnitude_high <= FDLIBM_PIO4_HIGH return 0, x, 0.0;

    if magnitude_high < 0x4002_d97c {
        if (high & NUMERIC_SIGN32) == 0 {
            z := x - FDLIBM_PIO2_1;
            if magnitude_high != 0x3ff9_21fb {
                y0 = z - FDLIBM_PIO2_1T;
                y1 = (z - y0) - FDLIBM_PIO2_1T;
            } else {
                z -= FDLIBM_PIO2_2;
                y0 = z - FDLIBM_PIO2_2T;
                y1 = (z - y0) - FDLIBM_PIO2_2T;
            }
            return 1, y0, y1;
        }

        z := x + FDLIBM_PIO2_1;
        if magnitude_high != 0x3ff9_21fb {
            y0 = z + FDLIBM_PIO2_1T;
            y1 = (z - y0) + FDLIBM_PIO2_1T;
        } else {
            z += FDLIBM_PIO2_2;
            y0 = z + FDLIBM_PIO2_2T;
            y1 = (z - y0) + FDLIBM_PIO2_2T;
        }
        return -1, y0, y1;
    }

    if magnitude_high <= 0x4139_21fb {
        t := fdlibm_abs64(x);
        n = cast(s32) (t * FDLIBM_INV_PIO2 + 0.5);
        fn := cast(float64) n;
        r := t - fn * FDLIBM_PIO2_1;
        w := fn * FDLIBM_PIO2_1T;
        if n < 32 && magnitude_high != FDLIBM_NPIO2_HIGH_WORD[n - 1] {
            y0 = r - w;
        } else {
            j := cast(s32) (magnitude_high >> 20);
            y0 = r - w;
            i := j - cast(s32) ((fdlibm_high_word(y0) >> 20) & FDLIBM_EXPONENT_FIELD_MASK);
            if i > 16 {
                t = r;
                w = fn * FDLIBM_PIO2_2;
                r = t - w;
                w = fn * FDLIBM_PIO2_2T - ((t - r) - w);
                y0 = r - w;
                i = j - cast(s32) ((fdlibm_high_word(y0) >> 20) & FDLIBM_EXPONENT_FIELD_MASK);
                if i > 49 {
                    t = r;
                    w = fn * FDLIBM_PIO2_3;
                    r = t - w;
                    w = fn * FDLIBM_PIO2_3T - ((t - r) - w);
                    y0 = r - w;
                }
            }
        }
        y1 = (r - y0) - w;
        if (high & NUMERIC_SIGN32) != 0 return -n, -y0, -y1;
        return n, y0, y1;
    }

    class := numeric_class64(x);
    if class == .INFINITY || class == .NAN {
        qnan := fdlibm_quiet_nan64();
        return 0, qnan, qnan;
    }

    t := fdlibm_abs64(x);
    e0 := cast(s32) (magnitude_high >> 20) - 1046;
    // e0 spans -3..1000 here. Widen before subtraction so the immediate
    // successor of the medium-range guard is safe when e0 is negative.
    // The result is 0x41600000 plus the 20-bit fraction, so this final cast
    // always fits in a high word.
    high_edit := cast(s64) magnitude_high - cast(s64) e0 * 0x0010_0000;
    z := fdlibm_set_high_word(t, cast(u32) high_edit);
    n, y0, y1 = fdlibm_kernel_rem_pio2(z, e0);
    if (high & NUMERIC_SIGN32) != 0 return -n, -y0, -y1;
    return n, y0, y1;
}

/*
 * Derived from Netlib FDLIBM 5.3 k_sin.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_SIN_COEFFICIENTS :: float64.[
    0hBFC5_5555_5555_5549,
    0h3F81_1111_1110_F8A6,
    0hBF2A_01A0_19C1_61D5,
    0h3EC7_1DE3_57B1_FE7D,
    0hBE5A_E5E6_8A2B_9CEB,
    0h3DE5_D93A_5ACF_D57C,
];

fdlibm_kernel_sin :: (x: float64, y: float64, use_tail_schedule: bool) -> float64 {
    ix := fdlibm_high_word(x) & ~NUMERIC_SIGN32;
    if ix < 0x3e40_0000 return x;
    z := x * x;
    v := z * x;
    r := FDLIBM_SIN_COEFFICIENTS[1]
        + z * (FDLIBM_SIN_COEFFICIENTS[2]
        + z * (FDLIBM_SIN_COEFFICIENTS[3]
        + z * (FDLIBM_SIN_COEFFICIENTS[4]
        + z * FDLIBM_SIN_COEFFICIENTS[5])));
    if !use_tail_schedule return x + v * (FDLIBM_SIN_COEFFICIENTS[0] + z * r);
    return x - ((z * (0.5 * y - v * r) - y) - v * FDLIBM_SIN_COEFFICIENTS[0]);
}

/*
 * Derived from Netlib FDLIBM 5.3 k_cos.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_COS_COEFFICIENTS :: float64.[
    0h3FA5_5555_5555_554C,
    0hBF56_C16C_16C1_5177,
    0h3EFA_01A0_19CB_1590,
    0hBE92_7E4F_809C_52AD,
    0h3E21_EE9E_BDB4_B1C4,
    0hBDA8_FAE9_BE88_38D4,
];

fdlibm_kernel_cos :: (x: float64, y: float64) -> float64 {
    ix := fdlibm_high_word(x) & ~NUMERIC_SIGN32;
    if ix < 0x3e40_0000 return 1.0;
    z := x * x;
    r := z * (FDLIBM_COS_COEFFICIENTS[0]
        + z * (FDLIBM_COS_COEFFICIENTS[1]
        + z * (FDLIBM_COS_COEFFICIENTS[2]
        + z * (FDLIBM_COS_COEFFICIENTS[3]
        + z * (FDLIBM_COS_COEFFICIENTS[4]
        + z * FDLIBM_COS_COEFFICIENTS[5])))));
    if ix < 0x3fd3_3333 return 1.0 - (0.5 * z - (z * r - x * y));

    qx: float64;
    if ix > 0x3fe9_0000 {
        qx = 0.28125;
    } else {
        qx = fdlibm_set_high_word(x, ix - 0x0020_0000);
        qx = fdlibm_set_low_word(qx, 0);
    }
    hz := 0.5 * z - qx;
    a := 1.0 - qx;
    return a - (hz - (z * r - x * y));
}

/*
 * Derived from Netlib FDLIBM 5.3 k_tan.c, corrected revision 1.5
 * (22 April 2004).
 * Copyright 2004 Sun Microsystems, Inc. All Rights Reserved.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_TAN_COEFFICIENTS :: float64.[
    0h3FD5_5555_5555_5563,
    0h3FC1_1111_1110_FE7A,
    0h3FAB_A1BA_1BB3_41FE,
    0h3F96_64F4_8406_D637,
    0h3F82_26E3_E96E_8493,
    0h3F6D_6D22_C956_0328,
    0h3F57_DBC8_FEE0_8315,
    0h3F43_44D8_F2F2_6501,
    0h3F30_26F7_1A8D_1068,
    0h3F14_7E88_A037_92A6,
    0h3F12_B80F_32F0_A7E9,
    0hBEF3_75CB_DB60_5373,
    0h3EFB_2A70_74BF_7AD4,
];
FDLIBM_PI_OVER_FOUR :: 0h3fe9_21fb_5444_2d18;
FDLIBM_PI_OVER_FOUR_LOW :: 0h3c81_a626_3314_5c07;

fdlibm_kernel_tan :: (x: float64, y: float64, iy: s32) -> float64 {
    hx := fdlibm_high_word(x);
    ix := hx & ~NUMERIC_SIGN32;
    if ix < 0x3e30_0000 {
        if ((ix | fdlibm_low_word(x)) | cast(u32) (iy + 1)) == 0 {
            return 1.0 / fdlibm_abs64(x);
        }
        if iy == 1 return x;

        z := x + y;
        w := z;
        z = fdlibm_set_low_word(z, 0);
        v := y - (z - x);
        t := -1.0 / w;
        a := t;
        t = fdlibm_set_low_word(t, 0);
        s := 1.0 + t * z;
        return t + a * (s + t * v);
    }

    if ix >= 0x3fe5_9428 {
        if (hx & NUMERIC_SIGN32) != 0 {
            x = -x;
            y = -y;
        }
        z := FDLIBM_PI_OVER_FOUR - x;
        w := FDLIBM_PI_OVER_FOUR_LOW - y;
        x = z + w;
        y = 0.0;
    }

    z := x * x;
    w := z * z;
    r := FDLIBM_TAN_COEFFICIENTS[1]
        + w * (FDLIBM_TAN_COEFFICIENTS[3]
        + w * (FDLIBM_TAN_COEFFICIENTS[5]
        + w * (FDLIBM_TAN_COEFFICIENTS[7]
        + w * (FDLIBM_TAN_COEFFICIENTS[9]
        + w * FDLIBM_TAN_COEFFICIENTS[11]))));
    v := z * (FDLIBM_TAN_COEFFICIENTS[2]
        + w * (FDLIBM_TAN_COEFFICIENTS[4]
        + w * (FDLIBM_TAN_COEFFICIENTS[6]
        + w * (FDLIBM_TAN_COEFFICIENTS[8]
        + w * (FDLIBM_TAN_COEFFICIENTS[10]
        + w * FDLIBM_TAN_COEFFICIENTS[12])))));
    s := z * x;
    r = y + z * (s * (r + v) + y);
    r += FDLIBM_TAN_COEFFICIENTS[0] * s;
    w = x + r;

    if ix >= 0x3fe5_9428 {
        v = cast(float64) iy;
        sign := 1 - cast(s32) ((hx >> 30) & 2);
        return cast(float64) sign * (v - 2.0 * (x - (w * w / (w + v) - r)));
    }
    if iy == 1 return w;

    t: float64 = ---;
    a: float64 = ---;
    z = fdlibm_set_low_word(w, 0);
    v = r - (z - x);
    t = -1.0 / w;
    a = t;
    t = fdlibm_set_low_word(t, 0);
    s = 1.0 + t * z;
    return t + a * (s + t * v);
}

// Outside the public sine/cosine domain both results coincide. The private
// reducer itself accepts the full finite binary64 range.
fdlibm_trig_special :: (x: float64) -> bool, float64 {
    class := numeric_class64(x);
    if class == .NAN return true, x;
    if class == .INFINITY return true, fdlibm_quiet_nan64();
    if fdlibm_abs64(x) > LOSSTH return true, 0.0;
    return false, 0.0;
}

fdlibm_sin_or_cos64 :: (x: float64, is_sine: bool) -> float64 {
    special, value := fdlibm_trig_special(x);
    if special return value;

    magnitude_high := fdlibm_high_word(x) & ~NUMERIC_SIGN32;
    if magnitude_high <= FDLIBM_PIO4_HIGH {
        if is_sine return fdlibm_kernel_sin(x, 0.0, false);
        return fdlibm_kernel_cos(x, 0.0);
    }

    n, y0, y1 := fdlibm_rem_pio2(x);
    quadrant := n & 3;
    if is_sine {
        if quadrant == 0 return fdlibm_kernel_sin(y0, y1, true);
        if quadrant == 1 return fdlibm_kernel_cos(y0, y1);
        if quadrant == 2 return -fdlibm_kernel_sin(y0, y1, true);
        return -fdlibm_kernel_cos(y0, y1);
    }
    if quadrant == 0 return fdlibm_kernel_cos(y0, y1);
    if quadrant == 1 return -fdlibm_kernel_sin(y0, y1, true);
    if quadrant == 2 return -fdlibm_kernel_cos(y0, y1);
    return fdlibm_kernel_sin(y0, y1, true);
}

#scope_module;

// Keep the scalar kernels' rounding schedules, sharing only the argument reduction.
fdlibm_sin_cos64 :: (x: float64) -> (sine: float64, cosine: float64) {
    special, value := fdlibm_trig_special(x);
    if special return value, value;

    magnitude_high := fdlibm_high_word(x) & ~NUMERIC_SIGN32;
    if magnitude_high <= FDLIBM_PIO4_HIGH {
        return fdlibm_kernel_sin(x, 0.0, false), fdlibm_kernel_cos(x, 0.0);
    }

    n, y0, y1 := fdlibm_rem_pio2(x);
    s := fdlibm_kernel_sin(y0, y1, true);
    c := fdlibm_kernel_cos(y0, y1);
    quadrant := n & 3;
    if quadrant == 0 return s, c;
    if quadrant == 1 return c, -s;
    if quadrant == 2 return -s, -c;
    return -c, s;
}

#scope_file;

fdlibm_tan_or_cot64 :: (x: float64, is_cotangent: bool) -> float64 {
    n, y0, y1 := fdlibm_rem_pio2(x);
    if (n & 1) == 0 {
        if is_cotangent return -fdlibm_kernel_tan(y0, y1, -1);
        return fdlibm_kernel_tan(y0, y1, 1);
    }
    if is_cotangent return -fdlibm_kernel_tan(y0, y1, 1);
    return fdlibm_kernel_tan(y0, y1, -1);
}

/*
 * Derived from Netlib FDLIBM 5.3 s_atan.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_ATAN_HIGH :: float64.[
    0h3fdd_ac67_0561_bb4f,
    0h3fe9_21fb_5444_2d18,
    0h3fef_730b_d281_f69b,
    0h3ff9_21fb_5444_2d18,
];
FDLIBM_ATAN_LOW :: float64.[
    0h3c7a_2b7f_222f_65e2,
    0h3c81_a626_3314_5c07,
    0h3c70_0788_7af0_cbbd,
    0h3c91_a626_3314_5c07,
];
FDLIBM_ATAN_COEFFICIENTS :: float64.[
    0h3fd5_5555_5555_550d,
    0hbfc9_9999_9998_ebc4,
    0h3fc2_4924_9200_83ff,
    0hbfbc_71c6_fe23_1671,
    0h3fb7_45cd_c54c_206e,
    0hbfb3_b0f2_af74_9a6d,
    0h3fb1_0d66_a0d0_3d51,
    0hbfad_de2d_52de_fd9a,
    0h3fa9_7b4b_2476_0deb,
    0hbfa2_b444_2c6a_6c2f,
    0h3f90_ad3a_e322_da11,
];

fdlibm_atan64 :: (x: float64) -> float64 {
    if x == 0.0 return x;

    high := fdlibm_high_word(x);
    ix := high & ~NUMERIC_SIGN32;
    if ix >= 0x4410_0000 {
        class := numeric_class64(x);
        if class == .NAN return x;
        if (high & NUMERIC_SIGN32) != 0 {
            return -(FDLIBM_ATAN_HIGH[3] + FDLIBM_ATAN_LOW[3]);
        }
        return FDLIBM_ATAN_HIGH[3] + FDLIBM_ATAN_LOW[3];
    }

    id := -1;
    if ix < 0x3fdc_0000 {
        if ix < 0x3e20_0000 return x;
    } else {
        x = fdlibm_abs64(x);
        if ix < 0x3ff3_0000 {
            if ix < 0x3fe6_0000 {
                id = 0;
                x = (2.0 * x - 1.0) / (2.0 + x);
            } else {
                id = 1;
                x = (x - 1.0) / (x + 1.0);
            }
        } else if ix < 0x4003_8000 {
            id = 2;
            x = (x - 1.5) / (1.0 + 1.5 * x);
        } else {
            id = 3;
            x = -1.0 / x;
        }
    }

    z := x * x;
    w := z * z;
    s1 := z * (FDLIBM_ATAN_COEFFICIENTS[0]
        + w * (FDLIBM_ATAN_COEFFICIENTS[2]
        + w * (FDLIBM_ATAN_COEFFICIENTS[4]
        + w * (FDLIBM_ATAN_COEFFICIENTS[6]
        + w * (FDLIBM_ATAN_COEFFICIENTS[8]
        + w * FDLIBM_ATAN_COEFFICIENTS[10])))));
    s2 := w * (FDLIBM_ATAN_COEFFICIENTS[1]
        + w * (FDLIBM_ATAN_COEFFICIENTS[3]
        + w * (FDLIBM_ATAN_COEFFICIENTS[5]
        + w * (FDLIBM_ATAN_COEFFICIENTS[7]
        + w * FDLIBM_ATAN_COEFFICIENTS[9]))));
    if id < 0 return x - x * (s1 + s2);

    z = FDLIBM_ATAN_HIGH[id] - ((x * (s1 + s2) - FDLIBM_ATAN_LOW[id]) - x);
    if (high & NUMERIC_SIGN32) != 0 return -z;
    return z;
}

/*
 * Derived from Netlib FDLIBM 5.3 e_atan2.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_ATAN2_PI_OVER_FOUR :: 0h3fe9_21fb_5444_2d18;
FDLIBM_ATAN2_PI_OVER_TWO :: 0h3ff9_21fb_5444_2d18;
FDLIBM_ATAN2_PI :: 0h4009_21fb_5444_2d18;
FDLIBM_ATAN2_PI_LOW :: 0h3ca1_a626_3314_5c07;
FDLIBM_ATAN2_TINY :: 1.0e-300;

fdlibm_atan2_64 :: (y: float64, x: float64) -> float64 {
    x_class := numeric_class64(x);
    y_class := numeric_class64(y);
    if x_class == .NAN return x;
    if y_class == .NAN return y;
    if x == 1.0 return fdlibm_atan64(y);

    x_negative := fdlibm_negative64(x);
    y_negative := fdlibm_negative64(y);
    m := cast(s32) (ifx y_negative then 1 else 0)
        | (cast(s32) (ifx x_negative then 1 else 0) << 1);

    if y_class == .ZERO {
        if m == 0 || m == 1 return y;
        if m == 2 return FDLIBM_ATAN2_PI + FDLIBM_ATAN2_TINY;
        return -FDLIBM_ATAN2_PI - FDLIBM_ATAN2_TINY;
    }
    if x_class == .ZERO {
        if y_negative return -FDLIBM_ATAN2_PI_OVER_TWO - FDLIBM_ATAN2_TINY;
        return FDLIBM_ATAN2_PI_OVER_TWO + FDLIBM_ATAN2_TINY;
    }

    if x_class == .INFINITY {
        if y_class == .INFINITY {
            if m == 0 return FDLIBM_ATAN2_PI_OVER_FOUR + FDLIBM_ATAN2_TINY;
            if m == 1 return -FDLIBM_ATAN2_PI_OVER_FOUR - FDLIBM_ATAN2_TINY;
            if m == 2 return 3.0 * FDLIBM_ATAN2_PI_OVER_FOUR + FDLIBM_ATAN2_TINY;
            return -3.0 * FDLIBM_ATAN2_PI_OVER_FOUR - FDLIBM_ATAN2_TINY;
        }
        if m == 0 return 0.0;
        if m == 1 return numeric_from_bits64(NUMERIC_SIGN64);
        if m == 2 return FDLIBM_ATAN2_PI + FDLIBM_ATAN2_TINY;
        return -FDLIBM_ATAN2_PI - FDLIBM_ATAN2_TINY;
    }
    if y_class == .INFINITY {
        if y_negative return -FDLIBM_ATAN2_PI_OVER_TWO - FDLIBM_ATAN2_TINY;
        return FDLIBM_ATAN2_PI_OVER_TWO + FDLIBM_ATAN2_TINY;
    }

    x_high := fdlibm_high_word(fdlibm_abs64(x));
    y_high := fdlibm_high_word(fdlibm_abs64(y));
    difference := cast(s32) y_high - cast(s32) x_high;
    k: s32;
    if difference >= 0 {
        k = difference / 0x0010_0000;
    } else {
        k = -((-difference + 0x000f_ffff) / 0x0010_0000);
    }

    z: float64;
    if k > 60 {
        z = FDLIBM_ATAN2_PI_OVER_TWO + 0.5 * FDLIBM_ATAN2_PI_LOW;
    } else if x_negative && k < -60 {
        z = 0.0;
    } else {
        z = fdlibm_atan64(fdlibm_abs64(y / x));
    }

    if m == 0 return z;
    if m == 1 return numeric_from_bits64(numeric_bits64(z) ^ NUMERIC_SIGN64);
    if m == 2 return FDLIBM_ATAN2_PI - (z - FDLIBM_ATAN2_PI_LOW);
    return (z - FDLIBM_ATAN2_PI_LOW) - FDLIBM_ATAN2_PI;
}

/*
 * Derived from Netlib FDLIBM 5.3 e_asin.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
/*
 * Derived from Netlib FDLIBM 5.3 e_acos.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_ASIN_PIO2_HIGH :: 0h3ff9_21fb_5444_2d18;
FDLIBM_ASIN_PIO2_LOW :: 0h3c91_a626_3314_5c07;
FDLIBM_ASIN_PIO4_HIGH :: 0h3fe9_21fb_5444_2d18;
FDLIBM_ASIN_PS :: float64.[
    0h3fc5_5555_5555_5555,
    0hbfd4_d612_03eb_6f7d,
    0h3fc9_c155_0e88_4455,
    0hbfa4_8228_b568_8f3b,
    0h3f49_efe0_7501_b288,
    0h3f02_3de1_0dfd_f709,
];
FDLIBM_ASIN_QS :: float64.[
    0hc003_3a27_1c8a_2d4b,
    0h4000_2ae5_9c59_8ac8,
    0hbfe6_066c_1b8d_0159,
    0h3fb3_b8c5_b12e_9282,
];
FDLIBM_ACOS_PI :: 0h4009_21fb_5444_2d18;

fdlibm_asin_ratio :: (t: float64) -> float64 {
    p := t * (FDLIBM_ASIN_PS[0]
        + t * (FDLIBM_ASIN_PS[1]
        + t * (FDLIBM_ASIN_PS[2]
        + t * (FDLIBM_ASIN_PS[3]
        + t * (FDLIBM_ASIN_PS[4]
        + t * FDLIBM_ASIN_PS[5])))));
    q := 1.0 + t * (FDLIBM_ASIN_QS[0]
        + t * (FDLIBM_ASIN_QS[1]
        + t * (FDLIBM_ASIN_QS[2]
        + t * FDLIBM_ASIN_QS[3])));
    return p / q;
}

fdlibm_asin64 :: (x: float64) -> float64 {
    high := fdlibm_high_word(x);
    ix := high & ~NUMERIC_SIGN32;
    if ix >= 0x3ff0_0000 {
        if ix == 0x3ff0_0000 && fdlibm_low_word(x) == 0 {
            return x * FDLIBM_ASIN_PIO2_HIGH + x * FDLIBM_ASIN_PIO2_LOW;
        }
        return fdlibm_quiet_nan64();
    }

    if ix < 0x3fe0_0000 {
        if ix < 0x3e40_0000 return x;
        t := x * x;
        return x + x * fdlibm_asin_ratio(t);
    }

    w := 1.0 - fdlibm_abs64(x);
    t := w * 0.5;
    p := t * (FDLIBM_ASIN_PS[0]
        + t * (FDLIBM_ASIN_PS[1]
        + t * (FDLIBM_ASIN_PS[2]
        + t * (FDLIBM_ASIN_PS[3]
        + t * (FDLIBM_ASIN_PS[4]
        + t * FDLIBM_ASIN_PS[5])))));
    q := 1.0 + t * (FDLIBM_ASIN_QS[0]
        + t * (FDLIBM_ASIN_QS[1]
        + t * (FDLIBM_ASIN_QS[2]
        + t * FDLIBM_ASIN_QS[3])));
    s := numeric_sqrt64(t);
    result: float64;
    if ix >= 0x3fef_3333 {
        w = p / q;
        result = FDLIBM_ASIN_PIO2_HIGH
            - (2.0 * (s + s * w) - FDLIBM_ASIN_PIO2_LOW);
    } else {
        w = s;
        high_s := fdlibm_set_low_word(w, 0);
        c := (t - high_s * high_s) / (s + high_s);
        r := p / q;
        p = 2.0 * s * r - (FDLIBM_ASIN_PIO2_LOW - 2.0 * c);
        q = FDLIBM_ASIN_PIO4_HIGH - 2.0 * high_s;
        result = FDLIBM_ASIN_PIO4_HIGH - (p - q);
    }

    if (high & NUMERIC_SIGN32) != 0 return -result;
    return result;
}

fdlibm_acos64 :: (x: float64) -> float64 {
    high := fdlibm_high_word(x);
    ix := high & ~NUMERIC_SIGN32;
    if ix >= 0x3ff0_0000 {
        if ix == 0x3ff0_0000 && fdlibm_low_word(x) == 0 {
            if (high & NUMERIC_SIGN32) == 0 return 0.0;
            return FDLIBM_ACOS_PI + 2.0 * FDLIBM_ASIN_PIO2_LOW;
        }
        return fdlibm_quiet_nan64();
    }

    if ix < 0x3fe0_0000 {
        if ix <= 0x3c60_0000 return FDLIBM_ASIN_PIO2_HIGH + FDLIBM_ASIN_PIO2_LOW;
        z := x * x;
        r := fdlibm_asin_ratio(z);
        return FDLIBM_ASIN_PIO2_HIGH - (x - (FDLIBM_ASIN_PIO2_LOW - x * r));
    }

    if (high & NUMERIC_SIGN32) != 0 {
        z := (1.0 + x) * 0.5;
        s := numeric_sqrt64(z);
        r := fdlibm_asin_ratio(z) * s - FDLIBM_ASIN_PIO2_LOW;
        return FDLIBM_ACOS_PI - 2.0 * (s + r);
    }

    z := (1.0 - x) * 0.5;
    s := numeric_sqrt64(z);
    high_s := fdlibm_set_low_word(s, 0);
    c := (z - high_s * high_s) / (s + high_s);
    r := fdlibm_asin_ratio(z);
    w := r * s + c;
    return 2.0 * (high_s + w);
}

/*
 * Derived from Netlib FDLIBM 5.3 e_exp.c, revision 1.6 (22 April 2004).
 * Copyright (C) 2004 by Sun Microsystems, Inc. All rights reserved.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_EXP_OVERFLOW_BOUND :: 0h4086_2e42_fefa_39ef;
FDLIBM_EXP_UNDERFLOW_BOUND :: 0hc087_4910_d52d_3051;
FDLIBM_EXP_LN2_HIGH :: 0h3fe6_2e42_fee0_0000;
FDLIBM_EXP_LN2_LOW :: 0h3dea_39ef_3579_3c76;
FDLIBM_EXP_INV_LN2 :: 0h3ff7_1547_652b_82fe;
FDLIBM_EXP_COEFFICIENTS :: float64.[
    0h3fc5_5555_5555_553e,
    0hbf66_c16c_16be_bd93,
    0h3f11_566a_af25_de2c,
    0hbebb_bd41_c5d2_6bf1,
    0h3e66_3769_72be_a4d0,
];

fdlibm_exp64 :: (x: float64) -> float64 {
    high := fdlibm_high_word(x);
    magnitude_high := high & ~NUMERIC_SIGN32;
    negative := (high & NUMERIC_SIGN32) != 0;
    if magnitude_high >= FDLIBM_HIGH_EXPONENT_MASK {
        class := numeric_class64(x);
        if class == .NAN return x;
        if negative return 0.0;
        return x;
    }

    if magnitude_high >= 0x4086_2e42 {
        if x > FDLIBM_EXP_OVERFLOW_BOUND return FLOAT64_INFINITY;
        if x < FDLIBM_EXP_UNDERFLOW_BOUND return 0.0;
    }

    k: s32 = 0;
    hi: float64 = 0.0;
    lo: float64 = 0.0;
    if magnitude_high > 0x3fd6_2e42 {
        if magnitude_high < 0x3ff0_a2b2 {
            if negative {
                hi = x + FDLIBM_EXP_LN2_HIGH;
                lo = -FDLIBM_EXP_LN2_LOW;
                k = -1;
            } else {
                hi = x - FDLIBM_EXP_LN2_HIGH;
                lo = FDLIBM_EXP_LN2_LOW;
                k = 1;
            }
        } else {
            half: float64 = ifx negative then -0.5 else 0.5;
            k = cast(s32) (FDLIBM_EXP_INV_LN2 * x + half);
            t := cast(float64) k;
            hi = x - t * FDLIBM_EXP_LN2_HIGH;
            lo = t * FDLIBM_EXP_LN2_LOW;
        }
        x = hi - lo;
    } else if magnitude_high < 0x3e30_0000 {
        // The C source performs huge+x solely to raise the unpromised inexact
        // flag; its value path is always 1+x for this finite tiny interval.
        return 1.0 + x;
    } else {
        k = 0;
    }

    t := x * x;
    c := x - t * (FDLIBM_EXP_COEFFICIENTS[0]
        + t * (FDLIBM_EXP_COEFFICIENTS[1]
        + t * (FDLIBM_EXP_COEFFICIENTS[2]
        + t * (FDLIBM_EXP_COEFFICIENTS[3]
        + t * FDLIBM_EXP_COEFFICIENTS[4]))));

    if k == 0 return 1.0 - ((x * c) / (c - 2.0) - x);
    y := 1.0 - ((lo - (x * c) / (2.0 - c)) - hi);
    // The shared scaler replaces FDLIBM's two-step subnormal path, rounding
    // once at the final subnormal boundary.
    return numeric_ldexp64(y, k);
}

/*
 * Derived from Netlib FDLIBM e_log.c (revision 1.3, 18 January 1995).
 * Copyright (C) 1993 by Sun Microsystems, Inc. All rights reserved.
 * Developed at SunSoft, a Sun Microsystems, Inc. business.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_LOG_LN2_HIGH :: 0h3fe6_2e42_fee0_0000;
FDLIBM_LOG_LN2_LOW :: 0h3dea_39ef_3579_3c76;
FDLIBM_LOG_COEFFICIENTS :: float64.[
    0h3fe5_5555_5555_5593,
    0h3fd9_9999_9997_fa04,
    0h3fd2_4924_9422_9359,
    0h3fcc_71c5_1d8e_78af,
    0h3fc7_4664_96cb_03de,
    0h3fc3_9a09_d078_c69f,
    0h3fc2_f112_df3e_5244,
];

fdlibm_log64 :: (x: float64) -> float64 {
    exponent: s32 = 0;
    mantissa: float64;
    mantissa, exponent = numeric_frexp64(x);
    exponent -= 1;
    mantissa *= 2.0;

    hx := fdlibm_high_word(mantissa);
    fraction_high := hx & FDLIBM_HIGH_FRACTION_MASK;
    i: s32 = cast(s32) ((fraction_high + 0x0009_5f64) & 0x0010_0000);
    mantissa = fdlibm_set_high_word(
        mantissa,
        fraction_high | (cast(u32) i ^ 0x3ff0_0000)
    );
    exponent += i >> 20;
    hx = fraction_high;
    f := mantissa - 1.0;

    if (FDLIBM_HIGH_FRACTION_MASK & (2 + hx)) < 3 {
        if f == 0.0 {
            if exponent == 0 return 0.0;
            dk := cast(float64) exponent;
            return dk * FDLIBM_LOG_LN2_HIGH + dk * FDLIBM_LOG_LN2_LOW;
        }
        r := f * f * (0.5 - 0.33333333333333333 * f);
        if exponent == 0 return f - r;
        dk := cast(float64) exponent;
        return dk * FDLIBM_LOG_LN2_HIGH - ((r - dk * FDLIBM_LOG_LN2_LOW) - f);
    }

    s := f / (2.0 + f);
    dk := cast(float64) exponent;
    z := s * s;
    w := z * z;
    t1 := w * (FDLIBM_LOG_COEFFICIENTS[1]
        + w * (FDLIBM_LOG_COEFFICIENTS[3]
        + w * FDLIBM_LOG_COEFFICIENTS[5]));
    t2 := z * (FDLIBM_LOG_COEFFICIENTS[0]
        + w * (FDLIBM_LOG_COEFFICIENTS[2]
        + w * (FDLIBM_LOG_COEFFICIENTS[4]
        + w * FDLIBM_LOG_COEFFICIENTS[6])));
    i = cast(s32) hx - 0x0006_147a;
    j := 0x0006_b851 - cast(s32) hx;
    r := t2 + t1;
    if (i | j) > 0 {
        hfsq := 0.5 * f * f;
        if exponent == 0 return f - (hfsq - s * (hfsq + r));
        return dk * FDLIBM_LOG_LN2_HIGH
            - ((hfsq - (s * (hfsq + r) + dk * FDLIBM_LOG_LN2_LOW)) - f);
    }
    if exponent == 0 return f - s * (f - r);
    return dk * FDLIBM_LOG_LN2_HIGH - ((s * (f - r) - dk * FDLIBM_LOG_LN2_LOW) - f);
}

/*
 * Derived from Netlib FDLIBM 5.3 e_pow.c, corrected revision 1.5
 * (22 April 2004). The C word-aliasing and standards-wrapper code is not used.
 * Copyright (C) 2004 by Sun Microsystems, Inc. All rights reserved.
 * Permission to use, copy, modify, and distribute this software is freely
 * granted, provided that this notice is preserved.
 */
FDLIBM_POW_BASES :: float64.[1.0, 1.5];
FDLIBM_POW_DELTA_HIGH :: float64.[
    0.0,
    0h3fe2_b803_4000_0000,
];
FDLIBM_POW_DELTA_LOW :: float64.[
    0.0,
    0h3e4c_fdeb_43cf_d006,
];
FDLIBM_POW_LOG_COEFFICIENTS :: float64.[
    0h3fe3_3333_3333_3303,
    0h3fdb_6db6_db6f_abff,
    0h3fd5_5555_518f_264d,
    0h3fd1_7460_a91d_4101,
    0h3fcd_864a_93c9_db65,
    0h3fca_7e28_4a45_4eef,
];
FDLIBM_POW_EXP_COEFFICIENTS :: float64.[
    0h3fc5_5555_5555_553e,
    0hbf66_c16c_16be_bd93,
    0h3f11_566a_af25_de2c,
    0hbebb_bd41_c5d2_6bf1,
    0h3e66_3769_72be_a4d0,
];
FDLIBM_POW_LN2 :: 0h3fe6_2e42_fefa_39ef;
FDLIBM_POW_LN2_HIGH :: 0h3fe6_2e43_0000_0000;
FDLIBM_POW_LN2_LOW :: 0hbe20_5c61_0ca8_6c39;
FDLIBM_POW_OVERFLOW_TAIL :: 8.0085662595372944372e-17;
FDLIBM_POW_CP :: 0h3fee_c709_dc3a_03fd;
FDLIBM_POW_CP_HIGH :: 0h3fee_c709_e000_0000;
FDLIBM_POW_CP_LOW :: 0hbe3e_2fe0_145b_01f5;
FDLIBM_POW_INV_LN2 :: 0h3ff7_1547_652b_82fe;
FDLIBM_POW_INV_LN2_HIGH :: 0h3ff7_1547_6000_0000;
FDLIBM_POW_INV_LN2_LOW :: 0h3e54_ae0b_f85d_df44;

fdlibm_pow_positive64 :: (x: float64, y: float64) -> float64 {
    high_x := fdlibm_high_word(x);
    high_y := fdlibm_high_word(y);
    ix := high_x & ~NUMERIC_SIGN32;
    iy := high_y & ~NUMERIC_SIGN32;
    y_negative := (high_y & NUMERIC_SIGN32) != 0;
    t1: float64 = ---;
    t2: float64 = ---;
    t: float64 = ---;
    u: float64 = ---;
    v: float64 = ---;
    w: float64 = ---;

    if iy > 0x41e0_0000 {
        if iy > 0x43f0_0000 {
            if ix <= 0x3fef_ffff {
                if y_negative return FLOAT64_INFINITY;
                return 0.0;
            }
            if ix >= 0x3ff0_0000 {
                if y_negative return 0.0;
                return FLOAT64_INFINITY;
            }
        }
        if ix < 0x3fef_ffff {
            if y_negative return FLOAT64_INFINITY;
            return 0.0;
        }
        if ix > 0x3ff0_0000 {
            if y_negative return 0.0;
            return FLOAT64_INFINITY;
        }

        t = x - 1.0;
        w = (t * t) * (0.5 - t * (0.3333333333333333333333 - t * 0.25));
        u = FDLIBM_POW_INV_LN2_HIGH * t;
        v = t * FDLIBM_POW_INV_LN2_LOW - w * FDLIBM_POW_INV_LN2;
        t1 = u + v;
        t1 = fdlibm_set_low_word(t1, 0);
        t2 = v - (t1 - u);
    } else {
        ss: float64;
        s2: float64;
        s_h: float64;
        s_l: float64;
        t_h: float64;
        t_l: float64;
        n: s32 = 0;

        if ix < 0x0010_0000 {
            x = numeric_ldexp64(x, 53);
            n -= 53;
            ix = fdlibm_high_word(x);
        }
        n += cast(s32) (ix >> 20) - 0x3ff;
        j := ix & FDLIBM_HIGH_FRACTION_MASK;
        ix = j | 0x3ff0_0000;
        k: s32;
        if j <= 0x0003_988e {
            k = 0;
        } else if j < 0x000b_b67a {
            k = 1;
        } else {
            k = 0;
            n += 1;
            ix -= 0x0010_0000;
        }
        x = fdlibm_set_high_word(x, ix);

        u = x - FDLIBM_POW_BASES[k];
        v = 1.0 / (x + FDLIBM_POW_BASES[k]);
        ss = u * v;
        s_h = fdlibm_set_low_word(ss, 0);
        t_h = 0.0;
        t_h = fdlibm_set_high_word(
            t_h,
            ((ix >> 1) | 0x2000_0000) + 0x0008_0000 + cast(u32) (k * 0x0004_0000)
        );
        t_l = x - (t_h - FDLIBM_POW_BASES[k]);
        s_l = v * ((u - s_h * t_h) - s_h * t_l);

        s2 = ss * ss;
        r := s2 * s2 * (FDLIBM_POW_LOG_COEFFICIENTS[0]
            + s2 * (FDLIBM_POW_LOG_COEFFICIENTS[1]
            + s2 * (FDLIBM_POW_LOG_COEFFICIENTS[2]
            + s2 * (FDLIBM_POW_LOG_COEFFICIENTS[3]
            + s2 * (FDLIBM_POW_LOG_COEFFICIENTS[4]
            + s2 * FDLIBM_POW_LOG_COEFFICIENTS[5])))));
        r += s_l * (s_h + ss);
        s2 = s_h * s_h;
        t_h = 3.0 + s2 + r;
        t_h = fdlibm_set_low_word(t_h, 0);
        t_l = r - ((t_h - 3.0) - s2);
        u = s_h * t_h;
        v = s_l * t_h + t_l * ss;
        log_product_high := u + v;
        log_product_high = fdlibm_set_low_word(log_product_high, 0);
        log_product_low := v - (log_product_high - u);
        z_h := FDLIBM_POW_CP_HIGH * log_product_high;
        z_l := FDLIBM_POW_CP_LOW * log_product_high + log_product_low * FDLIBM_POW_CP
            + FDLIBM_POW_DELTA_LOW[k];
        t = cast(float64) n;
        t1 = (((z_h + z_l) + FDLIBM_POW_DELTA_HIGH[k]) + t);
        t1 = fdlibm_set_low_word(t1, 0);
        t2 = z_l - (((t1 - t) - FDLIBM_POW_DELTA_HIGH[k]) - z_h);
    }

    y1 := fdlibm_set_low_word(y, 0);
    p_l := (y - y1) * t1 + y * t2;
    p_h := y1 * t1;
    z := p_l + p_h;
    high_z := fdlibm_high_word(z);
    low_z := fdlibm_low_word(z);

    if (high_z & NUMERIC_SIGN32) == 0 && high_z >= 0x4090_0000 {
        if high_z != 0x4090_0000 || low_z != 0 return FLOAT64_INFINITY;
        if p_l + FDLIBM_POW_OVERFLOW_TAIL > z - p_h return FLOAT64_INFINITY;
    } else if (high_z & ~NUMERIC_SIGN32) >= 0x4090_cc00 {
        if high_z != 0xc090_cc00 || low_z != 0 return 0.0;
        if p_l <= z - p_h return 0.0;
    }

    magnitude_z := high_z & ~NUMERIC_SIGN32;
    k := cast(s32) (magnitude_z >> 20) - 0x3ff;
    n: s32 = 0;
    if magnitude_z > 0x3fe0_0000 {
        half_unit := 0x0010_0000 >> cast(u64) (k + 1);
        rounded_high := high_z + half_unit;
        new_k := cast(s32) ((rounded_high & ~NUMERIC_SIGN32) >> 20) - 0x3ff;
        t = 0.0;
        t_high: u32 =
            cast(u32) (rounded_high & ~(FDLIBM_HIGH_FRACTION_MASK >> cast(u64) new_k));
        t = fdlibm_set_high_word(t, t_high);
        n = cast(s32) (((rounded_high & FDLIBM_HIGH_FRACTION_MASK) | 0x0010_0000)
            >> cast(u64) (20 - new_k));
        if (high_z & NUMERIC_SIGN32) != 0 n = -n;
        p_h -= t;
    }

    t = p_l + p_h;
    t = fdlibm_set_low_word(t, 0);
    u = t * FDLIBM_POW_LN2_HIGH;
    v = (p_l - (t - p_h)) * FDLIBM_POW_LN2 + t * FDLIBM_POW_LN2_LOW;
    z = u + v;
    w = v - (z - u);
    t = z * z;
    t1 = z - t * (FDLIBM_POW_EXP_COEFFICIENTS[0]
        + t * (FDLIBM_POW_EXP_COEFFICIENTS[1]
        + t * (FDLIBM_POW_EXP_COEFFICIENTS[2]
        + t * (FDLIBM_POW_EXP_COEFFICIENTS[3]
        + t * FDLIBM_POW_EXP_COEFFICIENTS[4]))));
    r := (z * t1) / (t1 - 2.0) - (w + z * w);
    z = 1.0 - (r - z);
    return numeric_ldexp64(z, n);
}

fdlibm_integer_parity64 :: (value: float64) -> (is_integer: bool, is_odd: bool) {
    class := numeric_class64(value);
    if class == .ZERO return true, false;
    if class != .NORMAL return false, false;

    magnitude := numeric_bits64(value) & ~NUMERIC_SIGN64;
    exponent := cast(s32) ((magnitude & NUMERIC_EXP64) >> 52) - 1023;
    if exponent < 0 return false, false;
    if exponent >= 53 return true, false;

    significand := (magnitude & NUMERIC_FRAC64) | (NUMERIC_FRAC64 + 1);
    if exponent == 52 return true, (significand & 1) != 0;

    shift := cast(u64) (52 - exponent);
    fraction_mask := (cast(u64) 1 << shift) - 1;
    if (significand & fraction_mask) != 0 return false, false;
    return true, ((significand >> shift) & 1) != 0;
}

// Preserve the adopted reference's ordered exceptional-value and
// domain policies while keeping the FDLIBM value algorithm private.
fdlibm_pow_public64 :: (x: float64, y: float64) -> float64 {
    if numeric_class64(y) == .ZERO return 1.0;

    x_class := numeric_class64(x);
    y_class := numeric_class64(y);
    if x_class == .NAN return x;
    if y_class == .NAN return y;
    if y == 1.0 return x;

    x_magnitude := fdlibm_abs64(x);
    y_negative := fdlibm_negative64(y);
    if y_class == .INFINITY && x_magnitude == 1.0 {
        Basic.log_error("Invalid arguments to pow(): (%, %)\n", x, y);
        return fdlibm_quiet_nan64();
    }
    if x == 1.0 return 1.0;
    if y_class == .INFINITY {
        if x_magnitude > 1.0 {
            if y_negative return 0.0;
            return FLOAT64_INFINITY;
        }
        if y_negative return FLOAT64_INFINITY;
        return 0.0;
    }

    is_integer, is_odd := fdlibm_integer_parity64(y);
    negative_result := fdlibm_negative64(x) && is_odd;

    if x_class == .ZERO {
        if y_negative {
            if negative_result return -FLOAT64_INFINITY;
            return FLOAT64_INFINITY;
        }
        if negative_result return numeric_from_bits64(NUMERIC_SIGN64);
        return 0.0;
    }
    if x_class == .INFINITY {
        if y_negative {
            if negative_result return numeric_from_bits64(NUMERIC_SIGN64);
            return 0.0;
        }
        if negative_result return -FLOAT64_INFINITY;
        return FLOAT64_INFINITY;
    }

    if fdlibm_negative64(x) && !is_integer {
        Basic.log_error("Invalid arguments to pow(): (%, %)\n", x, y);
        return fdlibm_quiet_nan64();
    }

    if x_magnitude == 1.0 {
        if negative_result return -1.0;
        return 1.0;
    }

    magnitude_result: float64;
    if y == 2.0 {
        magnitude_result = x_magnitude * x_magnitude;
    } else if y == 0.5 {
        magnitude_result = numeric_sqrt64(x_magnitude);
    } else if y == -1.0 {
        magnitude_result = 1.0 / x_magnitude;
    } else {
        magnitude_result = fdlibm_pow_positive64(x_magnitude, y);
    }
    if negative_result return -magnitude_result;
    return magnitude_result;
}

fdlibm_tan_cot_public64 :: (x: float64, is_cotangent: bool) -> float64 {
    if is_cotangent && x == 0.0 {
        Basic.log_error("Invalid argument to cot(): %\n", x);
        return FLOAT64_INFINITY;
    }

    class := numeric_class64(x);
    if class == .NAN return x;
    if class == .INFINITY {
        if is_cotangent {
            // Nonfinite cotangent input is a logged invalid value.
            Basic.log_error("Invalid argument to cot(): %\n", x);
        } else {
            Basic.log_error("Invalid argument to tan(): %\n", x);
        }
        return fdlibm_quiet_nan64();
    }

    magnitude := fdlibm_abs64(x);
    // This cotangent's reciprocal is outside binary64 range; bypass
    // the compensation path that would otherwise combine infinity with zero.
    if is_cotangent && magnitude <= 0h0004_0000_0000_0000 {
        if fdlibm_negative64(x) return -FLOAT64_INFINITY;
        return FLOAT64_INFINITY;
    }
    // Report total loss above LOSSTH independently of
    // the complete private range reducer.
    if magnitude > LOSSTH {
        name := ifx is_cotangent then "cot" else "tan";
        Basic.log_error("Argument to %() is too high: %\n", name, magnitude);
        return 0.0;
    }
    return fdlibm_tan_or_cot64(x, is_cotangent);
}

fdlibm_asin_acos_public64 :: (x: float64, is_arcsine: bool) -> float64 {
    if numeric_class64(x) == .NAN return x;

    magnitude := fdlibm_abs64(x);
    // Clamp small dot-product overshoots at the endpoints;
    // the mathematical kernels below accept only the closed unit interval.
    if magnitude > 1.0 {
        if magnitude <= ASIN_AND_ACOS_ERROR_REPORTING_LIMIT {
            if fdlibm_negative64(x) {
                x = -1.0;
            } else {
                x = 1.0;
            }
        } else {
            if is_arcsine {
                Basic.log_error("Argument to asin() is out of range: %\n", x);
            } else {
                Basic.log_error("Argument to acos() is out of range: %\n", x);
            }
            return fdlibm_quiet_nan64();
        }
    }

    if is_arcsine return fdlibm_asin64(x);
    return fdlibm_acos64(x);
}

#scope_export;

DP1 :: 7.85398125648498535156E-1;
DP2 :: 3.77489470793079817668E-8;
DP3 :: 2.69515142907905952645E-15;
// The boundary itself remains in range.
LOSSTH : float64 : 1.073741824e9;
SQRT2 :: 1.41421356237309504880;
SQRTH :: 0.70710678118654752440;
ASIN_AND_ACOS_ERROR_REPORTING_LIMIT :: 1.000001;

Clamp :: inline (pointer: *$T, low: T, high: T) {
    if pointer.* < low pointer.* = low;
    if pointer.* > high pointer.* = high;
} @NoProfile

abs :: inline (x: int) -> int {
    if x < 0 return -x;
    return x;
}

abs :: inline (x: s32) -> s32 {
    if x < 0 return -x;
    return x;
}

abs :: inline (x: float64) -> float64 {
    return fdlibm_abs64(x);
}

abs :: inline (x: float32) -> float32 {
    return numeric_from_bits32(numeric_bits32(x) & ~NUMERIC_SIGN32);
}

is_nan_is_inf :: (x: float64) -> (isnan: bool, isinf: bool) {
    class := numeric_class64(x);
    return class == .NAN, class == .INFINITY;
}

isnan :: (x: float64) -> bool {
    return numeric_class64(x) == .NAN;
}

isinf :: (x: float64) -> bool {
    return numeric_class64(x) == .INFINITY;
}

is_finite :: (x: float64) -> bool {
    class := numeric_class64(x);
    return class != .INFINITY && class != .NAN;
}

is_nan_is_inf :: (x: float32) -> (isnan: bool, isinf: bool) {
    class := numeric_class32(x);
    return class == .NAN, class == .INFINITY;
}

isnan :: (x: float32) -> bool {
    return numeric_class32(x) == .NAN;
}

isinf :: (x: float32) -> bool {
    return numeric_class32(x) == .INFINITY;
}

is_finite :: (x: float) -> bool {
    class := numeric_class32(x);
    return class != .INFINITY && class != .NAN;
}

frac :: inline (x: $T) -> T
#modify {
    return T == float32 || T == float64;
} {
    return x - floor(x);
}

fmod_cycling :: inline (x: float64, y: float64) -> float64 {
    return fdlibm_fmod_cycling64(x, y);
}

fmod_cycling :: inline (x: float, divisor: float) -> float {
    return cast(float) fdlibm_fmod_cycling64(cast(float64) x, cast(float64) divisor);
}

half_to_float :: (h: u16) -> float {
    return Half.float16_to_float32(h);
}

sin :: (x: float32) -> float32 {
    return cast(float32) fdlibm_sin_or_cos64(cast(float64) x, true);
}

sin :: (x: float64) -> float64 {
    return fdlibm_sin_or_cos64(x, true);
}

cos :: (x: float32) -> float32 {
    return cast(float32) fdlibm_sin_or_cos64(cast(float64) x, false);
}

cos :: (x: float64) -> float64 {
    return fdlibm_sin_or_cos64(x, false);
}

sin_or_cos :: (x: float64, $IS_SIN: bool) -> float64 {
    return fdlibm_sin_or_cos64(x, IS_SIN);
}

tan :: inline (theta: float) -> float {
    return cast(float) fdlibm_tan_cot_public64(cast(float64) theta, false);
}

tan :: (x: float64) -> float64 {
    if x == 0.0 return x;
    return fdlibm_tan_cot_public64(x, false);
}

cot :: (x: float64) -> float64 {
    return fdlibm_tan_cot_public64(x, true);
}

asin :: inline (theta: float) -> float {
    return cast(float) fdlibm_asin_acos_public64(cast(float64) theta, true);
}

asin :: (x: float64) -> float64 {
    return fdlibm_asin_acos_public64(x, true);
}

acos :: inline (theta: float) -> float {
    return cast(float) fdlibm_asin_acos_public64(cast(float64) theta, false);
}

acos :: (x: float64) -> float64 {
    return fdlibm_asin_acos_public64(x, false);
}

atan :: inline (x: float64) -> float64 {
    return fdlibm_atan64(x);
}

atan :: inline (y: float32) -> float32 {
    return cast(float32) fdlibm_atan64(cast(float64) y);
}

atan2 :: (y: float, x: float) -> float {
    return cast(float) fdlibm_atan2_64(cast(float64) y, cast(float64) x);
}

atan2 :: (y: float64, x: float64) -> float64 {
    return fdlibm_atan2_64(y, x);
}

sqrt :: inline (x: float) -> float {
    if x < 0 {
        Basic.log_error("Invalid argument to sqrt: %\n", x);
        return 0;
    }
    return numeric_sqrt32(x);
}

sqrt :: (x: float64) -> float64 {
    if x < 0 {
        Basic.log_error("Invalid argument to sqrt: %\n", x);
        return 0;
    }
    return numeric_sqrt64(x);
}

exp :: inline (x: float) -> float {
    return cast(float) exp(cast(float64) x);
}

exp :: (x: float64) -> float64 {
    return fdlibm_exp64(x);
}

log :: inline (x: float) -> float {
    return cast(float) log(cast(float64) x);
}

log :: (x: float64) -> float64 {
    class := numeric_class64(x);
    if class == .NAN return x;
    if class == .INFINITY {
        if !fdlibm_negative64(x) return x;
        // Negative infinity follows the negative finite domain policy.
        Basic.log_error("Invalid argument to log(): %\n", x);
        return fdlibm_quiet_nan64();
    }
    if class == .ZERO {
        Basic.log_error("Invalid argument to log(): %\n", x);
        return -FLOAT64_INFINITY;
    }
    if fdlibm_negative64(x) {
        Basic.log_error("Invalid argument to log(): %\n", x);
        return fdlibm_quiet_nan64();
    }
    return fdlibm_log64(x);
}

pow :: inline (x: float, power: float) -> float {
    return cast(float) fdlibm_pow_public64(cast(float64) x, cast(float64) power);
}

pow :: (x: float64, y: float64) -> float64 {
    return fdlibm_pow_public64(x, y);
}

floor :: (x: float64) -> float64 {
    return fdlibm_floor64(x);
}

floor :: (f: float) -> float {
    return cast(float) fdlibm_floor64(cast(float64) f);
}

ceil :: (x: float64) -> float64 {
    return fdlibm_ceil64(x);
}

ceil :: (f: float) -> float {
    return cast(float) fdlibm_ceil64(cast(float64) f);
}

// Round halfway cases away from zero.
round :: (value: float) -> float {
    return cast(float) fdlibm_round64(cast(float64) value);
}

round :: (value: float64) -> float64 {
    return fdlibm_round64(value);
}

frexp :: (x: float64) -> (result: float64, pow2: s32) {
    mantissa, exponent := numeric_frexp64(x);
    return mantissa, exponent;
}

ldexp :: (x: float64, pw2: s32) -> float64 {
    return numeric_ldexp64(x, pw2);
}

reduc :: (x: float64) -> float64 {
    class := numeric_class64(x);
    // Nonfinite values pass through, while large values already lie
    // on the one-sixteenth grid and must bypass a potentially overflowing scale.
    if class == .ZERO || class == .INFINITY || class == .NAN return x;
    if (fdlibm_high_word(fdlibm_abs64(x)) & ~NUMERIC_SIGN32) >= 0x42f0_0000 return x;
    return numeric_ldexp64(fdlibm_floor64(x * 16.0), -4);
}

saturate :: (f: float) -> float {
    return clamp(f, 0.0, 1.0);
}

saturate :: (f: float64) -> float64 {
    return clamp(f, 0.0, 1.0);
}

square :: (a: $T) -> T {
    return a * a;
}
