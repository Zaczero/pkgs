#load "../Basic/Float_Conversion.jai";
#scope_module;

// The lexer accepts radix prefixes and underscores; overflow denotes infinity
// rather than Basic's failed conversion. Rounding itself belongs to the core.
rounded_float :: (mantissa: string, radix: int, exponent: int, small: u64, fits: bool) -> float64 {
    if fits && small <= 0x20000000000000 && radix == 10 && exponent >= -22 && exponent <= 22 {
        return float_short_decimal(small, exponent);
    }
    numerator: Float_Integer;
    kept := 0; sticky := false;
    limit := ifx radix == 16 then 16 else FLOAT_DIGITS;
    for c: mantissa {
        d := hex_digit(c); if d >= radix continue;
        if kept == 0 && d == 0 continue;
        if kept == limit {
            exponent += ifx radix == 16 then 4 else 1;
            if d != 0 sticky = true;
        } else {
            float_mul_add(*numerator,cast(u32)radix,cast(u32)d); kept += 1;
        }
    }
    if kept == 0 return 0;
    encoding: u64; ok: bool;
    INFINITY_BITS :: 0x7ff0000000000000;
    if radix == 10 {
        order := exponent+kept-1;
        if order > 308 { encoding = INFINITY_BITS; return (cast(*float64)*encoding).*; }
        if order < -324 return 0;
        encoding, ok = float_from_digits(*numerator, exponent, sticky, 52, 1023);
    } else encoding, ok = float_from_digits(*numerator, exponent, sticky, 52, 1023, false);
    if !ok encoding = INFINITY_BITS;
    return (cast(*float64)*encoding).*;
}
