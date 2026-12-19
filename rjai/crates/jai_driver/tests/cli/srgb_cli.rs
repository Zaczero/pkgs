#![forbid(unsafe_code)]

use std::fs;
use std::process::Command;

use super::{TestRoot, assert_success, jai};

fn run_native_main_program(source: &str, label: &str) -> i32 {
    let root = TestRoot::new(label);
    // Inspect IEEE representations without importing Math's module-private bit helpers.
    let source = format!("{source}\n{}", include_str!("srgb_bits.jai"));
    fs::write(root.join("main.jai"), source).unwrap();
    assert_success(&jai(&root, &["build", "main.jai", "-quiet"]));
    Command::new(root.join("main"))
        .status()
        .unwrap()
        .code()
        .expect("sRGB program exited normally")
}

const SRGB_ORACLE: &str = include_str!("srgb-oracle.tsv");
#[derive(Debug)]
struct OracleRow {
    width: u32,
    name: String,
    input: u64,
    decode_contract: Option<u64>,
    decode_exact: Option<u64>,
    encode_contract: Option<u64>,
    encode_exact: Option<u64>,
}
fn parse_oracle() -> Vec<OracleRow> {
    SRGB_ORACLE
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(|line| {
            let fields = line.split('\t').collect::<Vec<_>>();
            assert_eq!(fields.len(), 7, "oracle row: {line}");
            let value = |field: &str| {
                (field != "CLASS").then(|| {
                    u64::from_str_radix(field.trim_start_matches("0x"), 16)
                        .unwrap_or_else(|error| panic!("invalid oracle value {field}: {error}"))
                })
            };
            OracleRow {
                width: fields[0].parse().expect("oracle width"),
                name: fields[1].to_owned(),
                input: u64::from_str_radix(fields[2].trim_start_matches("0x"), 16)
                    .expect("oracle input bits"),
                decode_contract: value(fields[3]),
                decode_exact: value(fields[4]),
                encode_contract: value(fields[5]),
                encode_exact: value(fields[6]),
            }
        })
        .collect()
}
fn jai_scalar_checks(width: u32) -> String {
    let rows = parse_oracle()
        .into_iter()
        .filter(|row| row.width == width && row.decode_contract.is_some())
        .collect::<Vec<_>>();
    let mut checks = String::new();
    for (index, row) in rows.into_iter().enumerate() {
        let decode_contract = row.decode_contract.expect("finite decode contract");
        let decode_exact = row.decode_exact.expect("finite decode oracle");
        let encode_contract = row.encode_contract.expect("finite encode contract");
        let encode_exact = row.encode_exact.expect("finite encode oracle");
        if width == 64 {
            let value_name = format!("sample64_{index}");
            // The operation-sequence result is compared with the
            // independent Decimal answer, with four additional ULPs for libm
            // variation on the current host.
            let budget_decode = ordered_distance(decode_contract, decode_exact) + 4;
            let budget_encode = ordered_distance(encode_contract, encode_exact) + 4;
            checks.push_str(&format!(
                "    {value_name} := from_bits64(0x{input:016x});\n    if ordered_distance64(bits64(Srgb.srgb_to_linear({value_name})), 0x{decode:016x}) > {decode_budget} return {decode_code};\n    if ordered_distance64(bits64(Srgb.linear_to_srgb({value_name})), 0x{encode:016x}) > {encode_budget} return {encode_code};\n",
                value_name = value_name,
                input = row.input,
                decode = decode_contract,
                encode = encode_contract,
                decode_budget = budget_decode,
                encode_budget = budget_encode,
                decode_code = checks.lines().count() + 1,
                encode_code = checks.lines().count() + 2,
            ));
        } else {
            let value_name = format!("sample32_{index}");
            checks.push_str(&format!(
                "    {value_name} := from_bits32(0x{input:08x});\n    if ordered_distance32(bits32(Srgb.srgb_to_linear({value_name})), 0x{decode:08x}) > 1 return {decode_code};\n    if ordered_distance32(bits32(Srgb.linear_to_srgb({value_name})), 0x{encode:08x}) > 1 return {encode_code};\n",
                value_name = value_name,
                input = row.input as u32,
                decode = decode_contract as u32,
                encode = encode_contract as u32,
                decode_code = checks.lines().count() + 1,
                encode_code = checks.lines().count() + 2,
            ));
        }
    }
    checks
}
fn ordered_distance(value: u64, expected: u64) -> u64 {
    fn ordered(bits: u64) -> u64 {
        if bits & (1 << 63) != 0 {
            !bits
        } else {
            bits | (1 << 63)
        }
    }
    ordered(value).abs_diff(ordered(expected))
}
fn scalar_failure_label(width: u32, code: i32) -> String {
    let special = match code {
        1001 => Some("decode positive infinity"),
        1002 => Some("encode positive infinity"),
        1003 => Some("decode negative infinity"),
        1004 => Some("encode negative infinity"),
        1005 => Some("decode NaN"),
        1006 => Some("encode NaN"),
        _ => None,
    };
    if let Some(special) = special {
        return special.to_owned();
    }
    if code <= 0 {
        return "no failing oracle case".to_owned();
    }

    let slot = code as usize - 1;
    let row_index = slot / 3;
    let direction = if slot % 3 == 0 { "decode" } else { "encode" };
    let row = parse_oracle()
        .into_iter()
        .filter(|row| row.width == width && row.decode_contract.is_some())
        .nth(row_index)
        .unwrap_or_else(|| panic!("unknown float{width} sRGB failure code {code}"));
    format!("{direction} {} (float{width})", row.name)
}
fn scalar_program(width: u32) -> String {
    let checks = jai_scalar_checks(width);
    let (word, sign, infinity, negative_infinity, nan, from_bits, bits) = if width == 64 {
        (
            "u64",
            "0x8000000000000000",
            "0x7ff0000000000000",
            "0xfff0000000000000",
            "0x7ff8000000000001",
            "from_bits64",
            "bits64",
        )
    } else {
        (
            "u32",
            "0x80000000",
            "0x7f800000",
            "0xff800000",
            "0x7fc00001",
            "from_bits32",
            "bits32",
        )
    };
    format!(
        r#"#import "Math";
#import "Srgb";

ordered_distance{width} :: (actual: {word}, expected: {word}) -> {word} {{
    actual_ordered := actual;
    expected_ordered := expected;
    if actual & {sign} {{
        actual_ordered = ~actual;
    }} else {{
        actual_ordered = actual | {sign};
    }}
    if expected & {sign} {{
        expected_ordered = ~expected;
    }} else {{
        expected_ordered = expected | {sign};
    }}
    if actual_ordered > expected_ordered return actual_ordered - expected_ordered;
    return expected_ordered - actual_ordered;
}}

validate :: () -> s32 {{
{checks}
    positive_infinity := {from_bits}({infinity});
    if {bits}(Srgb.srgb_to_linear(positive_infinity)) != {infinity} return 1001;
    if {bits}(Srgb.linear_to_srgb(positive_infinity)) != {infinity} return 1002;
    negative_infinity := {from_bits}({negative_infinity});
    if {bits}(Srgb.srgb_to_linear(negative_infinity)) != {negative_infinity} return 1003;
    if {bits}(Srgb.linear_to_srgb(negative_infinity)) != {negative_infinity} return 1004;
    nan := {from_bits}({nan});
    if !Math.isnan(Srgb.srgb_to_linear(nan)) return 1005;
    if !Math.isnan(Srgb.linear_to_srgb(nan)) return 1006;
    return 0;
}}

compile_time_result :: #run validate();

main :: () -> s32 {{
    if compile_time_result != 0 return compile_time_result;
    return validate();
}}
"#,
        width = width,
        word = word,
        sign = sign,
        infinity = infinity,
        negative_infinity = negative_infinity,
        nan = nan,
        from_bits = from_bits,
        bits = bits,
        checks = checks,
    )
}
#[test]
fn srgb_scalar_float64_matches_decimal_oracle_in_compile_time_and_native_execution() {
    let source = scalar_program(64);
    let result = run_native_main_program(&source, "srgb-float64-oracle");
    assert_eq!(
        result,
        0,
        "float64 sRGB oracle failed at {}",
        scalar_failure_label(64, result)
    );
}
#[test]
fn srgb_scalar_float32_matches_decimal_oracle_in_compile_time_and_native_execution() {
    let source = scalar_program(32);
    let result = run_native_main_program(&source, "srgb-float32-oracle");
    assert_eq!(
        result,
        0,
        "float32 sRGB oracle failed at {}",
        scalar_failure_label(32, result)
    );
}
#[test]
fn srgb_typed_vector3_native_overload_transforms_positive_and_negative_components() {
    let source = r#"
#import "Math";
#import "Srgb";

ordered_distance32 :: (actual: u32, expected: u32) -> u32 {
    actual_ordered := actual;
    expected_ordered := expected;
    if actual & 0x80000000 {
        actual_ordered = ~actual;
    } else {
        actual_ordered = actual | 0x80000000;
    }
    if expected & 0x80000000 {
        expected_ordered = ~expected;
    } else {
        expected_ordered = expected | 0x80000000;
    }
    if actual_ordered > expected_ordered return actual_ordered - expected_ordered;
    return expected_ordered - actual_ordered;
}

vector3 :: Math.Vector3.{x = 0.18, y = -0.18, z = 1.0};

main :: () -> s32 {
    result3 := Srgb.srgb_to_linear(vector3);
    encoded3 := Srgb.linear_to_srgb(result3);
    if ordered_distance32(bits32(result3.x), 0x3cdeeb3f) > 1 return 1;
    if ordered_distance32(bits32(result3.y), 0xbcdeeb3f) > 1 return 2;
    if ordered_distance32(bits32(result3.z), 0x3f800000) > 1 return 3;
    if ordered_distance32(bits32(encoded3.x), 0x3e3851ec) > 1 return 4;
    if ordered_distance32(bits32(encoded3.y), 0xbe3851ec) > 1 return 5;
    if ordered_distance32(bits32(encoded3.z), 0x3f800000) > 1 return 6;
    return 0;
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-typed-vector3"),
        0,
        "typed Vector3 overload must transform positive and negative components"
    );
}
#[test]
fn srgb_typed_vector4_native_overload_preserves_alpha_in_both_directions() {
    let source = r#"
#import "Math";
#import "Srgb";

ordered_distance32 :: (actual: u32, expected: u32) -> u32 {
    actual_ordered := actual;
    expected_ordered := expected;
    if actual & 0x80000000 {
        actual_ordered = ~actual;
    } else {
        actual_ordered = actual | 0x80000000;
    }
    if expected & 0x80000000 {
        expected_ordered = ~expected;
    } else {
        expected_ordered = expected | 0x80000000;
    }
    if actual_ordered > expected_ordered return actual_ordered - expected_ordered;
    return expected_ordered - actual_ordered;
}

vector4 :: Math.Vector4.{x = 0.18, y = -0.18, z = 1.0, w = 0.375};

main :: () -> s32 {
    result4 := Srgb.srgb_to_linear(vector4);
    encoded4 := Srgb.linear_to_srgb(result4);
    if ordered_distance32(bits32(result4.x), 0x3cdeeb3f) > 1 return 1;
    if ordered_distance32(bits32(result4.y), 0xbcdeeb3f) > 1 return 2;
    if ordered_distance32(bits32(result4.z), 0x3f800000) > 1 return 3;
    if bits32(result4.w) != 0x3ec00000 return 4;
    if ordered_distance32(bits32(encoded4.x), 0x3e3851ec) > 1 return 5;
    if ordered_distance32(bits32(encoded4.y), 0xbe3851ec) > 1 return 6;
    if ordered_distance32(bits32(encoded4.z), 0x3f800000) > 1 return 7;
    if bits32(encoded4.w) != 0x3ec00000 return 8;
    return 0;
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-typed-vector4"),
        0,
        "typed Vector4 overload must preserve alpha in both directions"
    );
}
#[test]
fn srgb_typed_vector3_overload_transforms_components_at_compile_time_and_natively() {
    let source = r#"
#import "Math";
#import "Srgb";

ordered_distance32 :: (actual: u32, expected: u32) -> u32 {
    actual_ordered := actual;
    expected_ordered := expected;
    if actual & 0x80000000 {
        actual_ordered = ~actual;
    } else {
        actual_ordered = actual | 0x80000000;
    }
    if expected & 0x80000000 {
        expected_ordered = ~expected;
    } else {
        expected_ordered = expected | 0x80000000;
    }
    if actual_ordered > expected_ordered return actual_ordered - expected_ordered;
    return expected_ordered - actual_ordered;
}

vector3 :: Math.Vector3.{x = 0.18, y = -0.18, z = 1.0};

validate :: () -> s32 {
    result3 := Srgb.srgb_to_linear(vector3);
    encoded3 := Srgb.linear_to_srgb(result3);
    if type_of(result3) != Math.Vector3 return 40;
    if bits32(vector3.x) != 0x3e3851ec return 41;
    scalar_decoded_x := Srgb.srgb_to_linear(vector3.x);
    if bits32(result3.x) != bits32(scalar_decoded_x) return 42;
    if ordered_distance32(bits32(scalar_decoded_x), 0x3cdeeb3f) > 1 return 43;
    if ordered_distance32(bits32(result3.x), 0x3cdeeb3f) > 1 return 1;
    if ordered_distance32(bits32(result3.y), 0xbcdeeb3f) > 1 return 2;
    if ordered_distance32(bits32(result3.z), 0x3f800000) > 1 return 3;
    if ordered_distance32(bits32(encoded3.x), 0x3e3851ec) > 1 return 4;
    if ordered_distance32(bits32(encoded3.y), 0xbe3851ec) > 1 return 5;
    if ordered_distance32(bits32(encoded3.z), 0x3f800000) > 1 return 6;
    if bits32(vector3.x) != 0x3e3851ec return 7;
    if bits32(vector3.y) != 0xbe3851ec return 8;
    if bits32(vector3.z) != 0x3f800000 return 9;
    return 0;
}

compile_time_result :: #run validate();

main :: () -> s32 {
    if compile_time_result != 0 return compile_time_result;
    return validate();
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-typed-vector3-compile-time-and-native",),
        0,
        "typed Vector3 overload must transform positive and negative components through #run and native execution"
    );
}
#[test]
fn srgb_typed_vector4_overload_preserves_alpha_at_compile_time_and_natively() {
    let source = r#"
#import "Math";
#import "Srgb";

ordered_distance32 :: (actual: u32, expected: u32) -> u32 {
    actual_ordered := actual;
    expected_ordered := expected;
    if actual & 0x80000000 {
        actual_ordered = ~actual;
    } else {
        actual_ordered = actual | 0x80000000;
    }
    if expected & 0x80000000 {
        expected_ordered = ~expected;
    } else {
        expected_ordered = expected | 0x80000000;
    }
    if actual_ordered > expected_ordered return actual_ordered - expected_ordered;
    return expected_ordered - actual_ordered;
}

vector4 :: Math.Vector4.{x = 0.18, y = -0.18, z = 1.0, w = 0.375};

validate :: () -> s32 {
    result4 := Srgb.srgb_to_linear(vector4);
    encoded4 := Srgb.linear_to_srgb(result4);
    if type_of(result4) != Math.Vector4 return 40;
    if bits32(vector4.x) != 0x3e3851ec return 41;
    scalar_decoded_x := Srgb.srgb_to_linear(vector4.x);
    if bits32(result4.x) != bits32(scalar_decoded_x) return 42;
    if ordered_distance32(bits32(scalar_decoded_x), 0x3cdeeb3f) > 1 return 43;
    if ordered_distance32(bits32(result4.x), 0x3cdeeb3f) > 1 return 1;
    if ordered_distance32(bits32(result4.y), 0xbcdeeb3f) > 1 return 2;
    if ordered_distance32(bits32(result4.z), 0x3f800000) > 1 return 3;
    if bits32(result4.w) != 0x3ec00000 return 4;
    if ordered_distance32(bits32(encoded4.x), 0x3e3851ec) > 1 return 5;
    if ordered_distance32(bits32(encoded4.y), 0xbe3851ec) > 1 return 6;
    if ordered_distance32(bits32(encoded4.z), 0x3f800000) > 1 return 7;
    if bits32(encoded4.w) != 0x3ec00000 return 8;
    if bits32(vector4.x) != 0x3e3851ec return 9;
    if bits32(vector4.y) != 0xbe3851ec return 10;
    if bits32(vector4.z) != 0x3f800000 return 11;
    if bits32(vector4.w) != 0x3ec00000 return 12;
    return 0;
}

compile_time_result :: #run validate();

main :: () -> s32 {
    if compile_time_result != 0 return compile_time_result;
    return validate();
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-typed-vector4-compile-time-and-native",),
        0,
        "typed Vector4 overload must preserve alpha through #run and native execution"
    );
}

#[test]
fn srgb_vector4_alpha_copy_preserves_signed_zero_and_nan_bits_at_compile_time_and_natively() {
    let source = r#"
#import "Math";
#import "Srgb";

validate :: () -> s32 {
    negative_zero := from_bits32(0x80000000);
    quiet_nan := from_bits32(0x7fc01234);
    zero_alpha: Math.Vector4 = .{x = 0.18, y = -0.18, z = 1.0, w = negative_zero};
    nan_alpha: Math.Vector4 = .{x = 0.18, y = -0.18, z = 1.0, w = quiet_nan};

    decoded_zero := Srgb.srgb_to_linear(zero_alpha);
    encoded_zero := Srgb.linear_to_srgb(zero_alpha);
    decoded_nan := Srgb.srgb_to_linear(nan_alpha);
    encoded_nan := Srgb.linear_to_srgb(nan_alpha);

    if bits32(decoded_zero.w) != 0x80000000 return 1;
    if bits32(encoded_zero.w) != 0x80000000 return 2;
    if bits32(decoded_nan.w) != 0x7fc01234 return 3;
    if bits32(encoded_nan.w) != 0x7fc01234 return 4;
    if bits32(zero_alpha.w) != 0x80000000 return 5;
    if bits32(nan_alpha.w) != 0x7fc01234 return 6;
    return 0;
}

compile_time_result :: #run validate();

main :: () -> s32 {
    if compile_time_result != 0 return compile_time_result;
    return validate();
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-vector4-alpha-bits"),
        0,
        "Vector4 alpha must preserve signed-zero and NaN bits through #run and native execution"
    );
}

#[test]
fn srgb_named_and_unqualified_calls_keep_the_scalar_overload_surface() {
    let source = r#"
#import "Math";
#import "Srgb";

validate :: () -> s32 {
    value: float32 = 0.18;
    decoded := Srgb.srgb_to_linear(value = value);
    encoded := linear_to_srgb(decoded);
    if type_of(decoded) != float32 || type_of(encoded) != float32 return 1;
    if bits32(decoded) != 0x3cdeeb3f return 2;
    if bits32(encoded) != 0x3e3851ec return 3;
    return 0;
}

compile_time_result :: #run validate();

main :: () -> s32 {
    if compile_time_result != 0 return compile_time_result;
    return validate();
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-named-unqualified"),
        0,
        "named and imported calls must select the documented scalar overloads"
    );
}

#[test]
fn srgb_untyped_four_component_color_literal_returns_vector4() {
    let source = r#"
#import "Math";
#import "Srgb";

main :: () -> s32 {
    color := srgb_to_linear(.{1, .18, .18, 1});
    if type_of(color) != Math.Vector4 return 1;
    if color.w != 1 return 2;
    return 0;
}
"#;
    assert_eq!(
        run_native_main_program(source, "srgb-vector4-literal"),
        0,
        "the untyped four-component literal must select the Vector4 overload"
    );
}

#[cfg(test)]
mod oracle_tests {
    use super::{ordered_distance, parse_oracle};

    #[test]
    fn decimal_oracle_contains_both_widths_directions_and_ieee_extremes() {
        let rows = parse_oracle();
        assert_eq!(rows.len(), 72);
        for width in [32, 64] {
            let selected = rows
                .iter()
                .filter(|row| row.width == width)
                .collect::<Vec<_>>();
            assert_eq!(selected.len(), 36);
            assert!(selected.iter().any(|row| row.name == "negative_zero"));
            assert!(selected.iter().any(|row| row.name == "decode_toe_below"));
            assert!(selected.iter().any(|row| row.name == "decode_toe_at"));
            assert!(selected.iter().any(|row| row.name == "decode_toe_above"));
            assert!(selected.iter().any(|row| row.name == "maximum_finite"));
            assert!(selected.iter().any(|row| row.name == "positive_infinity"));
            assert!(selected.iter().any(|row| row.name == "quiet_nan"));
        }
        assert!(
            rows.iter()
                .filter_map(|row| row.decode_contract.zip(row.decode_exact))
                .chain(
                    rows.iter()
                        .filter_map(|row| row.encode_contract.zip(row.encode_exact))
                )
                .all(|(contract, exact)| ordered_distance(contract, exact) <= 98)
        );
        assert_eq!(ordered_distance(0x3FF0000000000001, 0x3FF0000000000000), 1);
        assert_eq!(ordered_distance(0xBFF0000000000001, 0xBFF0000000000000), 1);
    }
}
