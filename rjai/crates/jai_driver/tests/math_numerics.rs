#![forbid(unsafe_code)]

use std::cmp::Ordering;
use std::process::Command;

use jai_test_support::TestRoot;
use rug::float::Round;
use rug::ops::PowAssignRound;
use rug::{Float, Integer};

const REFERENCE_PRECISIONS: [u32; 6] = [128, 256, 512, 1024, 2048, 4096];

// These operation-level expectations use directed MPFR bounds, independent of
// Math and the compiler's APFloat implementation.
#[derive(Clone, Copy, Debug)]
enum Operation {
    Sin,
    Cos,
    Tan,
    Asin,
    Acos,
    Atan,
    Atan2,
    Exp,
    Log,
    Sqrt,
    Pow,
    Floor,
    Ceil,
    Round,
}

impl Operation {
    fn jai_expression(self, index: usize, has_second_argument: bool) -> String {
        let input = format!("input_{index}");
        match (self, has_second_argument) {
            (Self::Sin, false) => format!("Math.sin({input})"),
            (Self::Cos, false) => format!("Math.cos({input})"),
            (Self::Tan, false) => format!("Math.tan({input})"),
            (Self::Asin, false) => format!("Math.asin({input})"),
            (Self::Acos, false) => format!("Math.acos({input})"),
            (Self::Atan, false) => format!("Math.atan({input})"),
            (Self::Atan2, true) => format!("Math.atan2({input}, other_{index})"),
            (Self::Exp, false) => format!("Math.exp({input})"),
            (Self::Log, false) => format!("Math.log({input})"),
            (Self::Sqrt, false) => format!("Math.sqrt({input})"),
            (Self::Pow, true) => format!("Math.pow({input}, other_{index})"),
            (Self::Floor, false) => format!("Math.floor({input})"),
            (Self::Ceil, false) => format!("Math.ceil({input})"),
            (Self::Round, false) => format!("Math.round({input})"),
            _ => panic!("invalid argument count for {self:?}"),
        }
    }

    fn apply(self, value: &mut Float, other: Option<f64>, round: Round) {
        match (self, other) {
            (Self::Sin, None) => {
                value.sin_round(round);
            },
            (Self::Cos, None) => {
                value.cos_round(round);
            },
            (Self::Tan, None) => {
                value.tan_round(round);
            },
            (Self::Asin, None) => {
                value.asin_round(round);
            },
            (Self::Acos, None) => {
                value.acos_round(round);
            },
            (Self::Atan, None) => {
                value.atan_round(round);
            },
            (Self::Atan2, Some(x)) => {
                let precision = value.prec();
                let x = Float::with_val(precision, x);
                value.atan2_round(&x, round);
            },
            (Self::Exp, None) => {
                value.exp_round(round);
            },
            (Self::Log, None) => {
                value.ln_round(round);
            },
            (Self::Sqrt, None) => {
                value.sqrt_round(round);
            },
            (Self::Pow, Some(exponent)) => {
                value.pow_assign_round(exponent, round);
            },
            (Self::Floor, None) => {
                value.floor_mut();
            },
            (Self::Ceil, None) => {
                value.ceil_mut();
            },
            (Self::Round, None) => {
                value.round_mut();
            },
            _ => panic!("invalid oracle arguments for {self:?}"),
        }
    }
}

impl std::fmt::Display for Operation {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self {
            Self::Sin => "sin",
            Self::Cos => "cos",
            Self::Tan => "tan",
            Self::Asin => "asin",
            Self::Acos => "acos",
            Self::Atan => "atan",
            Self::Atan2 => "atan2",
            Self::Exp => "exp",
            Self::Log => "log",
            Self::Sqrt => "sqrt",
            Self::Pow => "pow",
            Self::Floor => "floor",
            Self::Ceil => "ceil",
            Self::Round => "round",
        };
        formatter.write_str(name)
    }
}

#[derive(Clone, Copy, Debug)]
struct MathCase {
    name: &'static str,
    operation: Operation,
    input: f64,
    other: Option<f64>,
}

#[derive(Debug)]
struct CertifiedReference {
    rounded: f64,
    lower: Float,
    upper: Float,
    precision: u32,
    binade_exponent: Option<i32>,
}

fn certify(case: MathCase) -> CertifiedReference {
    for precision in REFERENCE_PRECISIONS {
        // Each endpoint encloses the exact real result. Equal nearest-even
        // conversions prove that the interval lies in one binary64 rounding cell.
        let mut lower = Float::with_val(precision, case.input);
        case.operation.apply(&mut lower, case.other, Round::Down);
        let mut upper = Float::with_val(precision, case.input);
        case.operation.apply(&mut upper, case.other, Round::Up);

        let lower_rounded = lower.to_f64_round(Round::Nearest);
        let upper_rounded = upper.to_f64_round(Round::Nearest);
        if lower_rounded.to_bits() == upper_rounded.to_bits() && lower_rounded.is_finite() {
            let binade_exponent = if lower_rounded.is_normal() {
                let lower_exponent = lower.to_f64_exp().1 - 1;
                let upper_exponent = upper.to_f64_exp().1 - 1;
                if lower_exponent != upper_exponent {
                    continue;
                }
                Some(lower_exponent)
            } else if lower_rounded == 0.0 {
                None
            } else {
                continue;
            };
            return CertifiedReference {
                rounded: lower_rounded,
                lower,
                upper,
                precision,
                binade_exponent,
            };
        }
    }

    panic!(
        "MPFR reference for {}({:?}, {:?}) did not resolve to one normal f64 rounding cell \
         at precisions {:?}",
        case.operation, case.input, case.other, REFERENCE_PRECISIONS
    );
}

fn four_binary64_ulps(reference: &CertifiedReference, precision: u32) -> Float {
    // This is the adopted finite-normal corpus target, not a public Jai guarantee.
    let spacing_exponent = reference
        .binade_exponent
        .expect("the four-ULP corpus applies only to normal finite results")
        - 52;
    Float::with_val(precision, Float::u_exp(4, spacing_exponent))
}

fn binary64_disagreement(
    case: MathCase,
    stage: &str,
    actual_bits: u64,
    reference: &CertifiedReference,
) -> Option<String> {
    let actual = f64::from_bits(actual_bits);
    if !actual.is_finite() || !actual.is_normal() {
        return Some(format!(
            "{} {stage} {}({:?}, {:?}) returned non-normal value {actual:?} \
             (0x{actual_bits:016x})",
            case.name, case.operation, case.input, case.other
        ));
    }

    let precision = reference.precision;
    let actual = Float::with_val(precision, actual);
    let tolerance = four_binary64_ulps(reference, precision);
    let minimum = Float::with_val_round(precision, &actual - &tolerance, Round::Up).0;
    let maximum = Float::with_val_round(precision, &actual + &tolerance, Round::Down).0;
    if reference.lower >= minimum && reference.upper <= maximum {
        return None;
    }

    Some(format!(
        "{} {stage} {}({:?}, {:?}) differs from the directed MPFR interval by more \
         than four mathematical binary64 ULPs: actual=0x{actual_bits:016x}, \
         rounded_reference=0x{:016x}, precision={} bits, interval=[{}, {}]",
        case.name,
        case.operation,
        case.input,
        case.other,
        reference.rounded.to_bits(),
        reference.precision,
        reference.lower,
        reference.upper
    ))
}

fn assert_f32_rounding_is_stable(reference: &CertifiedReference) -> u32 {
    let precision = reference.precision;
    let tolerance = four_binary64_ulps(reference, precision);
    let lower = Float::with_val_round(precision, &reference.lower - &tolerance, Round::Down).0;
    let upper = Float::with_val_round(precision, &reference.upper + &tolerance, Round::Up).0;
    let lower_f32 = lower.to_f32_round(Round::Nearest);
    let upper_f32 = upper.to_f32_round(Round::Nearest);
    assert_eq!(
        lower_f32.to_bits(),
        upper_f32.to_bits(),
        "binary32 facade case is too close to a rounding midpoint to separate its \
         source-width result from the four-ULP binary64 budget"
    );
    lower_f32.to_bits()
}

fn binary64_cases() -> Vec<MathCase> {
    vec![
        MathCase {
            name: "sin-small-cancellation",
            operation: Operation::Sin,
            input: f64::from_bits(0x3E60_0000_0000_0000),
            other: None,
        },
        MathCase {
            name: "sin-reduction-cancellation",
            operation: Operation::Sin,
            input: f64::from_bits(0x4009_21FB_5444_2D18),
            other: None,
        },
        MathCase {
            name: "sin-first-large-reduction-negative-remainder",
            operation: Operation::Sin,
            input: f64::from_bits(0x4139_21FC_0000_0000),
            other: None,
        },
        MathCase {
            name: "sin-large-reduction",
            operation: Operation::Sin,
            input: f64::from_bits(0x41CF_FFFF_FFFF_FFFF),
            other: None,
        },
        MathCase {
            name: "cos-large-reduction",
            operation: Operation::Cos,
            input: f64::from_bits(0x41CF_FFFF_FFFF_FFFF),
            other: None,
        },
        MathCase {
            name: "tan-near-pole",
            operation: Operation::Tan,
            input: f64::from_bits(0x3FF9_21FB_5444_2D18),
            other: None,
        },
        MathCase {
            name: "asin-near-one",
            operation: Operation::Asin,
            input: f64::from_bits(0x3FEF_FFFF_FFFF_FFFF),
            other: None,
        },
        MathCase {
            name: "acos-interior",
            operation: Operation::Acos,
            input: 0.5,
            other: None,
        },
        MathCase {
            name: "atan-negative-large",
            operation: Operation::Atan,
            input: -20.0,
            other: None,
        },
        MathCase {
            name: "atan2-third-quadrant",
            operation: Operation::Atan2,
            input: -0.75,
            other: Some(-1.25),
        },
        MathCase {
            name: "exp-negative-large-normal",
            operation: Operation::Exp,
            input: -700.0,
            other: None,
        },
        MathCase {
            name: "exp-positive",
            operation: Operation::Exp,
            input: 1.0,
            other: None,
        },
        MathCase {
            name: "log-minimum-subnormal",
            operation: Operation::Log,
            input: f64::from_bits(1),
            other: None,
        },
        MathCase {
            name: "log-near-one",
            operation: Operation::Log,
            input: f64::from_bits(0x3FEF_FFFF_FFFF_FFFF),
            other: None,
        },
        MathCase {
            name: "sqrt-minimum-subnormal",
            operation: Operation::Sqrt,
            input: f64::from_bits(1),
            other: None,
        },
        MathCase {
            name: "sqrt-two",
            operation: Operation::Sqrt,
            input: 2.0,
            other: None,
        },
        MathCase {
            name: "pow-near-one-large-odd",
            operation: Operation::Pow,
            input: f64::from_bits(0xBFF0_0000_0000_0001),
            other: Some(4_503_599_627_370_497.0),
        },
    ]
}

fn binary32_cases() -> Vec<MathCase> {
    let cases: [(&str, Operation, f32, Option<f32>); 6] = [
        ("floor-negative-fraction", Operation::Floor, -1.25_f32, None),
        ("ceil-negative-fraction", Operation::Ceil, -1.25_f32, None),
        ("round-positive-fraction", Operation::Round, 1.25_f32, None),
        ("round-negative-fraction", Operation::Round, -1.25_f32, None),
        ("floor-positive-fraction", Operation::Floor, 2.75_f32, None),
        ("ceil-negative-fraction", Operation::Ceil, -2.75_f32, None),
    ];
    cases
        .into_iter()
        .map(|(name, operation, input, other)| MathCase {
            name,
            operation,
            input: f64::from(input),
            other: other.map(f64::from),
        })
        .collect()
}

fn probe_program(cases: &[MathCase], binary32: bool) -> String {
    let input_type = if binary32 { "float" } else { "float64" };
    let bits_type = if binary32 { "u32" } else { "u64" };
    let bits_union = if binary32 {
        "Oracle_Float32_Bits"
    } else {
        "Oracle_Float64_Bits"
    };
    let bits_function = if binary32 {
        "oracle_bits32"
    } else {
        "oracle_bits64"
    };
    let return_types = vec![bits_type; cases.len()].join(", ");
    let mut declarations = String::new();
    let mut results = Vec::with_capacity(cases.len());

    for (index, case) in cases.iter().enumerate() {
        let input_bits = if binary32 {
            (case.input as f32).to_bits() as u64
        } else {
            case.input.to_bits()
        };
        declarations.push_str(&format!(
            "    input_{index}: {input_type} = {bits_union}.{{bits = 0x{input_bits:x}}}.value;\n"
        ));
        if let Some(other) = case.other {
            let other_bits = if binary32 {
                (other as f32).to_bits() as u64
            } else {
                other.to_bits()
            };
            declarations.push_str(&format!(
                "    other_{index}: {input_type} = {bits_union}.{{bits = 0x{other_bits:x}}}.value;\n"
            ));
        }
        results.push(format!(
            "{bits_function}({})",
            case.operation.jai_expression(index, case.other.is_some())
        ));
    }

    format!(
        "{bits_union} :: union {{ value: {input_type}; bits: {bits_type}; }}\n\
         {bits_function} :: (value: {input_type}) -> {bits_type} {{\n\
             bits: {bits_union} = ---;\n\
             bits.value = value;\n\
             return bits.bits;\n\
         }}\n\
         probe :: () -> {return_types} {{\n\
         {declarations}\
             return {};\n\
         }}\n",
        results.join(", ")
    )
}

fn native_arguments(cases: &[MathCase], binary32: bool) -> Vec<String> {
    let mut arguments = Vec::with_capacity(cases.len() * 2);
    for case in cases {
        if binary32 {
            arguments.push(format!("{:08x}", (case.input as f32).to_bits()));
        } else {
            arguments.push(format!("{:016x}", case.input.to_bits()));
        }
        if let Some(other) = case.other {
            if binary32 {
                arguments.push(format!("{:08x}", (other as f32).to_bits()));
            } else {
                arguments.push(format!("{:016x}", other.to_bits()));
            }
        }
    }
    arguments
}

fn native_program(cases: &[MathCase], binary32: bool) -> String {
    let input_type = if binary32 { "float" } else { "float64" };
    let bits_type = if binary32 { "u32" } else { "u64" };
    let bits_union = if binary32 {
        "Oracle_Float32_Bits"
    } else {
        "Oracle_Float64_Bits"
    };
    let bits_function = if binary32 {
        "oracle_bits32"
    } else {
        "oracle_bits64"
    };
    let argument_count = cases.len() + cases.iter().filter(|case| case.other.is_some()).count();
    let mut source = format!(
        "#import \"Basic\";\n#import \"Math\";\n\
         {bits_union} :: union {{ value: {input_type}; bits: {bits_type}; }}\n\
         {bits_function} :: (value: {input_type}) -> {bits_type} {{\n\
             bits: {bits_union} = ---;\n\
             bits.value = value;\n\
             return bits.bits;\n\
         }}\n\
         parse_hex_u64 :: (text: string) -> u64, bool {{\n\
             value: u64 = 0;\n\
             if text.count == 0 return 0, false;\n\
             for text {{\n\
                 digit: u64;\n\
                 if it >= #char \"0\" && it <= #char \"9\" digit = cast(u64) (it - #char \"0\");\n\
                 else if it >= #char \"a\" && it <= #char \"f\" digit = cast(u64) (it - #char \"a\") + 10;\n\
                 else return 0, false;\n\
                 value = value * 16 + digit;\n\
             }}\n\
             return value, true;\n\
         }}\n\
         main :: () -> s32 {{\n\
             arguments := Basic.get_command_line_arguments();\n\
             defer Basic.array_free(arguments);\n\
             if arguments.count != {} return 1;\n",
        argument_count + 1
    );
    let mut argument_index = 1;
    let mut output_index = 0;
    for (index, case) in cases.iter().enumerate() {
        let input_name = format!("input_{index}");
        source.push_str(&format!(
            "    input_bits_{index}_wide, input_ok_{index} := parse_hex_u64(arguments[{argument_index}]);\n\
             if !input_ok_{index} return {};\n\
             input_bits_{index}: {bits_type} = cast({bits_type}) input_bits_{index}_wide;\n\
             {input_name}: {input_type} = {bits_union}.{{bits = input_bits_{index}}}.value;\n",
            10 + index
        ));
        argument_index += 1;
        let mut other_name = None;
        if case.other.is_some() {
            let name = format!("other_{index}");
            source.push_str(&format!(
                "    other_bits_{index}_wide, other_ok_{index} := parse_hex_u64(arguments[{argument_index}]);\n\
                 if !other_ok_{index} return {};\n\
                 other_bits_{index}: {bits_type} = cast({bits_type}) other_bits_{index}_wide;\n\
                 {name}: {input_type} = {bits_union}.{{bits = other_bits_{index}}}.value;\n",
                40 + index
            ));
            argument_index += 1;
            other_name = Some(name);
        }
        let expression = match (case.operation, other_name.as_deref()) {
            (Operation::Atan2, Some(other)) => {
                format!("Math.atan2({input_name}, {other})")
            },
            (Operation::Pow, Some(other)) => format!("Math.pow({input_name}, {other})"),
            (operation, None) => operation.jai_expression(index, false),
            _ => panic!("invalid second argument for {}", case.name),
        };
        source.push_str(&format!(
            "    Basic.print(\"%\\n\", {bits_function}({expression}));\n"
        ));
        output_index += 1;
    }
    debug_assert_eq!(argument_index, argument_count + 1);
    debug_assert_eq!(output_index, cases.len());
    source.push_str("    return 0;\n}\n");
    source
}

fn ctfe_values(probe: &str, label: &str, count: usize) -> Vec<u64> {
    values(&print_probe_program(probe, count, true), label, count, None)
}

fn native_values(program: &str, label: &str, count: usize, arguments: &[String]) -> Vec<u64> {
    values(program, label, count, Some(arguments))
}

fn values(program: &str, label: &str, count: usize, arguments: Option<&[String]>) -> Vec<u64> {
    let root = TestRoot::new(label);
    std::fs::write(root.join("main.jai"), program).unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_jai"));
    command
        .current_dir(root.join("."))
        .env_remove("JAI_MODULES_DIR")
        .args([
            if arguments.is_some() { "run" } else { "check" },
            "main.jai",
            "--quiet",
            "-j",
            "1",
        ]);
    if let Some(args) = arguments {
        command.arg("--").args(args);
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{label}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = output.stdout;
    let values = String::from_utf8(stdout)
        .unwrap_or_else(|error| panic!("{label} stdout is not UTF-8: {error}"));
    let actual = values
        .lines()
        .map(|line| {
            line.parse::<u64>()
                .unwrap_or_else(|error| panic!("{label} result {line:?}: {error}"))
        })
        .collect::<Vec<_>>();
    assert_eq!(actual.len(), count, "{label} result count");
    actual
}

fn binary64_disagreements(cases: &[MathCase]) -> Vec<String> {
    let references = cases.iter().copied().map(certify).collect::<Vec<_>>();
    let probe = probe_program(cases, false);
    let ctfe = ctfe_values(&probe, "Math MPFR binary64", cases.len());
    let native = native_values(
        &native_program(cases, false),
        "math-mpfr-f64",
        cases.len(),
        &native_arguments(cases, false),
    );

    assert_eq!(ctfe.len(), cases.len(), "Math binary64 CTFE result count");
    let mut disagreements = Vec::new();
    for (index, ((case, reference), actual)) in cases.iter().zip(&references).zip(ctfe).enumerate()
    {
        if let Some(disagreement) = binary64_disagreement(*case, "CTFE", actual, reference) {
            disagreements.push(disagreement);
        }
        if let Some(disagreement) = binary64_disagreement(*case, "native", native[index], reference)
        {
            disagreements.push(disagreement);
        }
    }
    disagreements
}

fn binary32_disagreements(cases: &[MathCase]) -> Vec<String> {
    let references = cases.iter().copied().map(certify).collect::<Vec<_>>();
    let expected = references
        .iter()
        .map(assert_f32_rounding_is_stable)
        .collect::<Vec<_>>();
    let probe = probe_program(cases, true);
    let ctfe = ctfe_values(&probe, "Math MPFR binary32", cases.len());
    let native = native_values(
        &native_program(cases, true),
        "math-mpfr-f32",
        cases.len(),
        &native_arguments(cases, true),
    );

    assert_eq!(ctfe.len(), cases.len(), "Math binary32 CTFE result count");
    let mut disagreements = Vec::new();
    for (index, case) in cases.iter().enumerate() {
        if ctfe[index] as u32 != expected[index] {
            disagreements.push(format!(
                "{} CTFE binary32 bits: expected 0x{:08x}, got 0x{:08x}",
                case.name, expected[index], ctfe[index] as u32
            ));
        }
        if native[index] as u32 != expected[index] {
            disagreements.push(format!(
                "{} native binary32 bits: expected 0x{:08x}, got 0x{:08x}",
                case.name, expected[index], native[index] as u32
            ));
        }
    }
    disagreements
}

#[derive(Clone, Debug)]
struct Dyadic {
    // Exact value is significand × 2^exponent; matrix operations below do not
    // round through the subject or a floating-point approximation.
    significand: Integer,
    exponent: i32,
}

impl Dyadic {
    fn from_i64(value: i64) -> Self {
        Self {
            significand: Integer::from(value),
            exponent: 0,
        }
    }

    fn from_f32_bits(bits: u32) -> Self {
        let encoded_exponent = ((bits >> 23) & 0xFF) as i32;
        assert_ne!(
            encoded_exponent, 0xFF,
            "non-finite binary32 value 0x{bits:08x} has no finite dyadic value"
        );
        let fraction = bits & 0x007F_FFFF;
        let (significand, exponent) = if encoded_exponent == 0 {
            (fraction, -149)
        } else {
            ((1 << 23) | fraction, encoded_exponent - 127 - 23)
        };
        let mut significand = Integer::from(significand);
        if bits >> 31 != 0 {
            significand = -significand;
        }
        Self {
            significand,
            exponent,
        }
    }

    fn zero() -> Self {
        Self::from_i64(0)
    }

    fn one() -> Self {
        Self::from_i64(1)
    }

    fn is_zero(&self) -> bool {
        self.significand.is_zero()
    }

    fn is_negative(&self) -> bool {
        self.significand.is_negative()
    }

    fn negated(&self) -> Self {
        Self {
            significand: -self.significand.clone(),
            exponent: self.exponent,
        }
    }

    fn absolute(&self) -> Self {
        let mut significand = self.significand.clone();
        significand.abs_mut();
        Self {
            significand,
            exponent: self.exponent,
        }
    }

    fn add(&self, other: &Self) -> Self {
        let exponent = self.exponent.min(other.exponent);
        let mut left = self.significand.clone();
        left <<= u32::try_from(self.exponent - exponent).expect("nonnegative dyadic shift");
        let mut right = other.significand.clone();
        right <<= u32::try_from(other.exponent - exponent).expect("nonnegative dyadic shift");
        left += right;
        Self {
            significand: left,
            exponent,
        }
    }

    fn subtract(&self, other: &Self) -> Self {
        self.add(&other.negated())
    }

    fn multiply(&self, other: &Self) -> Self {
        let mut significand = self.significand.clone();
        significand *= &other.significand;
        Self {
            significand,
            exponent: self
                .exponent
                .checked_add(other.exponent)
                .expect("finite test dyadic exponent"),
        }
    }

    fn multiply_u64(&self, factor: u64) -> Self {
        let mut significand = self.significand.clone();
        significand *= factor;
        Self {
            significand,
            exponent: self.exponent,
        }
    }

    fn square(&self) -> Self {
        self.multiply(self)
    }

    fn compare(&self, other: &Self) -> Ordering {
        let exponent = self.exponent.min(other.exponent);
        let mut left = self.significand.clone();
        left <<= u32::try_from(self.exponent - exponent).expect("nonnegative dyadic shift");
        let mut right = other.significand.clone();
        right <<= u32::try_from(other.exponent - exponent).expect("nonnegative dyadic shift");
        left.cmp(&right)
    }

    fn to_float(&self, precision: u32) -> Float {
        let mut significand = Float::with_val(precision, &self.significand);
        let power_of_two = Float::with_val(precision, Float::u_exp(1, self.exponent));
        significand *= power_of_two;
        significand
    }
}

fn round_dyadic_ratio_to_f32(numerator: &Dyadic, denominator: &Dyadic) -> u32 {
    assert!(
        !denominator.is_zero(),
        "inverse reference determinant is nonzero"
    );
    // Directed MPFR quotients resolve the exact dyadic ratio to one f32 cell.
    for precision in REFERENCE_PRECISIONS {
        let numerator = numerator.to_float(precision);
        let denominator = denominator.to_float(precision);
        let lower = Float::with_val_round(precision, &numerator / &denominator, Round::Down).0;
        let upper = Float::with_val_round(precision, &numerator / &denominator, Round::Up).0;
        let lower_bits = lower.to_f32_round(Round::Nearest).to_bits();
        let upper_bits = upper.to_f32_round(Round::Nearest).to_bits();
        if lower_bits == upper_bits {
            return lower_bits;
        }
    }
    panic!("exact inverse coefficient did not resolve to one binary32 rounding cell");
}

type DyadicMatrix2 = [[Dyadic; 2]; 2];
type DyadicMatrix3 = [[Dyadic; 3]; 3];

fn matrix2_from_bits(bits: [u32; 4]) -> DyadicMatrix2 {
    std::array::from_fn(|row| {
        std::array::from_fn(|column| Dyadic::from_f32_bits(bits[row * 2 + column]))
    })
}

fn matrix3_from_bits(bits: [u32; 9]) -> DyadicMatrix3 {
    std::array::from_fn(|row| {
        std::array::from_fn(|column| Dyadic::from_f32_bits(bits[row * 3 + column]))
    })
}

fn multiply2(left: &DyadicMatrix2, right: &DyadicMatrix2) -> DyadicMatrix2 {
    std::array::from_fn(|row| {
        std::array::from_fn(|column| {
            (0..2).fold(Dyadic::zero(), |sum, inner| {
                sum.add(&left[row][inner].multiply(&right[inner][column]))
            })
        })
    })
}

fn residual_infinity2(left: &DyadicMatrix2, right: &DyadicMatrix2) -> Dyadic {
    let product = multiply2(left, right);
    (0..2)
        .map(|row| {
            (0..2).fold(Dyadic::zero(), |sum, column| {
                let identity = if row == column {
                    Dyadic::one()
                } else {
                    Dyadic::zero()
                };
                sum.add(&product[row][column].subtract(&identity).absolute())
            })
        })
        .max_by(|left, right| left.compare(right))
        .expect("a two-row matrix has a row norm")
}

fn matrix_infinity_norm2(matrix: &DyadicMatrix2) -> Dyadic {
    (0..2)
        .map(|row| {
            (0..2).fold(Dyadic::zero(), |sum, column| {
                sum.add(&matrix[row][column].absolute())
            })
        })
        .max_by(|left, right| left.compare(right))
        .expect("a two-row matrix has a row norm")
}

fn matrix2_inverse_reference() -> ([u32; 5], DyadicMatrix2, DyadicMatrix2) {
    let input_bits = [0x0020_0000, 0x0000_0180, 0x8000_0200, 0x0020_0000];
    let matrix = matrix2_from_bits(input_bits);
    let determinant = matrix[0][0]
        .multiply(&matrix[1][1])
        .subtract(&matrix[0][1].multiply(&matrix[1][0]));
    assert!(!determinant.is_zero());
    let numerators = [
        matrix[1][1].clone(),
        matrix[0][1].negated(),
        matrix[1][0].negated(),
        matrix[0][0].clone(),
    ];
    let output_bits =
        std::array::from_fn(|index| round_dyadic_ratio_to_f32(&numerators[index], &determinant));
    let inverse = matrix2_from_bits(output_bits);
    let left_residual = residual_infinity2(&matrix, &inverse);
    let right_residual = residual_infinity2(&inverse, &matrix);
    let one = Dyadic::one();
    let residual_limit = Dyadic {
        significand: Integer::from(1),
        exponent: -18,
    };
    let normalized_limit = residual_limit
        .multiply(&matrix_infinity_norm2(&matrix))
        .multiply(&matrix_infinity_norm2(&inverse));
    assert_eq!(left_residual.compare(&one), Ordering::Less);
    assert_eq!(right_residual.compare(&one), Ordering::Less);
    assert_ne!(left_residual.compare(&normalized_limit), Ordering::Greater);
    assert_ne!(right_residual.compare(&normalized_limit), Ordering::Greater);

    (
        [
            1,
            output_bits[0],
            output_bits[1],
            output_bits[2],
            output_bits[3],
        ],
        matrix,
        inverse,
    )
}

fn matrix_inverse_probe() -> String {
    r#"
Oracle_Float32_Bits :: union { value: float; bits: u32; }
oracle_bits32 :: (value: float) -> u32 {
    bits: Oracle_Float32_Bits = ---;
    bits.value = value;
    return bits.bits;
}
probe :: () -> u32, u32, u32, u32, u32 {
    input: Matrix2 = .{
        _11 = Oracle_Float32_Bits.{bits = 0x00200000}.value,
        _12 = Oracle_Float32_Bits.{bits = 0x00000180}.value,
        _21 = Oracle_Float32_Bits.{bits = 0x80000200}.value,
        _22 = Oracle_Float32_Bits.{bits = 0x00200000}.value,
    };
    success, inverse := Math.inverse(input);
    success_bits: u32 = 0;
    if success success_bits = 1;
    return success_bits,
        oracle_bits32(inverse.coef[0][0]), oracle_bits32(inverse.coef[0][1]),
        oracle_bits32(inverse.coef[1][0]), oracle_bits32(inverse.coef[1][1]);
}
"#
    .to_owned()
}

fn matrix3_from_dyadics(values: [[i64; 3]; 3]) -> DyadicMatrix3 {
    std::array::from_fn(|row| std::array::from_fn(|column| Dyadic::from_i64(values[row][column])))
}

fn transpose3(matrix: &DyadicMatrix3) -> DyadicMatrix3 {
    std::array::from_fn(|row| std::array::from_fn(|column| matrix[column][row].clone()))
}

fn multiply3(left: &DyadicMatrix3, right: &DyadicMatrix3) -> DyadicMatrix3 {
    std::array::from_fn(|row| {
        std::array::from_fn(|column| {
            (0..3).fold(Dyadic::zero(), |sum, inner| {
                sum.add(&left[row][inner].multiply(&right[inner][column]))
            })
        })
    })
}

fn determinant3(matrix: &DyadicMatrix3) -> Dyadic {
    let first = matrix[1][1]
        .multiply(&matrix[2][2])
        .subtract(&matrix[1][2].multiply(&matrix[2][1]));
    let second = matrix[1][0]
        .multiply(&matrix[2][2])
        .subtract(&matrix[1][2].multiply(&matrix[2][0]));
    let third = matrix[1][0]
        .multiply(&matrix[2][1])
        .subtract(&matrix[1][1].multiply(&matrix[2][0]));
    matrix[0][0]
        .multiply(&first)
        .subtract(&matrix[0][1].multiply(&second))
        .add(&matrix[0][2].multiply(&third))
}

fn principal_minor_nonnegative(matrix: &DyadicMatrix3) -> bool {
    for index in 0..3 {
        if matrix[index][index].is_negative() {
            return false;
        }
    }
    for first in 0..3 {
        for second in first + 1..3 {
            let minor = matrix[first][first]
                .multiply(&matrix[second][second])
                .subtract(&matrix[first][second].multiply(&matrix[second][first]));
            if minor.is_negative() {
                return false;
            }
        }
    }
    !determinant3(matrix).is_negative()
}

fn matrix_infinity_norm3(matrix: &DyadicMatrix3) -> Dyadic {
    (0..3)
        .map(|row| {
            (0..3).fold(Dyadic::zero(), |sum, column| {
                sum.add(&matrix[row][column].absolute())
            })
        })
        .max_by(|left, right| left.compare(right))
        .expect("a three-row matrix has a row norm")
}

fn matrix_square_sum3(matrix: &DyadicMatrix3) -> Dyadic {
    (0..3).fold(Dyadic::zero(), |sum, row| {
        (0..3).fold(sum, |sum, column| sum.add(&matrix[row][column].square()))
    })
}

fn polar_case_violations(
    name: &str,
    input_bits: [u32; 9],
    q_bits: [u32; 9],
    s_bits: [u32; 9],
) -> Vec<String> {
    let mut violations = Vec::new();
    for row in 0..3 {
        for column in row + 1..3 {
            if s_bits[row * 3 + column] != s_bits[column * 3 + row] {
                violations.push(format!(
                    "{name} S symmetry bits differ at ({row},{column}): \
                     0x{:08x} versus 0x{:08x}",
                    s_bits[row * 3 + column],
                    s_bits[column * 3 + row]
                ));
            }
        }
    }
    if !violations.is_empty() {
        return violations;
    }

    let input = matrix3_from_bits(input_bits);
    let q = matrix3_from_bits(q_bits);
    let s = matrix3_from_bits(s_bits);

    let orthogonality = multiply3(&transpose3(&q), &q);
    let orthogonality_error: DyadicMatrix3 = std::array::from_fn(|row| {
        std::array::from_fn(|column| {
            let expected = if row == column {
                Dyadic::one()
            } else {
                Dyadic::zero()
            };
            orthogonality[row][column].subtract(&expected)
        })
    });
    let orthogonality_bound = matrix_infinity_norm3(&orthogonality_error).multiply_u64(200_000);
    if orthogonality_bound.compare(&Dyadic::one()) == Ordering::Greater {
        violations.push(format!("{name} exact ||QᵀQ-I||∞ exceeds 1/200000"));
    }

    let reconstruction = multiply3(&q, &s);
    let residual: DyadicMatrix3 = std::array::from_fn(|row| {
        std::array::from_fn(|column| input[row][column].subtract(&reconstruction[row][column]))
    });
    let residual_squared = matrix_square_sum3(&residual);
    let input_squared = matrix_square_sum3(&input);
    let q32 = Dyadic {
        significand: Integer::from(1),
        exponent: -149,
    };
    let absolute_allowance = q32.multiply_u64(4);
    let denominator = Dyadic::from_i64(200_000);
    let denominator_squared = denominator.square();
    // Clear the rational denominator and square only after K is positive.
    let k = denominator_squared
        .multiply(&residual_squared.subtract(&absolute_allowance.square()))
        .subtract(&input_squared);
    let reconstruction_valid = if k.is_negative() || k.is_zero() {
        true
    } else {
        let right = Dyadic::from_i64(4)
            .multiply(&denominator_squared)
            .multiply(&absolute_allowance.square())
            .multiply(&input_squared);
        k.square().compare(&right) != Ordering::Greater
    };
    if !reconstruction_valid {
        violations.push(format!(
            "{name} exact mixed Frobenius reconstruction bound fails"
        ));
    }

    let s_norm = matrix_infinity_norm3(&s);
    let psd_shift = s_norm.add(&q32.multiply_u64(400_000));
    let scale = Dyadic::from_i64(200_000);
    // H = 200000 * (S + (tau * ||S||∞ + 2q32)I); its seven exact
    // principal minors decide the accepted eigenvalue lower bound.
    let shifted_s: DyadicMatrix3 = std::array::from_fn(|row| {
        std::array::from_fn(|column| {
            let scaled = s[row][column].multiply(&scale);
            if row == column {
                scaled.add(&psd_shift)
            } else {
                scaled
            }
        })
    });
    if !principal_minor_nonnegative(&shifted_s) {
        violations.push(format!(
            "{name} exact PSD allowance fails one of H's seven principal minors"
        ));
    }

    violations
}

const POLAR_INPUTS: [[u32; 9]; 2] = [[0x4040_0000, 0, 0, 0, 0x4080_0000, 0, 0, 0, 0x40A0_0000], [
    1, 0, 0, 1, 0, 0, 1, 0, 0,
]];

fn polar_probe_program() -> String {
    let mut source = String::from(
        "Oracle_Float32_Bits :: union { value: float; bits: u32; }\n\
         oracle_bits32 :: (value: float) -> u32 {\n\
             bits: Oracle_Float32_Bits = ---;\n\
             bits.value = value;\n\
             return bits.bits;\n\
         }\n",
    );
    let mut declarations = String::new();
    let mut expressions = Vec::new();
    for (matrix_index, bits) in POLAR_INPUTS.iter().enumerate() {
        let fields = [
            "_11", "_12", "_13", "_21", "_22", "_23", "_31", "_32", "_33",
        ];
        let values = fields
            .iter()
            .zip(bits)
            .map(|(field, bits)| {
                format!("{field} = Oracle_Float32_Bits.{{bits = 0x{bits:08x}}}.value")
            })
            .collect::<Vec<_>>()
            .join(", ");
        declarations.push_str(&format!(
            "input_{matrix_index}: Matrix3 = .{{{values}}};\n\
             q_{matrix_index}, s_{matrix_index}, _ := Math.polar_decomp(input_{matrix_index});\n"
        ));
        for matrix_name in [format!("q_{matrix_index}"), format!("s_{matrix_index}")] {
            for row in 0..3 {
                for column in 0..3 {
                    expressions.push(format!(
                        "oracle_bits32({matrix_name}.coef[{row}][{column}])"
                    ));
                }
            }
        }
    }
    let return_types = vec!["u32"; expressions.len()].join(", ");
    source.push_str(&format!(
        "probe :: () -> {return_types} {{\n{declarations}    return {};\n}}\n",
        expressions.join(", ")
    ));
    source
}

#[test]
fn exact_residual_oracle_sums_subunit_entries_in_both_orders() {
    let identity = matrix2_from_bits([0x3F80_0000, 0, 0, 0x3F80_0000]);
    let candidate = matrix2_from_bits([0x3EC0_0000, 0x3F20_0000, 0, 0x3F80_0000]);
    let expected = Dyadic::from_f32_bits(0x3FA0_0000);
    for (left, right) in [(&identity, &candidate), (&candidate, &identity)] {
        let residual = residual_infinity2(left, right);
        assert_eq!(residual.compare(&expected), Ordering::Equal);
        assert_eq!(residual.compare(&Dyadic::one()), Ordering::Greater);
    }
    let zero = matrix2_from_bits([0; 4]);
    assert_eq!(
        residual_infinity2(&identity, &zero).compare(&Dyadic::one()),
        Ordering::Equal,
        "a zero inverse must fail a strict residual < 1 requirement"
    );
}

#[test]
fn exact_product_oracle_preserves_overflow_cancellation() {
    let left = matrix2_from_bits([0x7F7F_FFFF, 0x7F7F_FFFF, 0x3F80_0000, 0x3F80_0000]);
    let right = matrix2_from_bits([0x7F7F_FFFF, 0x3F80_0000, 0xFF7F_FFFF, 0x3F80_0000]);
    let product = multiply2(&left, &right);
    assert!(
        product[0][0].is_zero(),
        "opposite extreme products cancel exactly"
    );
    assert!(product[1][0].is_zero());
    assert_eq!(
        product[0][1].compare(&Dyadic::from_f32_bits(0x7F7F_FFFF).multiply_u64(2)),
        Ordering::Equal
    );
    assert_eq!(product[1][1].compare(&Dyadic::from_i64(2)), Ordering::Equal);
}

#[test]
fn exact_dyadic_oracle_rejects_nonfinite_inputs() {
    for bits in [0x7F80_0000, 0xFF80_0000, 0x7FC0_0001] {
        assert!(
            std::panic::catch_unwind(|| Dyadic::from_f32_bits(bits)).is_err(),
            "nonfinite bits 0x{bits:08x} must not enter exact arithmetic"
        );
    }
}

#[test]
fn exact_psd_oracle_checks_a_nonleading_negative_principal_minor() {
    let matrix = matrix3_from_dyadics([[1, 1, 1], [1, 1, 1], [1, 1, 0]]);
    let leading_two_by_two = matrix[0][0]
        .multiply(&matrix[1][1])
        .subtract(&matrix[0][1].multiply(&matrix[1][0]));
    let nonleading_two_by_two = matrix[1][1]
        .multiply(&matrix[2][2])
        .subtract(&matrix[1][2].multiply(&matrix[2][1]));
    assert_ne!(matrix[0][0].compare(&Dyadic::zero()), Ordering::Less);
    assert_ne!(leading_two_by_two.compare(&Dyadic::zero()), Ordering::Less);
    assert_ne!(
        determinant3(&matrix).compare(&Dyadic::zero()),
        Ordering::Less
    );
    assert_eq!(
        nonleading_two_by_two.compare(&Dyadic::zero()),
        Ordering::Less
    );
    assert!(
        !principal_minor_nonnegative(&matrix),
        "the PSD oracle must inspect all seven principal minors"
    );
}

#[test]
fn exact_polar_oracle_resolves_reconstruction_boundary() {
    let identity = [0x3F80_0000, 0, 0, 0, 0x3F80_0000, 0, 0, 0, 0x3F80_0000];
    // Zero input has the exact absolute reconstruction allowance 4 * 2^-149.
    let four_quanta = [4, 0, 0, 0, 0, 0, 0, 0, 0];
    assert!(
        polar_case_violations("at reconstruction bound", [0; 9], identity, four_quanta).is_empty()
    );
    let five_quanta = [5, 0, 0, 0, 0, 0, 0, 0, 0];
    assert_eq!(
        polar_case_violations(
            "outside reconstruction bound",
            [0; 9],
            identity,
            five_quanta
        ),
        ["outside reconstruction bound exact mixed Frobenius reconstruction bound fails"]
    );
}

#[test]
fn exact_polar_oracle_resolves_psd_boundary() {
    let identity = [0x3F80_0000, 0, 0, 0, 0x3F80_0000, 0, 0, 0, 0x3F80_0000];
    // Adjacent binary32 values bracket -1/200000; ||S||inf is exactly one.
    let inside = [0xB6A7_C5AC, 0, 0, 0, 0x3F80_0000, 0, 0, 0, 0x3F80_0000];
    let outside = [0xB6A7_C5AD, 0, 0, 0, 0x3F80_0000, 0, 0, 0, 0x3F80_0000];
    assert!(polar_case_violations("inside PSD bound", inside, identity, inside).is_empty());
    assert_eq!(
        polar_case_violations("outside PSD bound", outside, identity, outside),
        ["outside PSD bound exact PSD allowance fails one of H's seven principal minors"]
    );
}

#[test]
fn math_polar_outputs_satisfy_exact_reconstruction_and_psd_allowance() {
    let probe = polar_probe_program();
    let output_count = POLAR_INPUTS.len() * 18;
    let ctfe = ctfe_values(&probe, "Math exact polar oracle", output_count);
    let native = native_values(
        &print_probe_program(&probe, output_count, false),
        "math-exact-polar-oracle",
        output_count,
        &[],
    );
    assert_eq!(ctfe.len(), output_count, "polar CTFE coefficient count");
    let mut violations = Vec::new();
    for (stage, actual) in [("CTFE", &ctfe), ("native", &native)] {
        for (matrix_index, input_bits) in POLAR_INPUTS.iter().enumerate() {
            let base = matrix_index * 18;
            let q_bits = std::array::from_fn(|index| actual[base + index] as u32);
            let s_bits = std::array::from_fn(|index| actual[base + 9 + index] as u32);
            violations.extend(polar_case_violations(
                &format!("{stage} polar fixture {matrix_index}"),
                *input_bits,
                q_bits,
                s_bits,
            ));
        }
    }
    assert_eq!(
        ctfe[27] as u32, 2,
        "rank-one subnormal factor retains the correctly rounded S11 coefficient"
    );
    assert_eq!(
        native[27] as u32, 2,
        "native rank-one subnormal factor retains the correctly rounded S11 coefficient"
    );
    assert!(
        violations.is_empty(),
        "Math polar exact-output disagreements:\n{}",
        violations.join("\n")
    );
}

fn print_probe_program(probe: &str, result_count: usize, ctfe: bool) -> String {
    let output_names = (0..result_count)
        .map(|index| format!("result_{index}"))
        .collect::<Vec<_>>();
    let entry = if ctfe { "#run" } else { "main :: ()" };
    let prints = output_names
        .iter()
        .map(|name| format!("    Basic.print(\"%\\n\", {name});\n"))
        .collect::<String>();
    format!(
        "#import \"Basic\";\n#import \"Math\";\n\
         {probe}\n\
         {entry} {{\n\
             {} := probe();\n\
         {prints}\
         }}\n",
        output_names.join(", ")
    )
}

#[test]
fn math_matrix2_inverse_matches_exact_dyadic_rounding_and_two_sided_residuals() {
    let probe = matrix_inverse_probe();
    let (expected, ..) = matrix2_inverse_reference();
    assert_eq!(
        &expected[1..],
        &[0x7F7F_FFFF, 0xF93F_FFFF, 0x797F_FFFF, 0x7F7F_FFFF],
        "the exact-dyadic inverse oracle retains the independently derived rounding witness"
    );
    let ctfe = ctfe_values(&probe, "Math exact Matrix2 inverse", expected.len());
    let native = native_values(
        &print_probe_program(&probe, expected.len(), false),
        "math-exact-matrix2-inverse",
        expected.len(),
        &[],
    );
    let expected = expected.map(u64::from);
    assert_eq!(ctfe, expected, "Matrix2 inverse CTFE exact dyadic oracle");
    assert_eq!(
        native, expected,
        "Matrix2 inverse native exact dyadic oracle"
    );
}

fn exact_rounding_probe() -> String {
    r#"
Oracle_Float32_Bits :: union { value: float; bits: u32; }
oracle_bits32 :: (value: float) -> u32 {
    bits: Oracle_Float32_Bits = ---;
    bits.value = value;
    return bits.bits;
}
probe :: () -> u32, u32, u32, u32, u32, u32, u32, u32 {
    negative_fraction: float = -1.25;
    positive_half: float = 1.5;
    negative_half: float = -1.5;
    negative_zero: float = Oracle_Float32_Bits.{bits = 0x80000000}.value;
    return oracle_bits32(Math.floor(negative_fraction)),
        oracle_bits32(Math.ceil(negative_fraction)),
        oracle_bits32(Math.round(negative_fraction)),
        oracle_bits32(Math.round(positive_half)),
        oracle_bits32(Math.round(negative_half)),
        oracle_bits32(Math.floor(negative_zero)),
        oracle_bits32(Math.ceil(negative_zero)),
        oracle_bits32(Math.round(negative_zero));
}
"#
    .to_owned()
}

#[test]
fn math_exact_float32_rounding_matches_explicit_bits() {
    let probe = exact_rounding_probe();
    let expected: [u32; 8] = [
        0xC000_0000,
        0xBF80_0000,
        0xBF80_0000,
        0x4000_0000,
        0xC000_0000,
        0x8000_0000,
        0x8000_0000,
        0x8000_0000,
    ];
    let ctfe = ctfe_values(&probe, "Math exact binary32 rounding", expected.len());
    let native = native_values(
        &print_probe_program(&probe, expected.len(), false),
        "math-exact-f32-rounding",
        expected.len(),
        &[],
    );
    let expected = expected.map(u64::from);
    assert_eq!(ctfe, expected, "exact binary32 rounding CTFE");
    assert_eq!(native, expected, "exact binary32 rounding native");
}

#[test]
fn mpfr_reference_resolves_exact_values_and_rounding_cells() {
    let exact_cases = [
        MathCase {
            name: "sin-zero",
            operation: Operation::Sin,
            input: 0.0,
            other: None,
        },
        MathCase {
            name: "exp-zero",
            operation: Operation::Exp,
            input: 0.0,
            other: None,
        },
        MathCase {
            name: "log-one",
            operation: Operation::Log,
            input: 1.0,
            other: None,
        },
        MathCase {
            name: "sqrt-four",
            operation: Operation::Sqrt,
            input: 4.0,
            other: None,
        },
    ];
    let expected = [0.0_f64, 1.0, 0.0, 2.0];
    for (case, expected) in exact_cases.into_iter().zip(expected) {
        let reference = certify(case);
        assert_eq!(
            reference.rounded.to_bits(),
            expected.to_bits(),
            "{}",
            case.name
        );
        assert_eq!(reference.lower, reference.upper, "{}", case.name);
    }

    let irrational = certify(MathCase {
        name: "sqrt-two",
        operation: Operation::Sqrt,
        input: 2.0,
        other: None,
    });
    assert_eq!(irrational.rounded.to_bits(), 0x3FF6_A09E_667F_3BCD);
    assert!(irrational.precision >= 128);
}

#[test]
fn mpfr_oracle_accepts_four_ulps_and_rejects_the_adjacent_outside_values() {
    let case = MathCase {
        name: "exact sqrt-four boundary",
        operation: Operation::Sqrt,
        input: 4.0,
        other: None,
    };
    let reference = certify(case);
    // Below 2, representable spacing is half the mathematical ULP at 2.
    for bits in [0x4000_0000_0000_0004, 0x3FFF_FFFF_FFFF_FFF8] {
        assert!(binary64_disagreement(case, "boundary", bits, &reference).is_none());
    }
    for bits in [
        0x4000_0000_0000_0005,
        0x3FFF_FFFF_FFFF_FFF7,
        0,
        0x7FF0_0000_0000_0000,
        0xFFF0_0000_0000_0000,
        0x7FF8_0000_0000_0001,
    ] {
        assert!(
            binary64_disagreement(case, "outside", bits, &reference).is_some(),
            "invalid answer 0x{bits:016x} must be rejected"
        );
    }
}

#[test]
fn math_binary64_transcendentals_match_independent_mpfr_at_ctfe_and_native() {
    let disagreements = binary64_disagreements(&binary64_cases());
    assert!(
        disagreements.is_empty(),
        "Math binary64 MPFR disagreements:\n{}",
        disagreements.join("\n")
    );
}

#[test]
fn math_binary32_rounding_functions_match_independent_mpfr_at_ctfe_and_native() {
    let disagreements = binary32_disagreements(&binary32_cases());
    assert!(
        disagreements.is_empty(),
        "Math binary32 MPFR disagreements:\n{}",
        disagreements.join("\n")
    );
}
