/// Shared print/log overload policy and HostEffect Output contract.
///
/// `print` has two seeded shapes: control `(format, to_standard_error := false)`
/// for Basic's `log_error` stderr path, and variadic `(format, args: ..Any)`.
/// Exact bool matching alone always picks control; when a constant format still
/// has a `%` slot that choice is wrong. Scoring uses
/// [`print_format_control_score_penalty`] so both engines never re-decide.
///
/// After resolution, call-site lowering encodes the decision into JIR:
/// - control: `Output { error }` from the flag; arguments = `[format]` only
/// - variadic: `Output { error: false }` (or named stderr); arguments =
///   `[format, ...values]`
///
/// Engines must trust that shape. A trailing bool in `arguments` is a format
/// value, never a second channel for the stderr flag.
pub fn format_string_has_slot(format: &[u8]) -> bool {
    let mut cursor = 0;
    while cursor < format.len() {
        if format[cursor] == b'\\' && format.get(cursor + 1) == Some(&b'%') {
            cursor += 2;
            continue;
        }
        if format[cursor] != b'%' {
            cursor += 1;
            continue;
        }
        return true;
    }
    false
}

/// Score penalty added when ranking a print/log candidate. Non-zero only for
/// the non-variadic control overload against a constant format that still has
/// a `%` slot — enough to beat the exact-bool cost-0 match.
pub fn print_format_control_score_penalty(format: &[u8], candidate_is_variadic: bool) -> u32 {
    if candidate_is_variadic || !format_string_has_slot(format) {
        0
    } else {
        100
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn print_format_control_penalty_prefers_pack_when_format_has_slot() {
        jai_base::run_on_compiler_stack(|| {
            assert_eq!(print_format_control_score_penalty(b"found:%\n", false), 100);
            assert_eq!(print_format_control_score_penalty(b"found:%\n", true), 0);
            assert_eq!(print_format_control_score_penalty(b"hello", false), 0);
            assert_eq!(
                print_format_control_score_penalty(b"plain message", false),
                0
            );
            assert!(format_string_has_slot(b"%"));
            assert!(!format_string_has_slot(b"no slots here"));
        });
    }

    #[test]
    fn print_format_slot_detection_skips_escaped_percent_pairs() {
        jai_base::run_on_compiler_stack(|| {
            assert!(format_string_has_slot(b"100%%"));
            assert!(format_string_has_slot(b"100%% %"));
            assert!(!format_string_has_slot(b"\\%"));
            assert!(format_string_has_slot(b"%x"));
            assert_eq!(print_format_control_score_penalty(b"100%%", false), 100);
            assert_eq!(print_format_control_score_penalty(b"100%% %", false), 100);
        });
    }
}
