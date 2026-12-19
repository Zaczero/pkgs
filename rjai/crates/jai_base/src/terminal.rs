use std::fmt::Write;

/// Escape control characters before untrusted text is written to a terminal.
pub fn escape_terminal_controls(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        match character {
            '\n' => escaped.push_str("\\n"),
            '\r' => escaped.push_str("\\r"),
            '\t' => escaped.push_str("\\t"),
            character if character.is_control() => {
                write!(escaped, "\\u{{{:x}}}", character as u32)
                    .expect("writing to a String cannot fail");
            },
            character => escaped.push(character),
        }
    }
    escaped
}

/// Escape terminal controls while retaining line breaks that structure a
/// multi-line human diagnostic.
pub fn escape_terminal_controls_preserving_lines(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        if let Some(line) = line.strip_suffix('\n') {
            escaped.push_str(&escape_terminal_controls(line));
            escaped.push('\n');
        } else {
            escaped.push_str(&escape_terminal_controls(line));
        }
    }
    escaped
}
