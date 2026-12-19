/// Format a rejected array extent with its source expression.
pub fn array_extent_not_compile_time_integer_message(expression: &str) -> String {
    format!("Array extent expression is not a compile-time integer: `{expression}`.")
}

/// Render a compile-time fault as the sentence shown to Jai source users.
pub fn compile_time_fault_sentence(message: &str) -> String {
    let message = message.trim();
    if matches!(message, "integer division by zero" | "division by zero") {
        return "Division by zero.".into();
    }
    let mut characters = message.chars();
    let mut sentence: String = characters
        .next()
        .map(|first| first.to_uppercase().chain(characters).collect())
        .unwrap_or_else(|| "Compile-time execution failed".into());
    if !matches!(sentence.chars().last(), Some('.' | '!' | '?')) {
        sentence.push('.');
    }
    sentence
}
