//! Flat Jai syntax: lex borrowed source once, then parse a complete file, its
//! outline, or a parser-issued procedure body without re-lexing.

#![forbid(unsafe_code)]
#![deny(clippy::disallowed_types)]

mod assembly;
pub use assembly::{AsmLine, AsmOperand};
pub mod here_string;
mod lexer;
pub mod literal;
pub mod number;
mod parser;
mod token;
mod tree;

pub use lexer::{Lexed, identifier_continuation_text, is_plain_identifier, lex, lex_relative};
pub use literal::{
    IntegerLiteralError, Literal, LiteralError, NumberKind, StringLiteralError,
    StringLiteralErrorKind, decode_integer_literal, decode_note_text,
    decode_quoted_bytes as decode_string_literal, decode_wide_integer_literal, normalize_number,
    normalize_number_literal, quote_string_literal,
};
pub use parser::{
    GeneratedRole, GeneratedSource, OwnedParsed, Parsed, inlining_modifier, parse,
    parse_aggregate_body_range_from, parse_body_range, parse_body_range_from,
    parse_expression_owned, parse_expression_range, parse_full, parse_full_owned,
    parse_item_range_from, parse_outline, parse_outline_owned, parse_statement_range_from,
    parse_statements_owned, parse_tokens, parse_tokens_outline,
};
pub use token::{DirectiveKind, TokenFlags, TokenId, TokenKind, TokenStream};
pub use tree::*;

pub mod operators;
pub use operators::{
    COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT, SyntaxOperator, SyntaxOperatorRole,
    compiler_operator_from_type, compiler_operator_type_for_name, compiler_operator_type_spelling,
    compiler_operator_type_value, compiler_postfix_dereference_operator_type, operator_token,
};
