//! Operators retained on symbolic constant expressions.

/// Semantic operation selected from a parser-owned prefix operator.
///
/// The unsupported variant still retains the canonical parser token so a
/// caller can report the ordinary constant-evaluator refusal without falling
/// back to source spelling.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantUnaryOperation {
    Plus,
    Minus,
    BitNot,
    LogicalNot,
    Unsupported(&'static str),
}

/// Semantic operation selected from a parser-owned infix operator.
///
/// Assignment, range, rotate, and other parser-valid forms are represented as
/// typed unsupported operations. This keeps malformed or out-of-subset input
/// on the evaluator's existing refusal path instead of consulting token text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantBinaryOperation {
    LogicalOr,
    LogicalAnd,
    Equal,
    NotEqual,
    Less,
    LessEqual,
    Greater,
    GreaterEqual,
    BitOr,
    BitXor,
    BitAnd,
    ShiftLeft,
    ShiftRight,
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
    Unsupported(&'static str),
}

impl ConstantBinaryOperation {
    /// Operators defined only on numbers (and enums), not on every type.
    pub fn is_arithmetic_or_bitwise(self) -> bool {
        matches!(
            self,
            Self::BitOr
                | Self::BitXor
                | Self::BitAnd
                | Self::ShiftLeft
                | Self::ShiftRight
                | Self::Add
                | Self::Subtract
                | Self::Multiply
                | Self::Divide
                | Self::Remainder
        )
    }
}
