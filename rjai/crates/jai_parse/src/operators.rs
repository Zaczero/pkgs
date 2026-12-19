//! Single language-wide binary-operator specification.
//!
//! Every expression evaluator in the compiler (the real parser, the CTFE constant
//! evaluator, the module-parameter evaluator, and the `#if` condition parser) must
//! derive binding power from this table. A larger number binds more tightly.
//! Only relative order matters: a bitwise mask binds before a comparison,
//! so `status & mask != 0` tests the masked bits.

/// Left- or right-associative binding for a binary operator.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Associativity {
    Left,
    Right,
}

/// Canonical lexical spelling for an operator which can participate in an
/// expression. This is syntax identity, not a semantic operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct OperatorToken(&'static str);

impl OperatorToken {
    pub const fn text(self) -> &'static str {
        self.0
    }
}

/// Parser-owned role for an expression operator. A token such as `-`, `*`,
/// `&`, `<<`, or `..` is not assigned a meaning until the parser has accepted
/// the production which contains it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SyntaxOperator {
    Prefix(OperatorToken),
    Infix(OperatorToken),
}

/// Grammar role in which an operator discriminant is interpreted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SyntaxOperatorRole {
    Prefix,
    Infix,
}

/// One binary operator's text, binding power, and associativity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BinaryOperator {
    pub text: &'static str,
    /// Higher binds tighter. Dense levels shared by every consumer.
    pub binding_power: u8,
    pub associativity: Associativity,
}

impl BinaryOperator {
    pub const fn token(&self) -> OperatorToken {
        OperatorToken(self.text)
    }
}

/// Unary and explicit `cast(T)` binding power, tighter than every binary operator.
pub const PREFIX_BINDING_POWER: u8 = 13;

/// Complete binary-operator ladder. Source of truth for precedence and associativity.
///
/// Levels (low → high binding power):
/// 1  assignment family (right-assoc)
/// 2  range `..`
/// 3  `||`
/// 4  `&&`
/// 5  `==` `!=`
/// 6  `<` `>` `<=` `>=`
/// 7  `|`
/// 8  `^`
/// 9  `+` `-`
/// 10 `&`
/// 11 shifts / rotates
/// 12 `*` `/` `%`
macro_rules! binary_operators {
    ($($kind:ident: $power:literal $assoc:ident $(=> $member:ident)?),+;
     $($other:ident => $spelling:expr),+ $(,)?) => {
        pub const BINARY_OPERATORS: &[BinaryOperator] = &[$(BinaryOperator {
            text: crate::TokenKind::$kind.spelling().unwrap(), binding_power: $power, associativity: Associativity::$assoc,
        }),+];
        fn named_infix_value(text: &str) -> Option<u32> {
            $($(const $member: &str = crate::TokenKind::$kind.spelling().unwrap();)?)+
            match text {
                $($($member => Some(abi::$member),)?)+
                _ => None,
            }
        }
        fn named_spelling(value: u32) -> Option<&'static str> {
            match value {
                $($(abi::$member => crate::TokenKind::$kind.spelling(),)?)+
                $(abi::$other => Some($spelling),)+
                _ => None,
            }
        }
        /// Syntax provides the spelling; the schema provides the number. The
        /// generator must not look up a new member through yesterday's ids.
        pub fn compiler_operator_member_spelling(name: &str) -> Option<&'static str> {
            match name {
                $($(stringify!($member) => crate::TokenKind::$kind.spelling(),)?)+
                $(stringify!($other) => Some($spelling),)+
                _ => None,
            }
        }
        /// The flat grammar handles `:=` as a declaration separator. `===`
        /// has no public Compiler operator discriminant.
        pub(crate) fn binding(kind: crate::TokenKind) -> Option<(u8,u8)> {
            use crate::TokenKind as K;
            if kind == K::ColonEq {return None;}
            let (power,assoc) = match kind {
                $(K::$kind => ($power, Associativity::$assoc),)+
                K::TripleEq => (5, Associativity::Left),
                _ => return None,
            };
            Some((power,power + u8::from(assoc == Associativity::Left)))
        }
    }
}

// Grammar order does not determine the public ABI.
binary_operators! {
    Eq: 1 Right,
    ColonEq: 1 Right,
    AddAssign: 1 Right => PLUS_ASSIGN,
    SubAssign: 1 Right => MINUS_ASSIGN,
    MulAssign: 1 Right => TIMES_ASSIGN,
    DivAssign: 1 Right => DIV_ASSIGN,
    ModAssign: 1 Right => MOD_ASSIGN,
    AndAssign: 1 Right => BITWISE_AND_ASSIGN,
    OrAssign: 1 Right => BITWISE_OR_ASSIGN,
    XorAssign: 1 Right => BITWISE_XOR_ASSIGN,
    ShlAssign: 1 Right => SHIFT_LEFT_ASSIGN,
    ShrAssign: 1 Right => SHIFT_RIGHT_ASSIGN,
    RotLAssign: 1 Right => ROTATE_LEFT_ASSIGN,
    RotRAssign: 1 Right => ROTATE_RIGHT_ASSIGN,
    LogicalAndAssign: 1 Right => LOGICAL_AND_ASSIGN,
    LogicalOrAssign: 1 Right => LOGICAL_OR_ASSIGN,
    DotDot: 2 Left,
    LogicalOr: 3 Left => LOGICAL_OR,
    LogicalAnd: 4 Left => LOGICAL_AND,
    EqEq: 5 Left => IS_EQUAL,
    NotEq: 5 Left => IS_NOT_EQUAL,
    Less: 6 Left,
    Greater: 6 Left,
    LessEq: 6 Left => LESS_OR_EQUAL,
    GreaterEq: 6 Left => GREATER_OR_EQUAL,
    Pipe: 7 Left,
    Caret: 8 Left,
    Amp: 10 Left,
    Shl: 11 Left => SHIFT_LEFT,
    Shr: 11 Left => SHIFT_RIGHT,
    RotL: 11 Left => ROTATE_LEFT,
    RotR: 11 Left => ROTATE_RIGHT,
    Plus: 9 Left,
    Minus: 9 Left,
    Star: 12 Left,
    Slash: 12 Left,
    Percent: 12 Left;

    POINTER_DEREFERENCE => crate::TokenKind::Shl.spelling().unwrap(),
    POSTFIX_DEREFERENCE => ".*",
    ARRAY_SUBSCRIPT => OperatorName::Index.text(),
}

mod abi {
    include!("../generated/operator_types.rs");
}

pub const COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT: u32 = abi::ARRAY_SUBSCRIPT;

// CodeTree exposes these values and spellings, but enum reflection has no
// corresponding named members.
pub const UNNAMED_OPERATOR_TYPES: &[(u32, &str)] = &[
    (256, crate::TokenKind::ColonEq.spelling().unwrap()),
    (269, crate::TokenKind::DotDot.spelling().unwrap()),
    (283, OperatorName::IndexSet.text()),
    (284, OperatorName::PointerIndex.text()),
];

/// Compiler `Operator_Type` for a parser-owned expression operator. Prefix
/// `<<` is pointer dereference; infix `<<` is a left shift. Single-character
/// operators retain their ASCII value.
pub fn compiler_operator_type_value(operator: SyntaxOperator) -> Option<u32> {
    let token = match operator {
        SyntaxOperator::Prefix(token) if token.text() == "<<" => {
            return Some(abi::POINTER_DEREFERENCE);
        },
        SyntaxOperator::Prefix(token) | SyntaxOperator::Infix(token) => token,
    };
    let text = token.text();
    if text.len() == 1 {
        return Some(u32::from(text.as_bytes()[0]));
    }
    named_infix_value(text).or_else(|| unnamed_value(text))
}

fn unnamed_value(text: &str) -> Option<u32> {
    UNNAMED_OPERATOR_TYPES
        .iter()
        .find_map(|&(id, spelling)| (text == spelling).then_some(id))
}

/// Interpret a Compiler operator discriminant in its actual syntax role.
///
/// A discriminant can have different meanings in prefix and infix positions;
/// round-tripping through the canonical encoder rejects a role mismatch.
pub fn compiler_operator_from_type(value: u32, role: SyntaxOperatorRole) -> Option<SyntaxOperator> {
    let spelling = compiler_operator_type_spelling(value)?;
    let operator = match role {
        SyntaxOperatorRole::Prefix => SyntaxOperator::Prefix(prefix_operator(spelling.as_bytes())?),
        SyntaxOperatorRole::Infix => {
            SyntaxOperator::Infix(binary_operator(spelling.as_bytes())?.token())
        },
    };
    (compiler_operator_type_value(operator) == Some(value)).then_some(operator)
}

/// Compiler `Operator_Type` value for an overload name parsed by
/// [`operator_name`].
pub fn compiler_operator_type_for_name(operator: OperatorName) -> Option<u32> {
    match operator {
        OperatorName::Symbol(token) => compiler_operator_type_value(SyntaxOperator::Infix(token)),
        OperatorName::Index => Some(abi::ARRAY_SUBSCRIPT),
        OperatorName::IndexSet | OperatorName::PointerIndex => unnamed_value(operator.text()),
    }
}

/// Compiler `Operator_Type` value for postfix pointer dereference (`value.*`).
pub fn compiler_postfix_dereference_operator_type() -> u32 {
    abi::POSTFIX_DEREFERENCE
}

/// Jai spelling for a Compiler `Operator_Type` discriminant.
pub fn compiler_operator_type_spelling(value: u32) -> Option<String> {
    if value < 127 {
        return char::from_u32(value).map(|character| character.to_string());
    }
    named_spelling(value)
        .or_else(|| {
            UNNAMED_OPERATOR_TYPES
                .iter()
                .find_map(|&(id, spelling)| (value == id).then_some(spelling))
        })
        .map(str::to_owned)
}

/// Look up the full operator record, if any.
#[inline]
pub fn binary_operator(operator: &[u8]) -> Option<&'static BinaryOperator> {
    BINARY_OPERATORS
        .iter()
        .find(|entry| entry.text.as_bytes() == operator)
}

/// Look up a canonical expression token without retaining source bytes.
#[inline]
pub fn operator_token(operator: &[u8]) -> Option<OperatorToken> {
    binary_operator(operator)
        .map(BinaryOperator::token)
        .or(match operator {
            b"~" => Some(OperatorToken("~")),
            b"!" => Some(OperatorToken("!")),
            _ => None,
        })
}

/// Prefix operators accepted by the expression grammar.
#[inline]
pub fn prefix_operator(operator: &[u8]) -> Option<OperatorToken> {
    let token = operator_token(operator)?;
    matches!(
        token.text(),
        "+" | "-" | "!" | "~" | "*" | "&" | ".." | "<<"
    )
    .then_some(token)
}

/// Name used only for declaration syntax. Index forms are not single lexical
/// tokens, so they remain separate names rather than being added to
/// [`OperatorToken`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum OperatorName {
    Symbol(OperatorToken),
    Index,
    IndexSet,
    PointerIndex,
}

impl OperatorName {
    pub const fn text(self) -> &'static str {
        match self {
            Self::Symbol(token) => token.text(),
            Self::Index => "[]",
            Self::IndexSet => "[]=",
            Self::PointerIndex => "*[]",
        }
    }
}

pub fn operator_name(operator: &[u8]) -> Option<OperatorName> {
    match operator {
        b"[]" => Some(OperatorName::Index),
        b"[]=" => Some(OperatorName::IndexSet),
        b"*[]" => Some(OperatorName::PointerIndex),
        _ => operator_token(operator).map(OperatorName::Symbol),
    }
}

/// Look up binding power and right-associativity for a binary operator spelling.
///
/// Returns `(binding_power, right_associative)`. Unknown operators yield `None` so a
/// Pratt loop can stop cleanly. Derived only from [`BINARY_OPERATORS`] — no second table.
#[inline]
pub fn binary_binding(operator: &[u8]) -> Option<(u8, bool)> {
    let entry = binary_operator(operator)?;
    Some((
        entry.binding_power,
        entry.associativity == Associativity::Right,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bitwise_band_binds_tighter_than_comparisons() {
        let eq = binary_binding(b"==").unwrap().0;
        let rel = binary_binding(b"<").unwrap().0;
        let or = binary_binding(b"|").unwrap().0;
        let xor = binary_binding(b"^").unwrap().0;
        let and = binary_binding(b"&").unwrap().0;
        assert!(
            or > eq && or > rel,
            "| must bind tighter than equality/relational"
        );
        assert!(
            xor > eq && xor > rel,
            "^ must bind tighter than equality/relational"
        );
        assert!(
            and > eq && and > rel,
            "& must bind tighter than equality/relational"
        );
        assert!(
            and > xor && xor > or,
            "bitwise band internal order is & > ^ > |"
        );
    }

    #[test]
    fn shifts_and_masks_bind_before_addition() {
        let add = binary_binding(b"+").unwrap().0;
        let mul = binary_binding(b"*").unwrap().0;
        let shift = binary_binding(b"<<").unwrap().0;
        let and = binary_binding(b"&").unwrap().0;
        assert!(mul > shift && shift > and && and > add);
        assert!(PREFIX_BINDING_POWER > mul);
    }

    #[test]
    fn binary_table_entries_have_canonical_tokens() {
        for entry in BINARY_OPERATORS {
            let token = operator_token(entry.text.as_bytes())
                .expect("binary table entry has a canonical token");
            assert_eq!(token.text(), entry.text);
            assert_eq!(entry.token(), token);
        }
        assert_eq!(operator_token(b"!").map(OperatorToken::text), Some("!"));
        assert_eq!(operator_token(b"~").map(OperatorToken::text), Some("~"));
        assert_eq!(prefix_operator(b"="), None);
        assert_eq!(prefix_operator(b"-").map(OperatorToken::text), Some("-"));
    }

    #[test]
    fn compiler_operator_decoding_requires_the_selected_syntax_role() {
        let shift = SyntaxOperator::Infix(binary_operator(b"<<").unwrap().token());
        let dereference = SyntaxOperator::Prefix(prefix_operator(b"<<").unwrap());
        let shift_value = compiler_operator_type_value(shift).unwrap();
        let dereference_value = compiler_operator_type_value(dereference).unwrap();
        assert_ne!(shift_value, dereference_value);
        assert_eq!(
            compiler_operator_from_type(shift_value, SyntaxOperatorRole::Infix),
            Some(shift)
        );
        assert_eq!(
            compiler_operator_from_type(dereference_value, SyntaxOperatorRole::Prefix),
            Some(dereference)
        );
        assert_eq!(
            compiler_operator_from_type(shift_value, SyntaxOperatorRole::Prefix),
            None
        );
        assert_eq!(
            compiler_operator_from_type(dereference_value, SyntaxOperatorRole::Infix),
            None
        );
        assert_eq!(
            compiler_operator_from_type(u32::from(b'='), SyntaxOperatorRole::Prefix),
            None
        );
        assert_eq!(
            compiler_operator_from_type(
                COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT,
                SyntaxOperatorRole::Infix
            ),
            None
        );
    }

    #[test]
    fn compiler_operator_values_round_trip_without_relying_on_grammar_order() {
        for entry in BINARY_OPERATORS {
            let operator = SyntaxOperator::Infix(entry.token());
            let value = compiler_operator_type_value(operator).unwrap();
            assert_eq!(
                compiler_operator_from_type(value, SyntaxOperatorRole::Infix),
                Some(operator)
            );
            assert_eq!(
                compiler_operator_type_for_name(OperatorName::Symbol(entry.token())),
                Some(value)
            );
        }
        for (name, value) in [
            (OperatorName::Index, 500),
            (OperatorName::IndexSet, 283),
            (OperatorName::PointerIndex, 284),
        ] {
            assert_eq!(compiler_operator_type_for_name(name), Some(value));
            assert_eq!(
                compiler_operator_type_spelling(value).as_deref(),
                Some(name.text())
            );
        }
        assert_eq!(
            compiler_operator_type_value(SyntaxOperator::Infix(operator_token(b"+").unwrap())),
            Some(u32::from(b'+'))
        );
        assert_eq!(
            compiler_operator_type_spelling(127),
            None,
            "ASCII DEL is not a source operator"
        );
    }

    #[test]
    fn declaration_operator_names_keep_nonlexical_index_forms_separate() {
        assert_eq!(
            operator_name(b"+"),
            Some(OperatorName::Symbol(operator_token(b"+").unwrap()))
        );
        assert_eq!(operator_name(b"[]"), Some(OperatorName::Index));
        assert_eq!(operator_name(b"[]="), Some(OperatorName::IndexSet));
        assert_eq!(operator_name(b"*[]"), Some(OperatorName::PointerIndex));
        assert_eq!(operator_name(b"++"), None);
    }

    #[test]
    fn unknown_operators_have_no_binding_or_identity() {
        assert!(binary_binding(b"??").is_none());
        assert!(binary_binding(b"+++").is_none());
        assert!(operator_token(b"??").is_none());
    }
}
