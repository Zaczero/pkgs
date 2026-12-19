use jai_base::TicketSource;

use super::*;

static NEXT_TEST_SOURCE: TicketSource = TicketSource::new();

pub(super) fn constant_source_input(source: &[u8]) -> ConstantOperand {
    let source_number = NEXT_TEST_SOURCE.try_issue().unwrap().get();
    let owner = jai_base::UnitFingerprint::physical(
        &format!("/constant-evaluation-test-{source_number}.jai"),
        "test",
        "host",
        "test",
    );
    let origin =
        crate::source::private_source_origin(std::sync::Arc::from(source), None, owner, None);
    ConstantOperand::from_snapshot(origin, jai_base::TextRange::new(0, source.len())).unwrap()
}

pub(super) fn constant_expression(kind: ConstantExpressionKind) -> ConstantExpression {
    fn spelling(kind: &ConstantExpressionKind) -> String {
        match kind {
            ConstantExpressionKind::Resolved(_) => "0".into(),
            ConstantExpressionKind::Literal(value) | ConstantExpressionKind::Name(value) => {
                value.clone()
            },
            ConstantExpressionKind::LiteralBytes(value) => {
                String::from_utf8_lossy(value).into_owned()
            },
            ConstantExpressionKind::RuntimeValue(value)
            | ConstantExpressionKind::RequiresExecution(value) => value.clone(),
            ConstantExpressionKind::Binder(_) => "$N".into(),
            ConstantExpressionKind::Member { base, member } => {
                format!("{}.{member}", base.render())
            },
            ConstantExpressionKind::Prefix {
                operator, value, ..
            } => {
                let operator = match operator {
                    ConstantUnaryOperation::Plus => "+",
                    ConstantUnaryOperation::Minus => "-",
                    ConstantUnaryOperation::BitNot => "~",
                    ConstantUnaryOperation::LogicalNot => "!",
                    ConstantUnaryOperation::Unsupported(token) => token,
                };
                format!("{operator}{}", value.render())
            },
            ConstantExpressionKind::WrappedInteger { value, .. } => value.render(),
            ConstantExpressionKind::Infix {
                operator,
                left,
                right,
                ..
            } => {
                let operator = match operator {
                    ConstantBinaryOperation::Add => "+",
                    ConstantBinaryOperation::Subtract => "-",
                    ConstantBinaryOperation::Multiply => "*",
                    ConstantBinaryOperation::Divide => "/",
                    ConstantBinaryOperation::Remainder => "%",
                    ConstantBinaryOperation::Equal => "==",
                    ConstantBinaryOperation::NotEqual => "!=",
                    ConstantBinaryOperation::Less => "<",
                    ConstantBinaryOperation::LessEqual => "<=",
                    ConstantBinaryOperation::Greater => ">",
                    ConstantBinaryOperation::GreaterEqual => ">=",
                    ConstantBinaryOperation::BitAnd => "&",
                    ConstantBinaryOperation::BitOr => "|",
                    ConstantBinaryOperation::BitXor => "^",
                    ConstantBinaryOperation::ShiftLeft => "<<",
                    ConstantBinaryOperation::ShiftRight => ">>",
                    ConstantBinaryOperation::LogicalAnd => "&&",
                    ConstantBinaryOperation::LogicalOr => "||",
                    ConstantBinaryOperation::Unsupported(token) => token,
                };
                format!("{} {operator} {}", left.render(), right.render())
            },
            ConstantExpressionKind::NumericCast {
                source,
                target,
                mode,
                value,
            } => format!(
                "cast({source:?} -> {target:?}, {mode:?}, {})",
                value.render()
            ),
            ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => format!(
                "ifx {} then {} else {}",
                condition.render(),
                then.render(),
                otherwise.render()
            ),
        }
    }

    let bytes = spelling(&kind).into_bytes();
    let input = constant_source_input(&bytes);
    ConstantExpression::new(input, kind)
}
