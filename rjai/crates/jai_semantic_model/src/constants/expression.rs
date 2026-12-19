use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use jai_base::{Diagnostic, DiagnosticSourceSpan, SemanticCause};

use super::float_bits::FloatWidth;
use super::operations::{ConstantBinaryOperation, ConstantUnaryOperation};
use super::values::{ConstId, ConstantInterner, ConstantValue};
use crate::{GenericParameterId, IntegerRepresentation};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantFloatPrecision {
    /// Checked operation facts have not been supplied.
    Unresolved,
    /// The checker confirmed an untyped numeric operation.
    Untyped,
    /// The checker selected this operation width.
    Typed(FloatWidth),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantNumericType {
    UntypedInteger,
    UntypedFloat,
    Integer(IntegerRepresentation),
    Float(FloatWidth),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantNumericTarget {
    Integer(IntegerRepresentation),
    Float(FloatWidth),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ConstantNumericCastMode {
    Checked,
    Unchecked,
    Truncate,
    Reinterpret,
}

fn feed_const_id_counted(hasher: &mut blake3::Hasher, byte_count: &mut Option<u64>, id: ConstId) {
    match id {
        ConstId::Interned(index) => {
            update_fingerprint_counted(hasher, byte_count, b"interned-constant");
            update_fingerprint_counted(hasher, byte_count, &index.to_le_bytes());
        },
        ConstId::PublishedImage(index) => {
            update_fingerprint_counted(hasher, byte_count, b"published-image-constant");
            update_fingerprint_counted(hasher, byte_count, &index.to_le_bytes());
        },
    }
}

fn update_fingerprint_counted(
    hasher: &mut blake3::Hasher,
    byte_count: &mut Option<u64>,
    bytes: &[u8],
) {
    if let Some(count) = byte_count {
        *count = count.saturating_add(bytes.len() as u64);
    }
    hasher.update(bytes);
}

/// Adapts `Hash` for owner-issued identities to the portable semantic digest.
struct SemanticFingerprintHasher<'a> {
    hasher: &'a mut blake3::Hasher,
    byte_count: &'a mut Option<u64>,
}

impl Hasher for SemanticFingerprintHasher<'_> {
    fn finish(&self) -> u64 {
        // `Hash::hash` only writes into this adapter; BLAKE3 owns finalization.
        0
    }

    fn write(&mut self, bytes: &[u8]) {
        let length = u64::try_from(bytes.len()).expect("source-use hash input fits u64");
        self.write_u64(length);
        update_fingerprint_counted(self.hasher, self.byte_count, bytes);
    }

    fn write_u8(&mut self, value: u8) {
        update_fingerprint_counted(self.hasher, self.byte_count, &[value]);
    }

    fn write_u32(&mut self, value: u32) {
        update_fingerprint_counted(self.hasher, self.byte_count, &value.to_le_bytes());
    }

    fn write_u64(&mut self, value: u64) {
        update_fingerprint_counted(self.hasher, self.byte_count, &value.to_le_bytes());
    }

    fn write_usize(&mut self, value: usize) {
        self.write_u64(u64::try_from(value).expect("source-use hash length fits u64"));
    }
}

#[derive(Clone, Debug)]
pub struct ConstantOperand(Arc<ConstantOperandSite>);

#[derive(Debug)]
struct ConstantOperandSite {
    source: DiagnosticSourceSpan,
    source_use: Option<crate::SourceUse>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConstantEvaluationFailure {
    source: DiagnosticSourceSpan,
    cause: SemanticCause,
}

impl ConstantEvaluationFailure {
    pub fn from_cause(source: DiagnosticSourceSpan, cause: SemanticCause) -> Self {
        debug_assert_eq!(
            cause.diagnostic().location().retained_source(),
            Some(&source)
        );
        Self { source, cause }
    }

    pub fn cause(&self) -> &SemanticCause {
        &self.cause
    }

    pub fn diagnostic(&self) -> &Diagnostic {
        self.cause.diagnostic()
    }

    pub fn source(&self) -> &DiagnosticSourceSpan {
        &self.source
    }

    pub fn same_cause(&self, other: &Self) -> bool {
        self.cause.same_cause(&other.cause)
    }
}

impl ConstantOperand {
    /// Create an operand that retains only its diagnostic source.
    ///
    /// Use this when the expression cannot perform lexical name lookup; HIR
    /// name operands must use [`Self::new_with_source_use`].
    pub fn new(source: DiagnosticSourceSpan) -> Self {
        Self::new_with_source_use(source, None)
    }

    /// Retain the lexical lookup provenance for a source expression when it
    /// can name a declaration.
    pub fn new_with_source_use(
        source: DiagnosticSourceSpan,
        source_use: Option<crate::SourceUse>,
    ) -> Self {
        Self(Arc::new(ConstantOperandSite { source, source_use }))
    }

    pub fn from_snapshot(
        source: Arc<jai_base::SourceOriginSnapshot>,
        range: jai_base::TextRange,
    ) -> Result<Self, jai_base::DiagnosticSourceSpanError> {
        DiagnosticSourceSpan::new(source, range).map(Self::new)
    }

    pub fn source(&self) -> &DiagnosticSourceSpan {
        &self.0.source
    }

    /// The exact source occurrence used if this operand participates in name lookup.
    pub fn source_use(&self) -> Option<&crate::SourceUse> {
        self.0.source_use.as_ref()
    }
}

impl PartialEq for ConstantOperand {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for ConstantOperand {}

impl Hash for ConstantOperand {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::ptr::hash(Arc::as_ptr(&self.0), state);
    }
}

#[derive(Clone, Debug)]
pub struct ConstantExpression {
    operand: ConstantOperand,
    kind: ConstantExpressionKind,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ConstantExpressionKind {
    Resolved(ConstId),
    Literal(String),
    LiteralBytes(Vec<u8>),
    Name(String),
    /// A checked runtime value; the spelling is retained only for diagnostics.
    RuntimeValue(String),
    /// A compile-time call whose source owner must execute it to obtain a value.
    RequiresExecution(String),
    Binder(GenericParameterId),
    Member {
        base: Box<ConstantExpression>,
        member: String,
    },
    Prefix {
        operator: ConstantUnaryOperation,
        value: Box<ConstantExpression>,
        float_precision: ConstantFloatPrecision,
    },
    /// The result of an integer operation constrained to its declared width.
    WrappedInteger {
        representation: IntegerRepresentation,
        value: Box<ConstantExpression>,
    },
    Infix {
        operator: ConstantBinaryOperation,
        left: Box<ConstantExpression>,
        right: Box<ConstantExpression>,
        float_precision: ConstantFloatPrecision,
    },
    /// A checker-selected numeric conversion, applied before its parent operation.
    NumericCast {
        source: ConstantNumericType,
        target: ConstantNumericTarget,
        mode: ConstantNumericCastMode,
        value: Box<ConstantExpression>,
    },
    /// `ifx condition then value else otherwise`; only the selected branch is
    /// evaluated.
    Conditional {
        condition: Box<ConstantExpression>,
        then: Box<ConstantExpression>,
        otherwise: Box<ConstantExpression>,
    },
}

impl ConstantExpression {
    pub fn new(operand: ConstantOperand, kind: ConstantExpressionKind) -> Self {
        Self { operand, kind }
    }

    pub fn operand(&self) -> &ConstantOperand {
        &self.operand
    }

    pub fn source(&self) -> &DiagnosticSourceSpan {
        self.operand.source()
    }

    /// The exact lexical occurrence used if this expression participates in name lookup.
    pub fn source_use(&self) -> Option<&crate::SourceUse> {
        self.operand.source_use()
    }

    pub fn kind(&self) -> &ConstantExpressionKind {
        &self.kind
    }

    pub fn with_kind(&self, kind: ConstantExpressionKind) -> Self {
        Self {
            operand: self.operand.clone(),
            kind,
        }
    }
}

impl PartialEq for ConstantExpression {
    fn eq(&self, other: &Self) -> bool {
        self.source().source().identity() == other.source().source().identity()
            && self.source().range() == other.source().range()
            && self.operand.source_use() == other.operand.source_use()
            && self.kind == other.kind
    }
}

impl Eq for ConstantExpression {}

impl PartialOrd for ConstantExpression {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ConstantExpression {
    fn cmp(&self, other: &Self) -> Ordering {
        (
            self.source().source().identity(),
            self.source().range(),
            self.operand.source_use(),
            &self.kind,
        )
            .cmp(&(
                other.source().source().identity(),
                other.source().range(),
                other.operand.source_use(),
                &other.kind,
            ))
    }
}

impl ConstantExpression {
    pub fn render(&self) -> String {
        match &self.kind {
            ConstantExpressionKind::Resolved(_) => "_".into(),
            ConstantExpressionKind::Literal(spelling)
            | ConstantExpressionKind::Name(spelling)
            | ConstantExpressionKind::RuntimeValue(spelling)
            | ConstantExpressionKind::RequiresExecution(spelling) => spelling.clone(),
            ConstantExpressionKind::LiteralBytes(bytes) => {
                String::from_utf8_lossy(bytes).into_owned()
            },
            ConstantExpressionKind::Binder(_) => "$".into(),
            ConstantExpressionKind::Member { base, member, .. } => {
                format!("{}.{member}", base.render())
            },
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
                format!("{}{operator}{}", left.render(), right.render())
            },
            ConstantExpressionKind::NumericCast {
                source,
                target,
                mode,
                value,
            } => format!(
                "numeric_cast({source:?} -> {target:?}, {mode:?}, {})",
                value.render()
            ),
        }
    }

    pub fn exact_binder(&self) -> Option<GenericParameterId> {
        match &self.kind {
            ConstantExpressionKind::Binder(identity) => Some(*identity),
            _ => None,
        }
    }

    pub fn has_binder(&self) -> bool {
        self.binder_identities().next().is_some()
    }

    pub fn binder_identities(&self) -> impl Iterator<Item = GenericParameterId> + '_ {
        let mut stack = vec![self];
        std::iter::from_fn(move || {
            while let Some(expression) = stack.pop() {
                if let ConstantExpressionKind::Binder(identity) = &expression.kind {
                    return Some(*identity);
                }
                stack.extend(expression.children());
            }
            None
        })
    }

    pub fn bind_identities(&self, identities: &BTreeMap<GenericParameterId, ConstId>) -> Self {
        match &self.kind {
            ConstantExpressionKind::Binder(identity) => {
                identities.get(identity).copied().map_or_else(
                    || self.clone(),
                    |id| self.with_kind(ConstantExpressionKind::Resolved(id)),
                )
            },
            _ => self
                .try_map_children(|child| {
                    Ok::<_, std::convert::Infallible>(child.bind_identities(identities))
                })
                .unwrap_or_else(|never| match never {}),
        }
    }

    /// The direct subexpressions, in source order.
    pub fn children(&self) -> impl Iterator<Item = &Self> {
        let (first, second, third) = match &self.kind {
            ConstantExpressionKind::Resolved(_)
            | ConstantExpressionKind::Literal(_)
            | ConstantExpressionKind::LiteralBytes(_)
            | ConstantExpressionKind::Name(_)
            | ConstantExpressionKind::RuntimeValue(_)
            | ConstantExpressionKind::RequiresExecution(_)
            | ConstantExpressionKind::Binder(_) => (None, None, None),
            ConstantExpressionKind::Member { base: value, .. }
            | ConstantExpressionKind::Prefix { value, .. }
            | ConstantExpressionKind::NumericCast { value, .. } => {
                (Some(value.as_ref()), None, None)
            },
            ConstantExpressionKind::WrappedInteger { value, .. } => {
                (Some(value.as_ref()), None, None)
            },
            ConstantExpressionKind::Infix { left, right, .. } => {
                (Some(left.as_ref()), Some(right.as_ref()), None)
            },
            ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => (
                Some(condition.as_ref()),
                Some(then.as_ref()),
                Some(otherwise.as_ref()),
            ),
        };
        first.into_iter().chain(second).chain(third)
    }

    /// This node with `map` applied to each direct subexpression; a leaf is
    /// returned unchanged. Every structural rewrite goes through here, so a
    /// new compound form cannot be skipped by one of them.
    pub fn try_map_children<E>(
        &self,
        mut map: impl FnMut(&Self) -> Result<Self, E>,
    ) -> Result<Self, E> {
        let mut child = |expression: &Self| map(expression).map(Box::new);
        let kind = match &self.kind {
            ConstantExpressionKind::Resolved(_)
            | ConstantExpressionKind::Literal(_)
            | ConstantExpressionKind::LiteralBytes(_)
            | ConstantExpressionKind::Name(_)
            | ConstantExpressionKind::RuntimeValue(_)
            | ConstantExpressionKind::RequiresExecution(_)
            | ConstantExpressionKind::Binder(_) => return Ok(self.clone()),
            ConstantExpressionKind::Member { base, member } => ConstantExpressionKind::Member {
                base: child(base)?,
                member: member.clone(),
            },
            ConstantExpressionKind::Prefix {
                operator,
                value,
                float_precision,
            } => ConstantExpressionKind::Prefix {
                operator: *operator,
                value: child(value)?,
                float_precision: *float_precision,
            },
            ConstantExpressionKind::WrappedInteger {
                representation,
                value,
            } => ConstantExpressionKind::WrappedInteger {
                representation: *representation,
                value: child(value)?,
            },
            ConstantExpressionKind::Infix {
                operator,
                left,
                right,
                float_precision,
            } => ConstantExpressionKind::Infix {
                operator: *operator,
                left: child(left)?,
                right: child(right)?,
                float_precision: *float_precision,
            },
            ConstantExpressionKind::NumericCast {
                source,
                target,
                mode,
                value,
            } => ConstantExpressionKind::NumericCast {
                source: *source,
                target: *target,
                mode: *mode,
                value: child(value)?,
            },
            ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => ConstantExpressionKind::Conditional {
                condition: child(condition)?,
                then: child(then)?,
                otherwise: child(otherwise)?,
            },
        };
        Ok(self.with_kind(kind))
    }

    /// Replace direct `name.member` accesses (or one dotted name) for which
    /// `replace` answers. Longer member chains stay intact so their prefix is
    /// not mistaken for a separate qualified name.
    pub fn try_replace_name_members<E>(
        self,
        replace: &mut impl FnMut(
            &ConstantExpression,
            &ConstantExpression,
        ) -> Result<Option<ConstantExpression>, E>,
    ) -> Result<Self, E> {
        fn visit<E, F>(
            expression: ConstantExpression,
            replace: &mut F,
        ) -> Result<ConstantExpression, E>
        where
            F: FnMut(
                &ConstantExpression,
                &ConstantExpression,
            ) -> Result<Option<ConstantExpression>, E>,
        {
            match &expression.kind {
                ConstantExpressionKind::Member { base, .. } => {
                    let ConstantExpressionKind::Name(_) = &base.kind else {
                        return Ok(expression);
                    };
                    Ok(replace(&expression, base)?.unwrap_or_else(|| expression.clone()))
                },
                ConstantExpressionKind::Name(name) => {
                    if name.contains('.')
                        && let Some(replacement) = replace(&expression, &expression)?
                    {
                        return Ok(replacement);
                    }
                    Ok(expression)
                },
                _ => expression.try_map_children(|child| visit(child.clone(), replace)),
            }
        }
        visit(self, replace)
    }

    pub fn bind_names<E>(
        &self,
        rewrite: &mut impl FnMut(&str, &ConstantExpression) -> Result<ConstantExpression, E>,
    ) -> Result<Self, E> {
        match &self.kind {
            ConstantExpressionKind::Name(name) => rewrite(name, self),
            _ => self.try_map_children(|child| child.bind_names(rewrite)),
        }
    }

    pub fn feed_fingerprint(&self, hasher: &mut blake3::Hasher) {
        let mut byte_count = None;
        self.feed_fingerprint_counted_inner(hasher, None, &mut byte_count);
    }

    pub(crate) fn feed_fingerprint_counted(&self, hasher: &mut blake3::Hasher) -> u64 {
        if !jai_base::BuildCounters::is_active() {
            let mut no_counter = None;
            self.feed_fingerprint_counted_inner(hasher, None, &mut no_counter);
            return 0;
        }
        let mut byte_count = Some(0);
        self.feed_fingerprint_counted_inner(hasher, None, &mut byte_count);
        byte_count.expect("fingerprint counting was enabled")
    }

    pub fn feed_canonical_fingerprint(
        &self,
        hasher: &mut blake3::Hasher,
        constants: &ConstantInterner,
    ) {
        let mut no_counter = None;
        self.feed_fingerprint_counted_inner(hasher, Some(constants), &mut no_counter);
    }

    fn feed_fingerprint_counted_inner(
        &self,
        hasher: &mut blake3::Hasher,
        constants: Option<&ConstantInterner>,
        byte_count: &mut Option<u64>,
    ) {
        match &self.kind {
            ConstantExpressionKind::RuntimeValue(name) => {
                update_fingerprint_counted(hasher, byte_count, b"runtime-value");
                update_fingerprint_counted(hasher, byte_count, &(name.len() as u64).to_le_bytes());
                update_fingerprint_counted(hasher, byte_count, name.as_bytes());
            },
            ConstantExpressionKind::RequiresExecution(spelling) => {
                update_fingerprint_counted(hasher, byte_count, b"requires-execution");
                update_fingerprint_counted(
                    hasher,
                    byte_count,
                    &(spelling.len() as u64).to_le_bytes(),
                );
                update_fingerprint_counted(hasher, byte_count, spelling.as_bytes());
            },
            ConstantExpressionKind::Resolved(id) => {
                update_fingerprint_counted(hasher, byte_count, b"resolved");
                if let Some(value) = constants.and_then(|constants| constants.get(*id)) {
                    match value {
                        ConstantValue::Integer(value) => {
                            update_fingerprint_counted(hasher, byte_count, b"integer");
                            update_fingerprint_counted(
                                hasher,
                                byte_count,
                                &(value.to_signed_bytes_le().len() as u64).to_le_bytes(),
                            );
                            update_fingerprint_counted(
                                hasher,
                                byte_count,
                                &value.to_signed_bytes_le(),
                            );
                        },
                        ConstantValue::Bool(value) => {
                            update_fingerprint_counted(hasher, byte_count, b"bool");
                            update_fingerprint_counted(hasher, byte_count, &[*value as u8]);
                        },
                        ConstantValue::String(value) => {
                            update_fingerprint_counted(hasher, byte_count, b"string");
                            update_fingerprint_counted(
                                hasher,
                                byte_count,
                                &(value.len() as u64).to_le_bytes(),
                            );
                            update_fingerprint_counted(hasher, byte_count, value);
                        },
                        _ => {
                            feed_const_id_counted(hasher, byte_count, *id);
                        },
                    }
                } else {
                    feed_const_id_counted(hasher, byte_count, *id);
                }
            },
            ConstantExpressionKind::Literal(spelling) => {
                update_fingerprint_counted(hasher, byte_count, b"literal");
                update_fingerprint_counted(
                    hasher,
                    byte_count,
                    &(spelling.len() as u64).to_le_bytes(),
                );
                update_fingerprint_counted(hasher, byte_count, spelling.as_bytes());
            },
            ConstantExpressionKind::LiteralBytes(bytes) => {
                update_fingerprint_counted(hasher, byte_count, b"literal-bytes");
                update_fingerprint_counted(hasher, byte_count, &(bytes.len() as u64).to_le_bytes());
                update_fingerprint_counted(hasher, byte_count, bytes);
            },
            ConstantExpressionKind::Name(name) => {
                update_fingerprint_counted(hasher, byte_count, b"name");
                update_fingerprint_counted(hasher, byte_count, &(name.len() as u64).to_le_bytes());
                update_fingerprint_counted(hasher, byte_count, name.as_bytes());
                match self.source_use() {
                    Some(source_use) => {
                        update_fingerprint_counted(hasher, byte_count, b"source-use");
                        source_use.hash(&mut SemanticFingerprintHasher { hasher, byte_count });
                    },
                    None => update_fingerprint_counted(hasher, byte_count, b"no-source-use"),
                }
            },
            ConstantExpressionKind::Binder(identity) => {
                update_fingerprint_counted(hasher, byte_count, b"binder");
                update_fingerprint_counted(hasher, byte_count, &identity.0);
            },
            ConstantExpressionKind::Member { base, member, .. } => {
                update_fingerprint_counted(hasher, byte_count, b"member");
                base.feed_fingerprint_counted_inner(hasher, constants, byte_count);
                update_fingerprint_counted(
                    hasher,
                    byte_count,
                    &(member.len() as u64).to_le_bytes(),
                );
                update_fingerprint_counted(hasher, byte_count, member.as_bytes());
            },
            ConstantExpressionKind::Prefix {
                operator,
                value,
                float_precision,
            } => {
                let operator = format!("{operator:?}");
                let precision = format!("{float_precision:?}");
                update_fingerprint_counted(hasher, byte_count, b"prefix");
                update_fingerprint_counted(hasher, byte_count, operator.as_bytes());
                update_fingerprint_counted(hasher, byte_count, precision.as_bytes());
                value.feed_fingerprint_counted_inner(hasher, constants, byte_count);
            },
            ConstantExpressionKind::WrappedInteger {
                representation,
                value,
            } => {
                update_fingerprint_counted(hasher, byte_count, b"wrapped-integer");
                update_fingerprint_counted(hasher, byte_count, &representation.bits.to_le_bytes());
                update_fingerprint_counted(hasher, byte_count, &[representation.signed as u8]);
                value.feed_fingerprint_counted_inner(hasher, constants, byte_count);
            },
            ConstantExpressionKind::Infix {
                operator,
                left,
                right,
                float_precision,
            } => {
                let operator = format!("{operator:?}");
                let precision = format!("{float_precision:?}");
                update_fingerprint_counted(hasher, byte_count, b"infix");
                update_fingerprint_counted(hasher, byte_count, operator.as_bytes());
                update_fingerprint_counted(hasher, byte_count, precision.as_bytes());
                left.feed_fingerprint_counted_inner(hasher, constants, byte_count);
                right.feed_fingerprint_counted_inner(hasher, constants, byte_count);
            },
            ConstantExpressionKind::NumericCast {
                source,
                target,
                mode,
                value,
            } => {
                let source = format!("{source:?}");
                let target = format!("{target:?}");
                let mode = format!("{mode:?}");
                update_fingerprint_counted(hasher, byte_count, b"numeric-cast");
                update_fingerprint_counted(hasher, byte_count, source.as_bytes());
                update_fingerprint_counted(hasher, byte_count, target.as_bytes());
                update_fingerprint_counted(hasher, byte_count, mode.as_bytes());
                value.feed_fingerprint_counted_inner(hasher, constants, byte_count);
            },
            ConstantExpressionKind::Conditional {
                condition,
                then,
                otherwise,
            } => {
                update_fingerprint_counted(hasher, byte_count, b"conditional");
                for part in [condition, then, otherwise] {
                    part.feed_fingerprint_counted_inner(hasher, constants, byte_count);
                }
            },
        }
    }

    pub fn try_map_resolved<E>(
        &self,
        remap: &mut impl FnMut(ConstId) -> Result<ConstId, E>,
    ) -> Result<Self, E> {
        match &self.kind {
            ConstantExpressionKind::Resolved(id) => {
                Ok(self.with_kind(ConstantExpressionKind::Resolved(remap(*id)?)))
            },
            _ => self.try_map_children(|child| child.try_map_resolved(remap)),
        }
    }
}
