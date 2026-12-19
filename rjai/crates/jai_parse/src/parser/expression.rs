//! Pratt precedence with explicit pending operator and prefix stacks. Only
//! grammar nesting (groups, calls, bodies) uses native stack; operator count
//! does not increase native stack depth.

use super::*;
use crate::operators::PREFIX_BINDING_POWER;
pub(super) use crate::operators::binding;

enum ProcedureSite {
    Type { allow_multiple: bool },
    Expression { bare: bool },
}

enum Extent {
    From(u8),
    // `xx` takes a bitwise unit. This isn't a numeric precedence floor:
    // arithmetic interleaves with masks but must stay outside the cast.
    Bitwise,
}

impl Extent {
    fn includes(&self, op: K, power: u8) -> bool {
        match self {
            Self::From(floor) => power >= *floor,
            Self::Bitwise => matches!(
                op,
                K::Amp | K::Pipe | K::Caret | K::Shl | K::Shr | K::RotL | K::RotR
            ),
        }
    }
}

impl<const SKIP: bool> Parser<'_, SKIP> {
    pub(super) fn expression(&mut self, floor: u8, bare: bool) -> NodeId {
        self.operand(self.at, Extent::From(floor), bare)
    }

    pub(super) fn full_operand(&mut self, owner: usize) -> NodeId {
        self.operand(owner, Extent::From(1), true)
    }

    /// Parse the first declaration operand when its first token is `ifx`.
    /// A complete switch may be returned as a statement, not as a value.
    pub(super) fn ifx_item_operand(&mut self) -> (NodeId, bool) {
        self.operand_at::<true>(self.at, Extent::From(2), true)
    }

    // A missing operand belongs to its operator, not to the comma, closing
    // delimiter or statement terminator that exposed the omission.
    fn operand(&mut self, owner: usize, extent: Extent, bare: bool) -> NodeId {
        self.operand_at::<false>(owner, extent, bare).0
    }

    fn operand_at<const IFX_ITEM: bool>(
        &mut self,
        owner: usize,
        extent: Extent,
        bare: bool,
    ) -> (NodeId, bool) {
        let start = self.at;
        if self.nesting_exhausted() {
            self.issue("DEPTH", "syntax nesting exceeds the parser limit");
            // Skip the failed operand, including paired call/index suffixes.
            // Leaving `(` after the callee makes every enclosing call report
            // a missing closer and retries descent into the same arguments.
            while !matches!(
                self.kind(),
                K::Eof
                    | K::Semi
                    | K::RParen
                    | K::RBrace
                    | K::RBracket
                    | K::Comma
                    | K::CommaComma
                    | K::Then
                    | K::Else
            ) {
                if (!bare && self.kind() == K::LBrace)
                    || (self.at > start
                        && self.flag(TokenFlags::NEWLINE_BEFORE)
                        && self.starts_declaration())
                {
                    break;
                }
                self.at = self.close(self.at).map_or(self.at + 1, |close| close + 1);
            }
            return (self.node(start, V::Error), false);
        }
        self.depth += 1;
        let (atom, switch) = if IFX_ITEM {
            self.if_value(true)
        } else {
            (self.prefix(owner, bare, true), false)
        };
        let first = if IFX_ITEM {
            self.postfix(atom, true, self.prefixes.len())
        } else {
            atom
        };
        let value = self.expression_after(first, extent, bare);
        self.depth -= 1;
        (value, switch && value == atom)
    }

    fn expression_after(&mut self, mut value: NodeId, extent: Extent, bare: bool) -> NodeId {
        let mark = self.infix.len();
        loop {
            let op = self.kind();
            let next = if !bare && op == K::EqEq && self.peek(1) == K::LBrace {
                None
            } else {
                binding(op)
            };
            let prec = next.map_or(0, |(left, _)| left);
            while self.infix.len() > mark
                && self.infix.last().is_some_and(|&(_, _, right)| prec < right)
            {
                let (left, op, _) = self.infix.pop().expect("pending infix");
                value = self.binary(left, op, value);
            }
            let Some((_, right)) = next.filter(|&(left, _)| extent.includes(op, left)) else {
                break;
            };
            self.bump();
            self.infix.push((value, op, right));
            value = self.prefix(self.at - 1, bare, true);
        }
        while self.infix.len() > mark {
            let (left, op, _) = self.infix.pop().expect("pending infix");
            value = self.binary(left, op, value);
        }
        value
    }
    fn binary(&mut self, left: NodeId, op: K, right: NodeId) -> NodeId {
        let start = self.tree.span(left).start;
        let end = self.tree.span(right).end;
        self.tree.push(V::Binary { op, left, right }, TextRange {
            start,
            end: end.max(start),
        })
    }

    fn prefix(&mut self, mut owner: usize, bare: bool, value_expression: bool) -> NodeId {
        let mark = self.prefixes.len();
        loop {
            let start = self.at;
            if self.kind() == K::LParen
                && self.peek(1) == K::Dot
                && self.peek(2) == K::Star
                && self.peek(3) == K::RParen
            {
                for _ in 0..4 {
                    self.bump();
                }
                owner = start;
                self.prefixes.push((start, K::Dot));
                continue;
            }
            if !matches!(
                self.kind(),
                K::Plus
                    | K::Minus
                    | K::Star
                    | K::Shl
                    | K::Amp
                    | K::Bang
                    | K::Tilde
                    | K::DotDot
                    | K::Dollar
                    | K::DollarDollar
            ) {
                break;
            }
            let op = self.kind();
            self.bump();
            owner = start;
            self.prefixes.push((start, op));
        }
        let mut value = self.atom(owner, bare, value_expression);
        value = self.postfix(value, value_expression, mark);
        while self.prefixes.len() > mark {
            let (start, op) = self.prefixes.pop().expect("pending prefix");
            value = self.node(start, V::Unary { op, value });
        }
        value
    }
    fn missing_operand(&mut self, owner: usize) {
        if owner == self.at {
            if self.unterminated_token() {
                return;
            }
            let message = match self
                .at
                .checked_sub(1)
                .filter(|&i| i >= self.lexed.start)
                .map(|i| self.kind_at(i))
            {
                Some(K::Colon) => "expected a type after `:`",
                Some(K::ColonEq) => "expected an initializer after `:=`",
                Some(K::ColonColon) => "expected a constant value after `::`",
                Some(K::Eq) => "expected an initializer after `=`",
                Some(K::Defer | K::BacktickDefer) => "expected a statement or block after `defer`",
                Some(K::Using) => "expected a declaration or name after `using`",
                _ => "expected an operand",
            };
            self.issue("EXPRESSION", message);
            return;
        }
        let message = match self.kind_at(owner) {
            K::Cast => "missing value to cast".into(),
            K::Then => "missing value after `then`".into(),
            K::Else => "missing value after `else`".into(),
            _ => {
                let op = String::from_utf8_lossy(self.lexed.text(owner));
                format!("missing operand after `{op}`")
            },
        };
        self.issue_at(owner, "EXPRESSION", message);
    }
    pub(super) fn string_literal(&mut self) -> NodeId {
        let start = self.at;
        if self.peek(1) != K::String {
            let token = self.bump();
            return self.node(start, V::Literal { token });
        }
        let mark = self.mark();
        while self.kind() == K::String {
            let start = self.at;
            let token = self.bump();
            let segment = self.node(start, V::Literal { token });
            self.list.push(segment);
        }
        let segments = self.list(mark);
        self.node(start, V::StringSequence { segments })
    }

    fn atom(&mut self, owner: usize, bare: bool, value_expression: bool) -> NodeId {
        let start = self.at;
        let kind = self.kind();
        match kind {
            K::Ident
                if self.text() == b"xx"
                    && (self.peek(1) == K::Comma || begins_expr(self.peek(1))) =>
            {
                self.cast(true)
            },
            K::Ident
                if let Some(request) = inlining_modifier(self.text())
                    && !self.flag(TokenFlags::PRESERVED_NAME)
                    && let Some(value) = self.inline_expression(bare, request) =>
            {
                value
            },
            kind if kind.is_name() => {
                let name = self.name();
                // In a return type, `T => body` belongs to the enclosing procedure.
                if value_expression && self.take(K::FatArrow) {
                    let params = self.one(name);
                    let body = self.arrow_body();
                    self.node(start, V::Procedure {
                        inlining: Inlining::Automatic,
                        form: ProcForm::Arrow,
                        signature: ProcSyntax {
                            params,
                            results: Nodes::EMPTY,
                            modifiers: Nodes::EMPTY,
                            body: Some(body),
                            explicit_results: false,
                        },
                    })
                } else {
                    name
                }
            },
            K::Operator => self.operator_name(),
            K::String => self.string_literal(),
            kind if kind.is_literal() => {
                let token = self.bump();
                self.node(start, V::Literal { token })
            },
            K::Uninit => {
                let token = self.bump();
                self.node(start, V::Uninitialized { token })
            },
            K::LParen => self.parenthesized(bare),
            // A following element type wins even in a value position (e.g.
            // f([N]*T)). Keep incomplete types and type-only markers out of
            // the literal grammar; a bare list otherwise means `.[...]`.
            K::LBracket
                if value_expression
                    && self
                        .close(start)
                        .is_some_and(|end| !begins_type(self.kind_at(end + 1)))
                    && !(matches!(self.peek(1), K::DotDot | K::Star)
                        && self.peek(2) == K::RBracket) =>
            {
                self.brace(None)
            },
            K::LBracket => self.array_type(),
            K::Dot => {
                self.bump();
                if self.kind().is_name() {
                    let name = self.bump();
                    self.node(start, V::Member { base: None, name })
                } else if self.kind() == K::DirInsert {
                    let selector = self.dynamic_selector();
                    self.node(start, V::DynamicMember {
                        base: None,
                        selector,
                    })
                } else {
                    self.issue("MEMBER", "expected a member after `.`");
                    self.node(start, V::Error)
                }
            },
            K::DotBrace | K::DotBracket => self.brace(None),
            K::LBrace if bare => self.bare_brace(),
            K::Struct | K::Union | K::Enum | K::EnumFlags | K::Interface => self.aggregate(),
            K::Cast => self.cast(false),
            K::If | K::Ifx | K::DirIfx => self.if_value(false).0,
            K::DirAsm => self.assembly(),
            kind if kind.is_directive() => self.directive(Scope::Procedure),
            kind if operand_boundary(kind) => {
                self.missing_operand(owner);
                self.node(start, V::Missing)
            },
            K::Increment | K::Decrement => {
                let (operator, update) = if kind == K::Increment {
                    ("++", "+=")
                } else {
                    ("--", "-=")
                };
                self.issue_range(
                    self.lexed.span(start),
                    "EXPRESSION",
                    format!("Jai has no prefix `{operator}` operator"),
                )
                .notes
                .push(DiagNote::help(format!(
                    "use `{update} 1` in a separate statement"
                )));
                self.bump();
                if self.kind().is_name() {
                    self.bump();
                }
                self.node(start, V::Error)
            },
            K::Invalid => {
                // Full files own their lexical diagnostics. Replayed slices
                // need the identical cause to prevent checking an error node.
                if self.lexed.kinds.len() != self.lexed.tokens.len() {
                    let (code, message) = crate::lexer::invalid_character(self.text());
                    self.issue_at(start, code, message);
                }
                self.bump();
                self.node(start, V::Error)
            },
            _ => {
                self.issue("EXPRESSION", "unexpected token in expression");
                self.bump();
                self.node(start, V::Error)
            },
        }
    }

    // A name can begin the body of an unbraced condition. Look for an
    // actual call suffix before taking `inline` away from `if inline x = y;`.
    fn has_call_suffix(&self, mut pos: usize) -> bool {
        loop {
            match self.kind_at(pos) {
                K::LParen => return true,
                K::LBracket => {
                    let Some(close) = self.close(pos) else {
                        return false;
                    };
                    pos = close + 1;
                },
                K::Dot => {
                    pos += 1;
                    if self.kind_at(pos) == K::Operator {
                        pos += 1;
                        if self.kind_at(pos) == K::Star && self.kind_at(pos + 1) == K::LBracket {
                            pos += 1;
                        }
                        if self.kind_at(pos) == K::LBracket {
                            pos += 2;
                            pos += usize::from(self.kind_at(pos) == K::Eq);
                        } else {
                            pos += 1;
                        }
                        continue;
                    }
                    if self.kind_at(pos) == K::DirInsert {
                        pos += 1;
                    }
                    if self.kind_at(pos).is_name() || self.kind_at(pos) == K::Star {
                        pos += 1;
                    } else if self.kind_at(pos) == K::LParen
                        && let Some(close) = self.close(pos)
                    {
                        pos = close + 1;
                    } else {
                        return false;
                    }
                },
                _ => return false,
            }
        }
    }

    fn inline_expression(&mut self, bare: bool, request: Inlining) -> Option<NodeId> {
        let start = self.at;
        let next = self.peek(1);
        let spelling = self.lexed.span(start);
        if next == K::LParen && self.flag(TokenFlags::MODIFIED_GROUP) {
            // An edit can remove the target inside the group or graft the
            // whole group into another call. Neither turns the prefix into
            // a callee or transfers the request to an outside suffix.
            self.bump();
            self.bump();
            let inner = self.group_operand(start + 1);
            if !self.apply_inlining(inner, start, request, true) {
                self.issue_at(
                    start,
                    "EXPRESSION",
                    "the edited group no longer contains a call for the inlining modifier",
                );
            }
            return Some(self.node(start, V::Group { inner }));
        }
        let value = if (next.is_name()
            && (bare || self.peek(2) == K::FatArrow || self.has_call_suffix(start + 2)))
            || (next == K::LParen && self.procedure_shape(start + 1, bare))
        {
            self.bump();
            self.expression(PREFIX_BINDING_POWER, bare)
        } else if next == K::LParen && spelling.end < self.lexed.span(start + 1).start {
            // `inline(f())` calls a procedure named inline. With separation,
            // `inline (f())` modifies the grouped call, `inline (fp)(x)` the
            // call on a grouped callee. Parse the shared list exactly once.
            let token = self.bump();
            let open = self.at;
            self.bump();
            let mark = self.mark();
            self.consume_delimited_values(K::RParen, true, true);
            let group = match self.list[mark..] {
                [inner]
                    if !matches!(self.kind_at(self.at - 2), K::Comma | K::CommaComma)
                        && !matches!(
                            self.tree.node(inner),
                            V::Binary { op: K::Eq, .. } | V::ContextArgument { .. } | V::Omitted
                        ) =>
                {
                    Some(inner)
                },
                _ => None,
            };
            if let Some(inner) = group
                && self.has_call_suffix(self.at)
            {
                self.list.truncate(mark);
                let callee = self.node(open, V::Group { inner });
                self.postfix(callee, true, self.prefixes.len())
            } else if let Some(inner) = group
                && self.apply_inlining(inner, start, request, true)
            {
                self.list.truncate(mark);
                return Some(self.node(start, V::Group { inner }));
            } else {
                let callee = self.tree.push(
                    V::Name {
                        token,
                        backticks: 0,
                    },
                    spelling,
                );
                let arguments = self.list(mark);
                return Some(self.node(start, V::Call {
                    inlining: Inlining::Automatic,
                    callee,
                    arguments,
                }));
            }
        } else {
            return None;
        };
        self.apply_inlining(value, start, request, false);
        Some(value)
    }

    fn apply_inlining(
        &mut self,
        value: NodeId,
        start: usize,
        request: Inlining,
        grouped: bool,
    ) -> bool {
        let offset = (!grouped).then(|| self.lexed.span(start).start);
        match self.tree.request_inlining(value, offset, request) {
            Some(Inlining::Automatic) => {},
            Some(_) => self.issue_at(start, "EXPRESSION", "duplicate inlining modifier"),
            None if grouped => return false,
            None => self.issue_at(
                start,
                "EXPRESSION",
                "expected a call or procedure after the inlining modifier",
            ),
        }
        true
    }

    fn operator_name(&mut self) -> NodeId {
        let start = self.at;
        self.bump(); // `operator`
        let kind = self.kind();
        let operator = if kind == K::Star && self.peek(1) == K::LBracket {
            self.bump();
            self.bump();
            self.require(K::RBracket, "missing `]` in pointer index operator name");
            OperatorName::PointerIndex
        } else if self.take(K::LBracket) {
            self.require(K::RBracket, "missing `]` in index operator name");
            if self.take(K::Eq) {
                OperatorName::IndexAssign
            } else {
                OperatorName::Index
            }
        } else if binding(kind).is_some() || matches!(kind, K::Bang | K::Tilde) {
            self.bump();
            OperatorName::Token(kind)
        } else {
            self.issue("OPERATOR_NAME", "expected an operator name");
            return self.node(start, V::Error);
        };
        self.node(start, V::OperatorName { operator })
    }

    fn dynamic_selector(&mut self) -> NodeId {
        let start = self.at;
        self.bump(); // `#insert`
        // A bare selector is one name. Parentheses allow a computed selector
        // without stealing calls, indexing, or projections on the result.
        if self.kind().is_name() {
            self.name()
        } else if self.take(K::LParen) {
            let inner = self.expression(1, true);
            self.require(K::RParen, "missing `)` in dynamic member selector");
            inner
        } else {
            self.issue(
                "MEMBER",
                "expected a name or parenthesized expression after `.#insert`",
            );
            self.node(start, V::Missing)
        }
    }

    fn postfix(&mut self, mut value: NodeId, value_braces: bool, prefix_mark: usize) -> NodeId {
        loop {
            match self.kind() {
                K::LParen => value = self.call(value),
                K::LBracket => {
                    self.bump();
                    let indices = self.delimited_values(K::RBracket, false, false);
                    value = self.extend_node(value, V::Index {
                        base: value,
                        indices,
                    });
                },
                // Retain these unsupported operators in the syntax product
                // so a demanded body can diagnose them without checking the
                // operand or giving meaning to an untaken #if branch.
                op @ (K::Increment | K::Decrement) => {
                    self.bump();
                    value = self.extend_node(value, V::Unary { op, value });
                },
                K::DotBracket if value_braces => {
                    // `*T.[...]` names the pointer element type, while
                    // `*(T.[...])` takes the address of the finished literal.
                    while self.prefixes.len() > prefix_mark
                        && let Some(&(start, K::Star)) = self.prefixes.last()
                    {
                        self.prefixes.pop();
                        value = self.node(start, V::Unary { op: K::Star, value });
                    }
                    value = self.brace(Some(value));
                },
                K::DotBrace if value_braces => value = self.brace(Some(value)),
                // After an inline aggregate, `.tag,, field:` starts the
                // next payload. Keep qualified tags (`Kind.tag,, field:`)
                // and multiline member and context arguments together.
                K::Dot
                    if self.peek(2) == K::CommaComma
                        && matches!(self.tree.node(value), V::Aggregate { .. })
                        && self.peek(1).is_name()
                        && self.peek(3).is_name()
                        && self.peek(4) == K::Colon =>
                {
                    break;
                },
                K::Dot => {
                    self.bump();
                    if self.take(K::LParen) {
                        let ty = Some(self.type_expression());
                        let mode = self.cast_modes();
                        self.require(K::RParen, "missing `)` in postfix cast");
                        value = self.extend_node(value, V::Cast { mode, ty, value });
                    } else if self.kind() == K::DirInsert {
                        let selector = self.dynamic_selector();
                        value = self.extend_node(value, V::DynamicMember {
                            base: Some(value),
                            selector,
                        });
                    } else if self.kind() == K::Operator {
                        let name = self.operator_name();
                        value = self.extend_node(value, V::OperatorMember { base: value, name });
                    } else if self.kind().is_name() || self.kind() == K::Star {
                        let name = self.bump();
                        value = self.extend_node(value, V::Member {
                            base: Some(value),
                            name,
                        });
                    } else {
                        self.issue("MEMBER", "expected a member after `.`");
                        break;
                    }
                },
                _ => break,
            }
        }
        value
    }
    pub(super) fn call(&mut self, callee: NodeId) -> NodeId {
        self.bump();
        let arguments = self.delimited_values(K::RParen, true, true);
        self.extend_node(callee, V::Call {
            inlining: Inlining::Automatic,
            callee,
            arguments,
        })
    }
    pub(super) fn delimited_values(&mut self, stop: K, bare: bool, call: bool) -> Nodes {
        let mark = self.mark();
        self.consume_delimited_values(stop, bare, call);
        self.list(mark)
    }
    pub(super) fn consume_delimited_values(&mut self, stop: K, bare: bool, call: bool) {
        let open = self.at - 1;
        let mut in_context = false;
        while !matches!(
            self.kind(),
            K::Eof | K::Semi | K::RBrace | K::RBracket | K::RParen
        ) {
            let start = self.at;
            if call && self.take(K::CommaComma) {
                in_context = true;
                continue;
            }
            if call && self.take(K::Comma) {
                let value = self.node(start, V::Omitted);
                self.list.push(value);
                continue;
            }
            let value = self.expression(1, bare);
            let value = if in_context {
                self.node(start, V::ContextArgument { value })
            } else {
                value
            };
            self.list.push(value);
            if call && self.kind() == K::CommaComma {
                continue;
            }
            if self.take(K::Comma) {
                continue;
            }
            // A balanced list can resume at the next argument. In an open
            // list that same name may start a sibling declaration.
            if self.at > start
                && begins_expr(self.kind())
                && self.close(open).is_some_and(|end| self.at < end)
            {
                if self.numeric_tail() {
                    if self.take(K::Comma) || (call && self.kind() == K::CommaComma) {
                        continue;
                    }
                    break;
                }
                if matches!(self.kind(), K::Ident | K::EscapedIdent)
                    && self.tree.span(value).end == self.lexed.span(self.at).start
                    && (self.peek(1) == stop
                        || self.peek(1) == K::Comma
                        || (call && self.peek(1) == K::CommaComma))
                {
                    self.issue(
                        "EXPECTED",
                        "unexpected identifier after value; expected a comma or closing delimiter",
                    );
                    self.bump();
                    if self.take(K::Comma) || (call && self.kind() == K::CommaComma) {
                        continue;
                    }
                    break;
                }
                self.issue(
                    "EXPECTED",
                    if call {
                        "expected `,` between arguments"
                    } else {
                        "expected `,` between values"
                    },
                );
                continue;
            }
            break;
        }
        if !self.take(stop) {
            self.missing_closer(open, match (call, stop) {
                (true, _) if self.kind_at(self.at - 1) == K::Comma => {
                    "expected another argument or `)` after `,`"
                },
                (true, _) => "expected `)` after arguments",
                (_, K::RBracket) if self.kind_at(open) == K::LBracket => "expected `]` after index",
                (_, K::RBracket) => "expected `]` after array elements",
                (_, K::RBrace) => "expected `}` after fields",
                _ => "expected `)` after values",
            });
        }
    }

    pub(super) fn brace(&mut self, ty: Option<NodeId>) -> NodeId {
        let start = self.at;
        let kind = self.kind();
        self.bump();
        let (form, stop) = if kind == K::DotBrace {
            (BraceForm::Struct, K::RBrace)
        } else {
            (BraceForm::Array, K::RBracket)
        };
        let values = self.delimited_values(stop, true, false);
        let view = V::Brace { form, ty, values };
        match ty {
            Some(base) => self.extend_node(base, view),
            None => self.node(start, view),
        }
    }

    fn bare_brace(&mut self) -> NodeId {
        let start = self.at;
        let body = self.block(Scope::BraceExpression);
        let entries = self.brace_entries(start, body);
        self.node(start, V::BareBrace {
            body,
            entries: entries.unwrap_or(Nodes::EMPTY),
            literal: entries.is_some(),
        })
    }

    // Keep the statement view for Code arguments. Only an empty or single
    // unterminated item can also be the literal's comma-delimited entry list.
    fn brace_entries(&mut self, start: usize, body: NodeId) -> Option<Nodes> {
        let V::Block { items } = self.tree.node(body) else {
            return None;
        };
        if self.at == start + 2 && self.kind_at(start + 1) == K::RBrace {
            return Some(Nodes::EMPTY);
        }
        if self.kind_at(self.at - 1) != K::RBrace
            || self.kind_at(self.at - 2) == K::Semi
            || self.kind_at(start + 1) == K::Semi
        {
            return None;
        }
        let item = {
            let mut items = self.tree.list(items);
            items.next().filter(|_| items.len() == 0)?
        };
        match self.tree.node(item) {
            V::ExprStatement { values } => Some(values),
            V::Assignment {
                op: K::Eq,
                targets,
                values,
            } => {
                // In the statement view the first `=` separates targets from
                // values; in the entry list it labels just the next value.
                let mut targets = self.tree.list(targets);
                let label = targets.next_back()?;
                let mut values = self.tree.list(values);
                let first = values.next()?;
                if !matches!(self.tree.node(label), V::Name { .. }) {
                    return None;
                }
                let label_index = targets.len();
                let mark = self.list.len();
                self.list.extend(targets);
                self.list.push(label);
                self.list.extend(values);
                let named = self.binary(label, K::Eq, first);
                self.list[mark + label_index] = named;
                Some(self.list(mark))
            },
            _ => None,
        }
    }

    fn array_type(&mut self) -> NodeId {
        let start = self.at;
        self.bump();
        let (form, extent) = if self.kind() == K::RBracket {
            (ArrayForm::Slice, None)
        } else if self.kind() == K::DotDot && self.peek(1) == K::RBracket {
            self.bump();
            (ArrayForm::Dynamic, None)
        } else if self.kind() == K::Star && self.peek(1) == K::RBracket {
            self.bump();
            (ArrayForm::ManyPointer, None)
        } else {
            (ArrayForm::Fixed, Some(self.expression(1, false)))
        };
        if !self.take(K::RBracket) {
            self.missing_closer(start, "missing `]` in array type");
        }
        let element = begins_type(self.kind()).then(|| self.type_expression());
        let form = if element.is_none() {
            ArrayForm::Bare
        } else {
            form
        };
        self.node(start, V::ArrayType {
            form,
            extent,
            element,
        })
    }
    pub(super) fn type_expression(&mut self) -> NodeId {
        self.type_expression_with_returns(false)
    }
    // Declarations own unparenthesized result commas. In a parameter or an
    // argument type the enclosing list owns them, unless explicitly grouped.
    pub(super) fn type_expression_with_returns(&mut self, allow_multiple: bool) -> NodeId {
        if self.nesting_exhausted() {
            return self.expression(13, false);
        }
        self.depth += 1;
        // Peel type prefixes iteratively. A polymorphic constraint belongs to
        // the binder *under* these prefixes, e.g. `[] *$T/interface Shape`.
        let mark = self.prefixes.len();
        while matches!(self.kind(), K::Star | K::DotDot) {
            let start = self.at;
            let op = self.kind();
            self.bump();
            self.prefixes.push((start, op));
        }
        let start = self.at;
        let poly = matches!(self.kind(), K::Dollar | K::DollarDollar);
        let mut ty = if self.kind() == K::LParen
            && !self.close(start).is_some_and(|close| {
                matches!(self.kind_at(close + 1), K::LParen | K::LBracket | K::Dot)
            }) {
            self.bump();
            self.procedure(start, ProcedureSite::Type { allow_multiple })
        } else if self.kind() == K::DirType {
            let ty = self.directive_with_type_results(Scope::Procedure, allow_multiple);
            self.postfix(ty, false, self.prefixes.len())
        } else {
            // Value aggregates following a type prefix belong outside it:
            // `[2] s32.[...]` has element type `[2] s32`, not `s32.[...]`.
            self.prefix(self.at, false, false)
        };
        if poly && self.take(K::Slash) {
            let interface = self.take(K::Interface);
            // Only a subtype restriction admits an explicit Type array here.
            // In ordinary type positions a trailing `.[...]` belongs to the caller.
            let constraint =
                if !interface && self.peek(1) == K::DotBracket && self.text() == b"Type" {
                    let element = self.name();
                    self.brace(Some(element))
                } else {
                    self.type_expression()
                };
            ty = self.node(start, V::PolyRestriction {
                interface,
                binder: ty,
                constraint,
            });
        }
        while self.prefixes.len() > mark {
            let (start, op) = self.prefixes.pop().expect("pending type prefix");
            ty = self.node(start, V::Unary { op, value: ty });
        }
        self.depth -= 1;
        ty
    }
    pub(super) fn type_alias_value(&mut self) -> NodeId {
        let value = self.type_expression_with_returns(true);
        // A type stops before a value suffix such as `.[...]`. In an
        // initializer that suffix applies to the complete `#type` expression.
        let value = self.postfix(value, true, self.prefixes.len());
        self.expression_after(value, Extent::From(1), true)
    }
    fn cast(&mut self, auto: bool) -> NodeId {
        let start = self.at;
        self.bump();
        let mode = self.cast_modes();
        let (ty, value) = if auto {
            (None, self.operand(start, Extent::Bitwise, true))
        } else {
            self.require(K::LParen, "expected cast type in parentheses");
            let ty = self.type_expression();
            let argument = self.take(K::Comma).then(|| self.full_operand(start));
            self.require(K::RParen, "missing `)` in cast");
            let value = argument
                .unwrap_or_else(|| self.operand(start, Extent::From(PREFIX_BINDING_POWER), true));
            (Some(ty), value)
        };
        self.node(start, V::Cast { mode, ty, value })
    }
    fn cast_modes(&mut self) -> CastMode {
        let mut mode = CastMode::Checked;
        while self.take(K::Comma) {
            mode = self.cast_mode();
        }
        mode
    }
    fn cast_mode(&mut self) -> CastMode {
        let mode = CastMode::from_modifier(self.text()).unwrap_or_else(|| {
            self.issue("CAST_MODE", "invalid cast mode");
            CastMode::Checked
        });
        if self.kind().is_name() {
            self.bump();
        }
        mode
    }
    fn if_value(&mut self, item_head: bool) -> (NodeId, bool) {
        let start = self.at;
        let keyword = self.kind();
        self.bump();
        let exhaustive = self.take(K::DirComplete);
        let condition = self.expression(1, false);
        let is_switch = self.take(K::EqEq);
        let then = self.at;
        let has_then = self.take(K::Then);
        let yes = if has_then
            || !matches!(
                self.kind(),
                K::Else | K::Eof | K::Semi | K::Comma | K::RBrace | K::RParen | K::RBracket
            ) {
            Some(if self.kind() == K::LBrace {
                self.block(Scope::Procedure)
            } else {
                self.full_operand(then)
            })
        } else {
            None
        };
        // `== {` alone is also retained in value syntax. At item head,
        // a top-level case identifies a statement switch, which leaves an
        // `else` for its enclosing `if`. Explicit value contexts never opt in.
        let switch = item_head
            && is_switch
            && yes.is_some_and(|body| {
                let V::Block { items } = self.tree.node(body) else {
                    return false;
                };
                self.tree.list(items).any(|item| {
                    matches!(self.tree.node(item), V::Control {
                        keyword: K::Case,
                        ..
                    })
                })
            });
        if !switch && self.kind() == K::Semi && self.peek(1) == K::Else {
            self.bump();
        }
        let no = if !switch && self.take(K::Else) {
            Some(if self.kind() == K::LBrace {
                self.block(Scope::Procedure)
            } else {
                self.full_operand(self.at - 1)
            })
        } else {
            None
        };
        let value = self.node(start, V::Conditional {
            keyword,
            branches: IfSyntax {
                condition,
                yes,
                no,
                exhaustive,
                is_switch,
            },
        });
        (value, switch)
    }

    fn procedure_shape(&self, open: usize, bare: bool) -> bool {
        let Some(close) = self.close(open) else {
            return false;
        };
        let next = self.kind_at(close + 1);
        matches!(next, K::Arrow | K::FatArrow)
            || (proc_modifier(next) && (bare || next != K::DirAsm))
            || (((bare && next == K::LBrace) || next == K::DotBracket)
                && self.is_parameter_shape(open + 1, close, next))
    }

    fn parenthesized(&mut self, bare: bool) -> NodeId {
        let start = self.at;
        self.bump();
        if self.procedure_shape(start, bare) {
            return self.procedure(start, ProcedureSite::Expression { bare });
        }
        // An empty or explicitly named parameter list cannot be an ordinary
        // group. Keep the signature and its body together during recovery.
        if bare
            && (self.starts_declaration() || self.kind() == K::RParen)
            && self.close(start).is_none_or(|close| {
                self.kind_at(close + 1).is_name() && self.kind_at(close + 2) == K::LBrace
            })
        {
            return self.procedure(start, ProcedureSite::Expression { bare });
        }
        let inner = self.group_operand(start);
        self.node(start, V::Group { inner })
    }

    fn group_operand(&mut self, start: usize) -> NodeId {
        let inner = self.expression(1, true);
        if !self.take(K::RParen) {
            self.missing_closer(
                start,
                if self.kind() == K::Semi {
                    "expected `)` before `;`"
                } else {
                    "missing `)`"
                },
            );
        }
        inner
    }

    fn is_parameter_shape(&self, mut pos: usize, close: usize, next: K) -> bool {
        if pos == close {
            return true;
        }
        while pos < close {
            match self.kind_at(pos) {
                K::Colon | K::ColonEq | K::ColonColon | K::Comma => return true,
                // Before an array literal, a single expression such as
                // `($T)` can still be its grouped element type.
                K::Using | K::Dollar | K::DollarDollar | K::DotDot if next == K::LBrace => {
                    return true;
                },
                _ => {},
            }
            pos = self.close(pos).map_or(pos + 1, |skip| skip + 1);
        }
        false
    }
    pub(super) fn procedure_results(
        &mut self,
        allow_multiple: bool,
        named_defaults: bool,
    ) -> Nodes {
        if self.take(K::LParen) {
            return self.parameters(K::RParen, DeclForm::Return);
        }
        let mark = self.mark();
        loop {
            let ret = self.parameter(
                DeclForm::Return,
                None,
                named_defaults && self.starts_declaration(),
            );
            self.list.push(ret);
            if !allow_multiple || self.kind() != K::Comma || !begins_type(self.peek(1)) {
                break;
            }
            self.bump();
        }
        self.list(mark)
    }

    fn procedure(&mut self, start: usize, site: ProcedureSite) -> NodeId {
        let (bare, allow_multiple) = match site {
            ProcedureSite::Type { allow_multiple } => (false, allow_multiple),
            ProcedureSite::Expression { bare } => (bare, bare),
        };
        let params = self.parameters(K::RParen, DeclForm::Parameter);
        let explicit_results = self.take(K::Arrow);
        let results = if explicit_results && self.kind() == K::LBrace {
            self.issue("EXPECTED", "expected a return type after `->`");
            Nodes::EMPTY
        } else if explicit_results {
            self.procedure_results(allow_multiple, bare)
        } else if bare && self.kind().is_name() && self.peek(1) == K::LBrace {
            self.issue("EXPECTED", "expected `->` before return type");
            self.procedure_results(allow_multiple, bare)
        } else {
            Nodes::EMPTY
        };
        let mark = self.mark();
        // A result like `-> #type () -> int #c_call` owns its ABI, but
        // linkage and a braced or arrow body belong to the outer declaration.
        let signature_only = matches!(site, ProcedureSite::Type { .. });
        while proc_modifier(self.kind())
            && !(signature_only && matches!(self.kind(), K::DirForeign | K::DirElsewhere))
        {
            let attr = self.directive(Scope::Procedure);
            self.list.push(attr);
        }
        let modifiers = self.list(mark);
        let (form, body) =
            if !signature_only && (bare || explicit_results) && self.kind() == K::LBrace {
                (ProcForm::Procedure, Some(self.procedure_body()))
            } else if !signature_only && self.take(K::FatArrow) {
                (ProcForm::Arrow, Some(self.arrow_body()))
            } else {
                (ProcForm::Signature, None)
            };
        self.node(start, V::Procedure {
            inlining: Inlining::Automatic,
            form,
            signature: ProcSyntax {
                params,
                results,
                modifiers,
                body,
                explicit_results,
            },
        })
    }
    fn arrow_body(&mut self) -> NodeId {
        // A bare brace immediately after `=>` is the lambda's statement
        // body, not the quoted block operand parsed in expression position.
        if self.kind() == K::LBrace {
            self.procedure_body()
        } else {
            self.expression(1, true)
        }
    }

    pub(super) fn parameters(&mut self, close: K, form: DeclForm) -> Nodes {
        let open = self.at - 1;
        let mark = self.mark();
        let mut scanned_through = self.at;
        while !matches!(self.kind(), K::Eof | K::RBrace | K::Semi) && self.kind() != close {
            let start = self.at;
            // Look ahead at a contiguous sequence of `name,` only once.
            // Only inputs group names before a colon. In `-> (T, n: int)`
            // the first result is anonymous, just as in `-> T, n: int`.
            let mut last_name = start;
            if form == DeclForm::Parameter
                && start >= scanned_through
                && self.kind().is_name()
                && self.peek(1) == K::Comma
            {
                while self.kind_at(last_name + 1) == K::Comma
                    && self.kind_at(last_name + 2).is_name()
                {
                    last_name += 2;
                }
                scanned_through = last_name;
            }
            // Only a typed colon groups names. An inferred default leaves
            // preceding entries anonymous, just as with compact `:=`.
            let grouped = (last_name > start
                && self.kind_at(last_name + 1) == K::Colon
                && self.kind_at(last_name + 2) != K::Eq)
                .then_some(last_name);
            let p = self.parameter(form, grouped, true);
            self.list.push(p);
            if self.take(K::Comma) {
                continue;
            }
            if self.at > start && self.starts_declaration() {
                self.issue_at(
                    self.at,
                    "EXPECTED",
                    format!(
                        "expected `,` before parameter `{}`",
                        String::from_utf8_lossy(self.text())
                    ),
                );
                continue;
            }
            break;
        }
        if !self.take(close) {
            let message = if form == DeclForm::Return {
                "missing `)` after return types"
            } else if self.kind() == K::LBrace {
                "missing `)` before the procedure body"
            } else {
                "missing `)` after parameters"
            };
            // An unmatched `]` immediately before the result arrow is not
            // the start of another statement. Keep the signature together.
            let wrong_close = form == DeclForm::Parameter
                && self.kind() == K::RBracket
                && self.peek(1) == K::Arrow
                && self.close(open).is_none();
            self.missing_closer(open, message);
            if wrong_close {
                self.bump();
            }
        }
        self.list(mark)
    }
    fn parameter(&mut self, form: DeclForm, grouped: Option<usize>, allow_default: bool) -> NodeId {
        let start = self.at;
        let mark = self.mark();
        while matches!(self.kind(), K::Using | K::DirDiscard) {
            let using = self.kind() == K::Using;
            let token = self.bump();
            let modifier = self.node(start, V::Directive {
                token,
                values: Nodes::EMPTY,
            });
            self.list.push(modifier);
            while using && self.take(K::Comma) {
                let modifier = self.expression(13, false);
                self.list.push(modifier);
            }
        }
        let leading_spread = self.take(K::DotDot);
        let modifiers = self.list(mark);
        let mark = self.mark();
        let named = self.starts_declaration()
            || (self.kind() == K::Remove && matches!(self.peek(1), K::Colon | K::ColonEq))
            || (matches!(self.kind(), K::Dollar | K::DollarDollar)
                && self.peek(1).is_name()
                && matches!(self.peek(2), K::Colon | K::ColonEq));
        let mut ty = None;
        let mut values = Nodes::EMPTY;
        if named || grouped.is_some() {
            if let Some(last) = grouped {
                while self.at < last {
                    let target = self.name();
                    self.list.push(target);
                    self.bump();
                }
            }
            let target = if self.kind() == K::Remove {
                self.name()
            } else {
                self.expression(13, false)
            };
            self.list.push(target);
            let colon = self.take(K::Colon);
            if colon && self.kind() != K::Eq {
                ty = Some(self.type_expression());
            } else if (colon && self.take(K::Eq))
                || self.take(K::ColonEq)
                || self.take(K::ColonColon)
            {
                let value = self.default_value();
                values = self.one(value);
            }
        } else if self.kind() != K::RParen {
            let first = self.type_expression();
            if self.at == start + 1
                && self.kind_at(start).is_name()
                && self.kind().is_name()
                && matches!(self.peek(1), K::Comma | K::RParen)
            {
                self.issue_at(
                    self.at,
                    "EXPECTED",
                    format!(
                        "expected `:` after parameter name `{}`",
                        String::from_utf8_lossy(self.lexed.text(start))
                    ),
                );
                self.list.push(first);
                ty = Some(self.type_expression());
            } else {
                ty = Some(first);
            }
        }
        let targets = self.list(mark);
        if leading_spread && let Some(value) = ty {
            ty = Some(self.node(start, V::Unary {
                op: K::DotDot,
                value,
            }));
        }
        // In a signature type, an ungrouped result stops at `=`;
        // the surrounding field or parameter may own the initializer.
        if allow_default && self.take(K::Eq) {
            let value = self.default_value();
            values = self.one(value);
        }
        let mark = self.mark();
        while self.kind() == K::Note || (form == DeclForm::Return && self.kind() == K::DirMust) {
            let note = if self.kind() == K::Note {
                self.note()
            } else {
                self.directive(Scope::Procedure)
            };
            self.list.push(note);
        }
        let notes = self.list(mark);
        self.node(start, V::Declaration {
            form,
            declaration: DeclSyntax {
                targets,
                ty,
                values,
                modifiers,
                notes,
            },
        })
    }
    // The signature owns an absent default, not the comma or closer that
    // exposed it. Once a value starts, expression recovery owns its operands.
    fn default_value(&mut self) -> NodeId {
        let start = self.at;
        if !operand_boundary(self.kind()) || self.nesting_exhausted() {
            return self.expression(1, true);
        }
        if !self.unterminated_token() {
            let separator = self
                .kind_at(start - 1)
                .spelling()
                .expect("default separator spelling");
            self.issue_at(
                start,
                "EXPRESSION",
                format!("expected a default value after `{separator}`"),
            );
        }
        self.node(start, V::Missing)
    }

    fn aggregate(&mut self) -> NodeId {
        let start = self.at;
        let keyword = self.kind();
        self.bump();
        let params = if self.take(K::LParen) {
            self.parameters(K::RParen, DeclForm::Parameter)
        } else {
            Nodes::EMPTY
        };
        let mark = self.mark();
        while self.kind() == K::Note {
            let note = self.note();
            self.list.push(note);
        }
        let tag = if keyword == K::Union && self.starts_declaration() {
            Some(self.parameter(DeclForm::Parameter, None, true))
        } else if matches!(keyword, K::Enum | K::EnumFlags)
            && begins_type(self.kind())
            && !self.kind().is_directive()
        {
            Some(self.type_expression())
        } else {
            None
        };
        while self.kind() == K::Note || self.kind().is_directive() {
            let modifier = if self.kind() == K::Note {
                self.note()
            } else {
                self.directive(Scope::Aggregate)
            };
            self.list.push(modifier);
        }
        let body = self.block(if matches!(keyword, K::Enum | K::EnumFlags) {
            Scope::Enumeration
        } else {
            Scope::Aggregate
        });
        while matches!(
            self.kind(),
            K::DirNoPadding | K::DirAlign | K::DirTypeInfoNone | K::DirTypeInfoNoSizeComplaint
        ) {
            let modifier = self.directive(Scope::Aggregate);
            self.list.push(modifier);
        }
        let modifiers = self.list(mark);
        self.node(start, V::Aggregate {
            keyword,
            parts: UnionSyntax {
                tag,
                params,
                modifiers,
                body,
            },
        })
    }
}

fn operand_boundary(kind: K) -> bool {
    matches!(
        kind,
        K::Eof
            | K::RBrace
            | K::RBracket
            | K::RParen
            | K::Semi
            | K::Comma
            | K::CommaComma
            | K::Else
            | K::Then
    )
}

fn begins_expr(kind: K) -> bool {
    kind.is_name()
        || kind.is_literal()
        || kind.is_directive()
        || matches!(
            kind,
            K::LParen
                | K::LBracket
                | K::Dot
                | K::DotBrace
                | K::DotBracket
                | K::Minus
                | K::Plus
                | K::Star
                | K::Bang
                | K::Tilde
                | K::Amp
                | K::Dollar
                | K::DollarDollar
                | K::Cast
                | K::Ifx
        )
}
fn begins_type(kind: K) -> bool {
    kind.is_name()
        || matches!(
            kind,
            K::LParen
                | K::LBracket
                | K::Star
                | K::Dollar
                | K::DollarDollar
                | K::DotDot
                | K::DirType
                | K::DirThis
                | K::DirContext
                | K::Struct
                | K::Union
                | K::Enum
                | K::EnumFlags
                | K::Interface
        )
}
fn proc_modifier(kind: K) -> bool {
    matches!(
        kind,
        K::DirForeign
            | K::DirElsewhere
            | K::DirCCall
            | K::DirNoCall
            | K::DirNoContext
            | K::DirExpand
            | K::DirModify
            | K::DirMust
            | K::DirDeprecated
            | K::DirIntrinsic
            | K::DirCompileTime
            | K::DirNoDebug
            | K::DirDump
            | K::DirNoArrayBoundsCheck
            | K::DirNoArithmeticOverflowCheck
            | K::DirCompiler
            | K::DirCompilerDispatch
            | K::DirRuntimeSupport
            | K::DirProgramExport
            | K::DirEntryPoint
            | K::DirSymmetric
            | K::DirCPPMethod
            | K::DirCppReturnTypeIsNonPod
            | K::DirBytes
            | K::DirAsm
    )
}
