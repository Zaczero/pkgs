//! Distinguish self-terminating forms and quoted fragments from missing
//! statement boundaries. Only entered if there was no semicolon.

use jai_core::DiagNote;

use super::*;

#[derive(PartialEq, Eq)]
pub(super) enum Simple {
    Expression,
    Statement,
    Declaration,
}

impl<const SKIP: bool> Parser<'_, SKIP> {
    pub(super) fn unterminated(&mut self, scope: Scope, start: usize, form: Simple) {
        if self.at == start || scope == Scope::BraceExpression {
            return;
        }
        let previous = self.kind_at(self.at - 1);
        // A nested #code statement may have consumed the terminator. A here
        // string ends on its own delimiter line. Require separation between
        // statements, not before a closing delimiter, `else`, or end of input.
        if matches!(
            previous,
            K::Semi | K::RBrace | K::HereString | K::Invalid | K::Note | K::DirNoPadding
        ) || matches!(
            self.kind(),
            K::Eof | K::Comma | K::RParen | K::RBracket | K::RBrace | K::Else | K::Invalid
        ) || self
            .tree
            .diagnostics()
            .last()
            .and_then(|d| d.location)
            .is_some_and(|(_, range)| range.start >= self.lexed.span(start).start)
        {
            return;
        }
        if self.numeric_tail() {
            self.take(K::Semi);
            return;
        }
        let head = self.lexed.text(start);
        let next = self.kind();
        if form == Simple::Expression
            && self.at == start + 1
            && self.kind_at(start).is_name()
            && next.is_name()
        {
            let name = String::from_utf8_lossy(head);
            let second = String::from_utf8_lossy(self.text());
            if scope == Scope::Aggregate {
                self.issue_at(
                    self.at,
                    "EXPECTED",
                    format!("expected `:` after field name `{name}`"),
                );
                return;
            }
            let proc_name = if matches!(head, b"fn" | b"func") {
                self.at
            } else if head == b"pub" && self.text() == b"fn" {
                self.at + 1
            } else {
                start
            };
            if proc_name != start
                && self.kind_at(proc_name).is_name()
                && self.kind_at(proc_name + 1) == K::LParen
            {
                let name = String::from_utf8_lossy(self.lexed.text(proc_name));
                self.issue_at(
                    start,
                    "EXPECTED",
                    format!("declare procedure `{name}` with `{name} :: (...)`"),
                );
                self.at = self.close(proc_name + 1).map_or(proc_name, |end| end + 1);
                if self.text() == b"void" {
                    self.bump();
                }
                return;
            }
            if self.peek(1) == K::Eq {
                let help = if matches!(head, b"let" | b"var") {
                    format!("use `{second} := value` to infer the type")
                } else if matches!(
                    self.text(),
                    b"int" | b"float" | b"bool" | b"string" | b"s32" | b"u32"
                ) {
                    format!("write `{name}: {second}`")
                } else {
                    format!("write `{second}: {name}`")
                };
                self.issue_range(
                    self.lexed.span(self.at),
                    "EXPECTED",
                    "expected `:` in declaration or `;` between statements",
                )
                .notes
                .push(DiagNote::help(help));
                return;
            }
        }
        if matches!(next, K::Question | K::Arrow | K::ColonEq) {
            self.issue("EXPRESSION", match next {
                K::Question => "unexpected `?`; use `ifx condition then value else alternative`",
                K::Arrow => "use `.` for member access, even through a pointer",
                _ => "expected `=` after an explicit type, not `:=`",
            });
            self.bump();
            self.recover_item();
            return;
        }
        // An apparent next operand can be part of a directive or type,
        // including a custom iterator or a postfix attribute. Require an
        // actual second declaration or assignment, not just another name.
        if matches!(scope, Scope::Aggregate | Scope::Enumeration)
            || !(self.starts_declaration()
                || (next.is_name() && matches!(expression::binding(self.peek(1)), Some((1, 1))))
                || (previous == K::RParen
                    && form == Simple::Expression
                    && next.is_name()
                    && self.peek(1) == K::LParen))
        {
            return;
        }
        let end = self.lexed.span(self.at - 1).end;
        let message = if form == Simple::Declaration && self.kind_at(start).is_name() {
            format!(
                "expected `;` after declaration of `{}`",
                String::from_utf8_lossy(head)
            )
        } else {
            "expected `;` after statement".into()
        };
        self.issue_range(TextRange { start: end, end }, "EXPECTED", message);
    }

    pub(super) fn numeric_tail(&mut self) -> bool {
        let number = match self.kind_at(self.at - 1) {
            K::DecInt | K::BinInt | K::OctInt | K::HexInt => "integer",
            K::DecFloat | K::HexFloat => "float",
            _ => return false,
        };
        if self.lexed.span(self.at - 1).end != self.lexed.span(self.at).start {
            return false;
        }
        if self.kind() == K::DecFloat && self.text().starts_with(b".") {
            let start = self.lexed.span(self.at).start;
            self.issue_range(
                TextRange {
                    start,
                    end: start + 1,
                },
                "NUMBER",
                "unexpected second decimal point in number",
            );
        } else if matches!(self.kind(), K::Ident | K::EscapedIdent) {
            self.issue_at(
                self.at,
                "NUMBER",
                format!(
                    "unexpected suffix `{}` on {number} literal",
                    String::from_utf8_lossy(self.text())
                ),
            );
        } else {
            return false;
        }
        self.bump();
        true
    }
}
