//! Decode a demanded inline assembly block from the already paired, trivia-free tokens.
use std::borrow::Cow;

use jai_base::TextRange;

use crate::{TokenId, TokenKind as K, TokenStream};

#[derive(Debug)]
pub struct AsmOperand {
    pub text: String,
    pub range: TextRange,
    /// Identifier ranges within the normalized operand text (excluding declaration suffixes).
    pub names: Vec<std::ops::Range<usize>>,
    /// `Some("")` is an inferred register class (`tmp:`).
    pub declaration: Option<String>,
    pub pin: Option<String>,
}

#[derive(Debug)]
pub struct AsmLine {
    pub mnemonic: String,
    /// Authored range and canonical name of the type in a `?T` width suffix.
    pub width_type: Option<(TextRange, String)>,
    pub range: TextRange,
    /// A standalone declaration or pin is a single operand with no mnemonic.
    pub operands: Vec<AsmOperand>,
}

impl TokenStream {
    pub fn assembly_lines(
        &self,
        source: &[u8],
        body: TextRange,
    ) -> Result<Vec<AsmLine>, TextRange> {
        let ids: Vec<_> = self.ids_in(body).collect();
        let span = |ids: &[TokenId]| TextRange {
            start: self.span(ids[0]).start,
            end: self.span(ids[ids.len() - 1]).end,
        };
        let text = |id| {
            let at = self.span(id);
            if self.kind(id).is_name() {
                return self.identifier_text(source, id).ok_or(at);
            }
            std::str::from_utf8(source.get(at.start as usize..at.end as usize).ok_or(at)?)
                .map(Cow::Borrowed)
                .map_err(|_| at)
        };
        let mut lines = Vec::new();
        for ids in ids
            .split(|&id| self.kind(id) == K::Semi)
            .filter(|s| !s.is_empty())
        {
            let range = span(ids);
            let start = match ids.get(1).copied() {
                Some(id) => match self.kind(id) {
                    K::Colon | K::TripleEq => 0,
                    K::Dot | K::Question => 3,
                    // The lexer emits `.8` as one decimal literal. Only an attached
                    // suffix belongs to the mnemonic; `mov .8, ...` starts an operand.
                    K::DecFloat
                        if self.span(id).start == self.span(ids[0]).end
                            && text(id)?.starts_with('.') =>
                    {
                        2
                    },
                    _ => 1,
                },
                None => 1,
            };
            let head = ids.get(..start).ok_or(range)?;
            let mut width_type = None;
            let head = if let [instruction, marker, name] = head
                && self.kind(*marker) == K::Question
            {
                if !self.kind(*name).is_name() {
                    return Err(self.span(*name));
                }
                width_type = Some((self.span(*name), text(*name)?.into_owned()));
                std::slice::from_ref(instruction)
            } else {
                head
            };
            let mut mnemonic = String::new();
            for &id in head {
                mnemonic.push_str(&text(id)?);
            }
            let mut operands = Vec::new();
            if ids.len() > start {
                for operand in ids[start..].split(|&id| self.kind(id) == K::Comma) {
                    if operand.is_empty() {
                        return Err(range);
                    }
                    let range = span(operand);
                    // Both standalone and instruction-local declarations use
                    // `name [: [class]] [=== pin]`.
                    let mut declaration = None;
                    let mut pin = None;
                    let annotated = operand
                        .get(1)
                        .is_some_and(|&id| matches!(self.kind(id), K::Colon | K::TripleEq));
                    let operand = if annotated {
                        if !self.kind(operand[0]).is_name() {
                            return Err(range);
                        }
                        let mut rest = &operand[1..];
                        if self.kind(rest[0]) == K::Colon {
                            rest = &rest[1..];
                            declaration = Some(
                                if let [class, tail @ ..] = rest
                                    && self.kind(*class).is_name()
                                {
                                    rest = tail;
                                    text(*class)?.into_owned()
                                } else {
                                    String::new()
                                },
                            );
                        }
                        match rest {
                            [] => {},
                            [eq, reg] if self.kind(*eq) == K::TripleEq => {
                                pin = Some(text(*reg)?.into_owned())
                            },
                            _ => return Err(range),
                        }
                        &operand[..1]
                    } else {
                        operand
                    };
                    let mut spelling = String::new();
                    let mut names = Vec::new();
                    let mut prev = None;
                    for &id in operand {
                        if prev.is_some_and(|end| end != self.span(id).start) {
                            spelling.push(' ');
                        }
                        let word = text(id)?;
                        spelling.push_str(&word);
                        if self.kind(id).is_name() {
                            names.push(spelling.len() - word.len()..spelling.len());
                        }
                        prev = Some(self.span(id).end);
                    }
                    operands.push(AsmOperand {
                        text: spelling,
                        range,
                        declaration,
                        pin,
                        names,
                    });
                }
            }
            lines.push(AsmLine {
                mnemonic,
                width_type,
                range,
                operands,
            });
        }
        Ok(lines)
    }
}
