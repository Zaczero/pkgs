//! Cold, negative evidence for diagnostics. Compare a use with an outline or
//! a local signature without looking at bodies, evaluating defaults, or
//! pretending to run overload resolution.

use jai_core::diag::{ImportUse, ValueHint};
use jai_intern::TypeId;
use rustc_hash::FxHashMap;

use super::declarations::{binding_targets, target_place};
use super::*;

/// Positional arguments don't distinguish labels or return types. Only a
/// non-generic signature with known builtin formals has a comparable key.
pub enum Fit {
    No,
    Possible,
    Fixed {
        supplied: SmallVec<[SymId; 4]>,
        defaults: usize,
    },
}

impl Fit {
    pub fn plausible(&self) -> bool {
        !matches!(self, Self::No)
    }

    fn when(possible: bool) -> Self {
        if possible { Self::Possible } else { Self::No }
    }
}

struct Best<R> {
    rank: (usize, R),
    tied: bool,
}

/// Compare only equal positional prefixes: fewest defaults wins, then
/// visibility. Without checking conversions we can't order distinct prefixes,
/// so withhold advice if any plausible prefix has a tie for first place.
#[derive(Default)]
pub struct Family<R> {
    viable: usize,
    fixed: FxHashMap<SmallVec<[SymId; 4]>, Best<R>>,
}

impl<R: Ord + Copy> Family<R> {
    pub fn consider(&mut self, fit: Fit, visibility: R) {
        self.viable += usize::from(fit.plausible());
        if let Fit::Fixed { supplied, defaults } = fit {
            let rank = (defaults, visibility);
            self.fixed
                .entry(supplied)
                .and_modify(|best| {
                    if rank <= best.rank {
                        best.tied = rank == best.rank;
                        best.rank = rank;
                    }
                })
                .or_insert(Best { rank, tied: false });
        }
    }

    pub fn plausible(&self, usage: &ImportUse) -> bool {
        match usage {
            ImportUse::Type | ImportUse::Value(_) => self.viable == 1,
            ImportUse::Procedure | ImportUse::Callee(_) => {
                self.viable != 0 && !self.fixed.values().any(|best| best.tied)
            },
        }
    }
}

/// Each syntax owner projects one group at a time. Once a binder or a
/// complex parameter could shadow a type name, rely on arity alone.
struct Group {
    width: usize,
    defaulted: bool,
    pack: bool,
    plain_type: Option<SymId>,
}

fn positional(
    args: &[ValueHint],
    groups: impl Iterator<Item = Group>,
    is_record: impl Fn(SymId) -> bool,
) -> Fit {
    let mut supplied = SmallVec::new();
    let mut next = 0;
    let mut plain = true;
    for group in groups {
        if group.pack {
            return Fit::Possible;
        }
        let end = next + group.width.max(1);
        if end > args.len() && !group.defaulted {
            return Fit::No;
        }
        if plain && let Some(name) = group.plain_type {
            let expected = TypeId::builtin_hint(name);
            let actual = &args[next.min(args.len())..end.min(args.len())];
            if actual.iter().any(|&arg| !expected.accepts(arg))
                || (next == 0
                    && expected == ValueHint::Unknown
                    && actual.contains(&ValueHint::Number)
                    && is_record(name))
            {
                return Fit::No;
            }
            plain = expected != ValueHint::Unknown;
            if plain {
                supplied.extend(std::iter::repeat_n(name, actual.len()));
            }
        } else {
            plain = false;
        }
        next = end;
    }
    if args.len() > next {
        Fit::No
    } else if plain {
        Fit::Fixed {
            supplied,
            defaults: next - args.len(),
        }
    } else {
        Fit::Possible
    }
}

impl Fragment {
    /// A sibling's signature may be available syntactically before its
    /// declaration is checked. Only treat an unshadowed name as a builtin.
    pub fn local_call_fit(
        &self,
        proc: &Procedure,
        usage: &ImportUse,
        unshadowed: impl Fn(SymId) -> bool,
    ) -> Fit {
        let ImportUse::Callee(Some(args)) = usage else {
            return Fit::Possible;
        };
        let groups = proc.params.iter().map(|param| {
            let plain_type = if !param.using
                && param.bindings.iter().all(|b| b.binder.is_none())
                && let Some(ty) = param.ty
                && let TypeExprView::Named { path } = self.ty(ty)
                && self.list(path).len() == 1
            {
                self.list(path).next().filter(|&n| unshadowed(n))
            } else {
                None
            };
            Group {
                width: param.bindings.len(),
                defaulted: param.default.is_some(),
                pack: param.spread.is_some(),
                plain_type,
            }
        });
        positional(args, groups, |_| false)
    }
}

impl IrFile {
    /// Reject impossible corrections from the retained declaration syntax.
    /// No lowering, body replay, header checking or default evaluation. The
    /// declaration must come from this file's outline.
    pub fn usage_fit(
        &self,
        row: &DeclOutline,
        usage: &ImportUse,
        is_record: impl Fn(SymId) -> bool,
    ) -> Fit {
        if matches!(usage, ImportUse::Type) {
            return Fit::when(matches!(
                row.kind,
                DeclKind::Struct | DeclKind::Union | DeclKind::Enum | DeclKind::Alias
            ));
        }
        if matches!(usage, ImportUse::Procedure) {
            return Fit::when(row.kind == DeclKind::Proc);
        }
        if let ImportUse::Value(expected) = *usage
            && !matches!(row.kind, DeclKind::Const | DeclKind::Global)
        {
            return Fit::when(expected == ValueHint::Unknown);
        }
        let Some((tree, owner)) = self.source.outline_node(row.syntax) else {
            return Fit::when(row.kind == DeclKind::Proc);
        };
        let item = match tree.node(owner) {
            V::Using { target, .. } => target,
            _ => owner,
        };
        let V::Declaration { form, declaration } = tree.node(item) else {
            return Fit::No;
        };
        let mut values = tree.list(declaration.values);
        let value = if values.len() == 1 {
            values.next()
        } else {
            values.nth(row.target as usize)
        };
        if let ImportUse::Value(expected) = *usage {
            let Some(value) = value else {
                return Fit::Possible;
            };
            if matches!(tree.node(value), V::Directive { token, .. } if self.source.input.tokens.kind(token) == K::DirImport)
            {
                return Fit::No;
            }
            // An explicit annotation may change the literal's type. Do not
            // use the header cache: an unrelated read can make it ready.
            if expected == ValueHint::Unknown {
                return Fit::Possible;
            }
            let (shared, mut targets) = binding_targets(tree, form, declaration);
            if shared.is_some()
                || targets
                    .nth(row.target as usize)
                    .is_none_or(|(_, _, ty)| ty.is_some())
            {
                return Fit::Possible;
            }
            let literal = match tree.node(value) {
                V::Literal { token } => literal_kind(self.source.input.tokens.kind(token)),
                V::StringSequence { .. } => Some(LiteralKind::String),
                _ => None,
            };
            return Fit::when(literal.is_none_or(|kind| expected.accepts(kind.hint())));
        }
        let ImportUse::Callee(args) = usage else {
            return Fit::No;
        };
        let Some(value) = value else {
            return Fit::No;
        };
        let params = match tree.node(value) {
            V::Procedure { signature, .. } if row.kind == DeclKind::Proc => signature.params,
            V::Aggregate { parts, .. } if !parts.params.is_empty() => parts.params,
            _ => return Fit::No,
        };
        let Some(args) = args else {
            return Fit::Possible;
        };
        let groups = tree.list(params).map(|id| {
            let V::Declaration {
                declaration: param, ..
            } = tree.node(id)
            else {
                return Group {
                    width: 1,
                    defaulted: false,
                    pack: false,
                    plain_type: None,
                };
            };
            let (ty, spread) = self.source.parameter_type(tree, param);
            let plain_type = if param.modifiers.is_empty()
                && tree.list(param.targets).all(|id| {
                    matches!(tree.node(target_place(tree, id)), V::Name {
                        backticks: 0,
                        ..
                    })
                })
                && let Some(ty) = ty
                && let V::Name {
                    token,
                    backticks: 0,
                } = tree.node(ty)
            {
                Some(self.source.name(token, 0).symbol)
            } else {
                None
            };
            Group {
                width: tree.list(param.targets).len(),
                defaulted: !param.values.is_empty(),
                pack: spread.is_some(),
                plain_type,
            }
        });
        positional(args, groups, is_record)
    }
}
