//! Resolve requests on retained diagnostics in one pass over the module roots.
//! Missing or unreadable providers must not mask a checking error.

use std::path::PathBuf;

use jai_core::diag::{ImportSearch, ImportUse};
use jai_core::{Diag, DiagNote, DiagNoteKind};
use jai_parse::{NodeId, NodeView as V, OwnedParsed, TokenKind as K};
use jai_semantic_model::TargetSpec;
use rustc_hash::FxHashMap;

use super::{Arm, Guards, modules, resolve, visit};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Availability {
    Excluded,
    Conditional,
    Parameters,
    Available,
}

/// Inspect the existing outline tree, never source substrings: operators in
/// comments, strings and opaque expressions must not affect a guard. A known
/// true disjunct or false conjunct is decisive even if its sibling is unknown.
pub(super) fn target_condition(
    parsed: &OwnedParsed,
    id: NodeId,
    target: TargetSpec,
) -> Option<bool> {
    if jai_base::stack_exhausted() {
        return None;
    }
    let evaluate = |node| target_condition(parsed, node, target);
    let tree = &parsed.tree;
    match tree.node(id) {
        V::Group { inner } => evaluate(inner),
        V::Unary { op: K::Bang, value } => Some(!evaluate(value)?),
        V::Binary {
            op: op @ (K::LogicalOr | K::LogicalAnd),
            left,
            right,
        } => {
            let decisive = op == K::LogicalOr;
            match evaluate(left) {
                Some(value) if value == decisive => Some(value),
                Some(_) => evaluate(right),
                None => evaluate(right).filter(|&value| value == decisive),
            }
        },
        V::Binary {
            op: op @ (K::EqEq | K::NotEq),
            left,
            right,
        } => {
            let V::Name {
                token,
                backticks: 0,
            } = tree.node(left)
            else {
                return None;
            };
            let V::Member { base: None, name } = tree.node(right) else {
                return None;
            };
            if parsed.tokens.kind(name) == K::BacktickIdent {
                return None;
            }
            let spelling = |id| parsed.tokens.identifier_text(&parsed.source, id);
            let equal =
                jai_engine::target_tag_matches(target, &spelling(token)?, &spelling(name)?)?;
            Some(equal == (op == K::EqEq))
        },
        _ => None,
    }
}

impl Guards {
    fn availability(&self) -> Availability {
        let mut available = Availability::Available;
        for guard in &self.0 {
            match (guard.value, &guard.arm) {
                (Some(false), Arm::Then) | (Some(true), Arm::Else) => {
                    return Availability::Excluded;
                },
                (None, _) | (_, Arm::Case(_)) => available = Availability::Conditional,
                _ => (),
            }
        }
        available
    }
}

/// Keep only unresolved requests and their best conditional explanation.
/// Each selected source can veto a provider independently, e.g. a module
/// must not recommend importing itself even when another caller can use it.
struct Request<'a> {
    file: Option<jai_base::FileId>,
    note: &'a mut DiagNote,
    fallback: Option<(Availability, DiagNote)>,
    family: jai_ir::hints::Family<()>,
}

impl Request<'_> {
    fn usage(&self) -> &ImportUse {
        let DiagNoteKind::FindImport { use_kind, .. } = &self.note.kind else {
            unreachable!("resolved requests are removed")
        };
        use_kind
    }

    fn explain(&mut self, availability: Availability, message: impl FnOnce() -> String) {
        if self
            .fallback
            .as_ref()
            .is_none_or(|(best, _)| *best < availability)
        {
            self.fallback = Some((availability, DiagNote::note(None, message())));
        }
    }
}

pub(crate) fn add_hints(
    roots: &[PathBuf],
    target: TargetSpec,
    diagnostics: &mut [Diag],
    can_add: impl Fn(jai_base::FileId, &str) -> bool + Sync,
) {
    let mut corrected = FxHashMap::<_, Vec<String>>::default();
    let mut requests = FxHashMap::<&str, Vec<Request<'_>>>::default();
    for diag in diagnostics.iter_mut() {
        let file = diag.location.map(|(file, _)| file);
        for note in &mut diag.notes {
            match &mut note.kind {
                DiagNoteKind::CorrectBareImport { module } => {
                    if let Some(file) = file {
                        corrected
                            .entry(file)
                            .or_default()
                            .push(std::mem::take(module));
                    }
                    note.kind = DiagNoteKind::Help;
                },
                DiagNoteKind::FindImport { .. } => {
                    // The spelling was interned at the use site, before the
                    // note's owned text. It can outlive an in-place repair.
                    let name = jai_core::SymId::intern(&note.message).as_str();
                    requests.entry(name).or_default().push(Request {
                        file,
                        note,
                        fallback: None,
                        family: Default::default(),
                    });
                },
                _ => {},
            }
        }
    }
    if requests.is_empty() {
        return;
    }
    let wanted: Vec<_> = requests.keys().copied().collect();
    // Import suggestions are optional. If the host cannot supply a compiler
    // stack, retain the original diagnostics without running the module walk.
    let _hints = jai_base::try_run_on_compiler_stack(|| {
        let Ok(names) = modules(roots, false) else {
            return;
        };
        for module in names {
            if module == "Preload" || module.contains(['"', '\\', '\n', '\r']) {
                continue;
            }
            let Ok(Some(entry)) = resolve(roots, &module) else {
                continue;
            };
            // A later #load can contribute a competing overload or module
            // parameter. Do not prescribe an import until its walk finishes.
            let mut parameters = false;
            let complete = visit(&entry, Some((target, &wanted)), |file| {
                parameters |= file.ir.module_parameters().any(|site| {
                    site.groups.iter().any(|group| {
                        group.kind == jai_ir::ModuleParameterGroup::Instance
                            && group.parameters.iter().any(|p| p.default.is_none())
                    }) && file.guards(site.branch).availability() != Availability::Excluded
                });
                for row in file.exports() {
                    let name = row.name.as_str();
                    let Some(uses) = requests.get_mut(name) else {
                        continue;
                    };
                    let guards = file.guards(row.branch);
                    let availability = guards.availability();
                    for request in uses {
                        let fit = file.ir.usage_fit(row, request.usage(), |_| false);
                        if availability == Availability::Available {
                            request.family.consider(fit, ());
                        } else if fit.plausible()
                            && request.file.is_none_or(|id| can_add(id, &module))
                        {
                            request.explain(availability, || {
                                if availability == Availability::Excluded {
                                    format!(
                                        "`{module}.{name}` is unavailable on {}:{guards}",
                                        target.name()
                                    )
                                } else {
                                    format!("`{module}.{name}` is conditional:{guards}")
                                }
                            });
                        }
                    }
                }
            })
            .is_ok();
            requests.retain(|&name, uses| {
                uses.retain_mut(|request| {
                    let family = std::mem::take(&mut request.family);
                    if !complete || !family.plausible(request.usage()) {
                        return true;
                    }
                    if let Some(source) = request.file {
                        if corrected
                            .get(&source)
                            .is_some_and(|names| names.contains(&module))
                        {
                            return false;
                        }
                        if !can_add(source, &module) {
                            return true;
                        }
                    }
                    if parameters {
                        request.explain(Availability::Parameters, || format!(
                            "`{module}` declares `{name}`; check its module parameters before importing"
                        ));
                        return true;
                    }
                    *request.note = DiagNote::help(format!(
                        "`{name}` is exported by module `{module}`; add `#import \"{module}\";`"
                    ));
                    false
                });
                !uses.is_empty()
            });
            if requests.is_empty() {
                break;
            }
        }
    });
    for request in requests.into_values().flatten() {
        // Only a usable exact export outranks the visible spelling. A
        // conditional or parameterized provider is not a definite repair.
        if let DiagNoteKind::FindImport {
            search: ImportSearch::Unqualified {
                spelling: Some(name),
            },
            ..
        } = &request.note.kind
        {
            *request.note = DiagNote::help(format!("did you mean `{name}`?"));
        } else if let Some((_, note)) = request.fallback {
            *request.note = note;
        }
    }
    for diag in diagnostics {
        diag.notes
            .retain(|n| !matches!(n.kind, DiagNoteKind::FindImport { .. }));
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use jai_core::{DiagSeverity, SymId};

    use super::*;

    #[test]
    fn stock_import_hints_prefer_the_defining_module() {
        let roots = [Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")];
        let mut diagnostics =
            ["reset_temporary_storage", "min", "max", "clamp", "abs"].map(|name| Diag {
                location: None,
                severity: DiagSeverity::Error,
                code: "JAI_CHECK",
                message: name.into(),
                label: None,
                notes: vec![DiagNote::find_import(
                    SymId::intern(name),
                    Vec::new(),
                    ImportSearch::Unqualified { spelling: None },
                    ImportUse::Callee(None),
                )],
            });
        add_hints(
            &roots,
            TargetSpec::of(crate::Target::HOST),
            &mut diagnostics,
            |_, _| true,
        );
        for diag in diagnostics {
            let module = if diag.message == "abs" {
                "Math"
            } else {
                "Basic"
            };
            assert!(
                diag.notes[0]
                    .message
                    .contains(&format!("#import \"{module}\";")),
                "{diag:?}"
            );
        }
    }
}
