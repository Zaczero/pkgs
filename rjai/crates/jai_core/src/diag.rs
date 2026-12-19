//! Worker-local diagnostics with canonical merge order at the output boundary.

use jai_base::{FileId, TextRange};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DiagSeverity {
    Error,
    Warning,
    Info,
    Note,
}

/// Facts that survive the checking frame. Unknown is not a mismatch. A byte
/// target can accept a one-byte constant string without an explicit cast.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ValueHint {
    #[default]
    Unknown,
    Number,
    Byte,
    String,
    Bool,
}

impl ValueHint {
    /// Exclude only evident primitive mismatches, not implicit conversions.
    pub fn accepts(self, actual: Self) -> bool {
        use ValueHint::*;
        !matches!(
            (self, actual),
            (Number, String | Bool)
                | (Byte, Bool)
                | (String, Number | Byte | Bool)
                | (Bool, Number | Byte | String)
        )
    }
}

/// Positional argument categories are absent for named arguments, spreads
/// and holes. Never retain a fragment or checker-local identity in a report.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ImportUse {
    Type,
    Value(ValueHint),
    /// Only a concrete destination signature can select an overloaded value.
    Procedure,
    Callee(Option<Box<[ValueHint]>>),
}

/// Lexical evidence for a possible qualification. A named import can still
/// be pending when the checker reports a miss. Keep its source, never its
/// checker-local declaration ID, until the session knows the actual instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct ImportQualifier {
    pub rank: crate::spelling::Rank,
    pub name: &'static str,
    pub source: QualifierSource,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum QualifierSource {
    Field,
    Module,
    Pending(FileId, TextRange),
}

/// A missing qualifier cannot be repaired by importing its member bare.
/// For a bare name, prefer an exact qualification or import to a spelling guess.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum ImportSearch {
    QualifierOnly,
    Unqualified { spelling: Option<&'static str> },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum DiagNoteKind {
    Note,
    Help,
    /// Avoid recommending a second copy of this import in the same file.
    CorrectBareImport {
        module: String,
    },
    /// A deferred lookup. The session replaces the identifier with a note
    /// or drops it after the primary error budget and source merge.
    FindImport {
        qualifiers: Box<[ImportQualifier]>,
        search: ImportSearch,
        use_kind: ImportUse,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct DiagNote {
    pub kind: DiagNoteKind,
    pub location: Option<(FileId, TextRange)>,
    pub message: String,
    /// Short explanation shown beside the highlighted range, if located.
    pub label: Option<String>,
}

impl DiagNote {
    pub fn find_import(
        name: crate::SymId,
        qualifiers: Vec<ImportQualifier>,
        search: ImportSearch,
        use_kind: ImportUse,
    ) -> Self {
        Self {
            kind: DiagNoteKind::FindImport {
                qualifiers: qualifiers.into_boxed_slice(),
                search,
                use_kind,
            },
            ..Self::help(name.as_str())
        }
    }

    pub fn note(location: Option<(FileId, TextRange)>, message: impl Into<String>) -> Self {
        Self {
            kind: DiagNoteKind::Note,
            location,
            message: message.into(),
            label: None,
        }
    }

    pub fn help(message: impl Into<String>) -> Self {
        Self {
            kind: DiagNoteKind::Help,
            location: None,
            message: message.into(),
            label: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Diag {
    /// Absent for workspace-wide reports. A zero-width span is a real location.
    pub location: Option<(FileId, TextRange)>,
    pub severity: DiagSeverity,
    pub code: &'static str,
    pub message: String,
    /// Short explanation shown beside the highlighted range.
    pub label: Option<String>,
    pub notes: Vec<DiagNote>,
}

#[derive(Default)]
pub struct DiagSink {
    diagnostics: Vec<Diag>,
}

impl DiagSink {
    pub fn push(&mut self, diagnostic: Diag) {
        self.diagnostics.push(diagnostic);
    }

    pub fn as_slice(&self) -> &[Diag] {
        &self.diagnostics
    }

    /// Merge diagnostics in source order. Equivalent headlines keep the union
    /// of their supporting records, independent of the order workers finished.
    pub fn merge_and_sort(sinks: impl IntoIterator<Item = Self>) -> Vec<Diag> {
        let mut diagnostics: Vec<_> = sinks
            .into_iter()
            .flat_map(|sink| sink.diagnostics)
            .collect();
        fn key(diag: &Diag) -> impl Ord {
            (
                diag.location.is_none(), // Unlocated reports follow all source positions.
                diag.location,
                diag.severity,
                diag.code,
                &diag.message,
            )
        }
        diagnostics.sort_unstable_by(|a, b| {
            key(a)
                .cmp(&key(b))
                .then_with(|| a.label.cmp(&b.label))
                .then_with(|| a.notes.cmp(&b.notes))
        });
        diagnostics.dedup_by(|duplicate, kept| {
            if key(duplicate) != key(kept) {
                return false;
            }
            if kept.label.is_none() {
                kept.label = duplicate.label.take();
            }
            for note in duplicate.notes.drain(..) {
                if !kept.notes.contains(&note) {
                    kept.notes.push(note);
                }
            }
            true
        });
        diagnostics
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn merge_folds_repeated_headlines_without_losing_context() {
        fn sink(file: u32, note: &'static str) -> DiagSink {
            let mut sink = DiagSink::default();
            sink.push(Diag {
                location: Some((FileId(file), TextRange::new(1, 2))),
                severity: DiagSeverity::Error,
                code: "problem",
                message: "primary".into(),
                label: None,
                notes: vec![DiagNote::note(None, note)],
            });
            sink
        }
        let out =
            DiagSink::merge_and_sort([sink(1, "z"), sink(0, "b"), sink(1, "a"), sink(1, "z")]);
        assert_eq!(out.len(), 2);
        assert_eq!(
            out.iter()
                .flat_map(|diag| &diag.notes)
                .map(|note| note.message.as_str())
                .collect::<Vec<_>>(),
            ["b", "a", "z"]
        );
    }
}
