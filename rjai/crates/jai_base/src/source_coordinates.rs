use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::{
    DiagnosticSourceSpan, FileId, SourceFile, SourceOriginParent, SourceOriginSnapshot,
    SourceRangeReplacement, SourceRevision, TextRange, UnitOwner,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SourceProjectionError {
    MissingDebuggerDocument {
        source: crate::SourceSnapshotIdentity,
    },
    ConflictingDebuggerDocument {
        source: crate::SourceSnapshotIdentity,
    },
    InvalidRange {
        file: FileId,
        revision: SourceRevision,
        range: TextRange,
    },
    PieceGap {
        range: TextRange,
    },
    PieceOverlap {
        range: TextRange,
    },
    CopyLengthMismatch {
        buffer: TextRange,
        content: TextRange,
    },
    CopyBytesMismatch {
        buffer: TextRange,
        content: TextRange,
    },
    InvalidSeparator {
        buffer: TextRange,
    },
    MissingParent {
        source: FileId,
        parent: FileId,
    },
    InvalidOriginRange {
        source: FileId,
        parent: FileId,
        range: TextRange,
    },
    WrongBuffer {
        file: FileId,
        revision: SourceRevision,
    },
    WrongOwner {
        file: FileId,
        owner: UnitOwner,
    },
    OffsetOverflow,
}

impl std::fmt::Display for SourceProjectionError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "invalid source-coordinate ownership: {self:?}")
    }
}
impl std::error::Error for SourceProjectionError {}

fn validate_range(source: &SourceFile, range: TextRange) -> Result<(), SourceProjectionError> {
    if range.start > range.end || range.end as usize > source.source.len() {
        return Err(SourceProjectionError::InvalidRange {
            file: source.id,
            revision: source.revision,
            range,
        });
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ContentPiece<S> {
    Copy {
        buffer: TextRange,
        source: S,
        range: TextRange,
    },
    Anchor {
        buffer: TextRange,
        source: S,
        range: TextRange,
    },
}
impl<S> ContentPiece<S> {
    fn buffer(&self) -> TextRange {
        match self {
            Self::Copy { buffer, .. } | Self::Anchor { buffer, .. } => *buffer,
        }
    }
    fn source(&self) -> &S {
        match self {
            Self::Copy { source, .. } | Self::Anchor { source, .. } => source,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum ContentProjection<S> {
    Identity,
    Composed(Arc<[ContentPiece<S>]>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SourceRangeProjection<S> {
    content: ContentProjection<S>,
    depth: usize,
    replacements: Arc<[SourceRangeReplacement]>,
}

fn push_span<S: Clone + PartialEq>(spans: &mut Vec<(S, TextRange)>, source: &S, range: TextRange) {
    if let Some((previous, previous_range)) = spans.last_mut()
        && previous == source
        && previous_range.end == range.start
    {
        previous_range.end = range.end;
    } else {
        spans.push((source.clone(), range));
    }
}

impl<S: Clone + PartialEq> SourceRangeProjection<S> {
    fn admission_range(&self, identity: &S, range: TextRange) -> Vec<(S, TextRange)> {
        let ContentProjection::Composed(pieces) = &self.content else {
            return vec![(identity.clone(), range)];
        };
        if range.start == range.end {
            let offset = range.start;
            let piece = pieces
                .iter()
                .find(|piece| {
                    let buffer = piece.buffer();
                    buffer.start <= offset && offset < buffer.end
                })
                .or_else(|| {
                    pieces
                        .iter()
                        .rev()
                        .find(|piece| piece.buffer().end == offset)
                });
            return piece
                .into_iter()
                .map(|piece| {
                    let target = match piece {
                        ContentPiece::Copy { buffer, range, .. } => {
                            range.start + offset - buffer.start
                        },
                        ContentPiece::Anchor { range, .. } => range.start,
                    };
                    (
                        piece.source().clone(),
                        TextRange::new(target as usize, target as usize),
                    )
                })
                .collect();
        }
        let mut spans = Vec::new();
        for piece in pieces.iter() {
            let buffer = piece.buffer();
            let start = range.start.max(buffer.start);
            let end = range.end.min(buffer.end);
            if start >= end {
                continue;
            }
            let projected = match piece {
                ContentPiece::Copy { range, .. } => TextRange::new(
                    (range.start + start - buffer.start) as usize,
                    (range.start + end - buffer.start) as usize,
                ),
                ContentPiece::Anchor { range, .. } => *range,
            };
            push_span(&mut spans, piece.source(), projected);
        }
        spans
    }

    fn insertion_range(&self, range: TextRange) -> TextRange {
        let mut start = range.start;
        let mut end = range.end;
        for level in (0..self.depth).rev() {
            let replacements = self.level(level);
            start = parent_offset(replacements, start, false);
            end = parent_offset(replacements, end, true);
        }
        TextRange::new(start as usize, end.max(start) as usize)
    }

    fn ordering_path(&self, identity: &S, offset: u32) -> (S, Vec<u32>) {
        fn at_level<S: Clone + PartialEq>(
            projection: &SourceRangeProjection<S>,
            level_count: usize,
            offset: u32,
        ) -> Vec<u32> {
            if level_count == 0 {
                return vec![offset];
            }
            let replacements = projection.level(level_count - 1);
            if let Some(replacement) = replacements.iter().find(|replacement| {
                replacement.generated_range.start <= offset
                    && offset < replacement.generated_range.end
            }) {
                let mut path =
                    at_level(projection, level_count - 1, replacement.parent_range.start);
                path.push(offset - replacement.generated_range.start);
                return path;
            }

            let mut shift = 0i64;
            for replacement in replacements {
                if offset < replacement.generated_range.start {
                    break;
                }
                if offset >= replacement.generated_range.end {
                    shift +=
                        i64::from(replacement.parent_range.end - replacement.parent_range.start)
                            - i64::from(
                                replacement.generated_range.end - replacement.generated_range.start,
                            );
                }
            }
            at_level(
                projection,
                level_count - 1,
                (i64::from(offset) + shift) as u32,
            )
        }

        let mut path = at_level(self, self.depth, offset);
        let root_offset = *path.first().expect("an ordering path retains its root");
        let (source, source_range) = self
            .admission_range(
                identity,
                TextRange::new(root_offset as usize, root_offset as usize),
            )
            .into_iter()
            .next()
            .unwrap_or_else(|| {
                (
                    identity.clone(),
                    TextRange::new(root_offset as usize, root_offset as usize),
                )
            });
        // Composed admissions can place copied text at a different source and
        // offset than its position in the materialized buffer.
        path[0] = source_range.start;
        (source, path)
    }

    fn level(&self, level: usize) -> &[SourceRangeReplacement] {
        let first = self
            .replacements
            .partition_point(|r| r.expansion_depth < level);
        let last = self
            .replacements
            .partition_point(|r| r.expansion_depth <= level);
        &self.replacements[first..last]
    }

    fn unchanged_ranges(&self, from_depth: usize, range: TextRange) -> Vec<(TextRange, TextRange)> {
        let mut unchanged = vec![(range, range)];
        for level in (from_depth..self.depth).rev() {
            let mut next = Vec::new();
            for (final_range, current) in unchanged {
                let mut cursor = current.start;
                let mut shift = 0i64;
                for r in self.level(level) {
                    let start = cursor;
                    let end = current.end.min(r.generated_range.start);
                    if start < end {
                        next.push((
                            TextRange::new(
                                (final_range.start + start - current.start) as usize,
                                (final_range.start + end - current.start) as usize,
                            ),
                            TextRange::new(
                                (i64::from(start) + shift) as usize,
                                (i64::from(end) + shift) as usize,
                            ),
                        ));
                    }
                    cursor = cursor.max(r.generated_range.end).min(current.end);
                    shift += r.parent_range.len() as i64 - r.generated_range.len() as i64;
                }
                if cursor < current.end {
                    next.push((
                        TextRange::new(
                            (final_range.start + cursor - current.start) as usize,
                            final_range.end as usize,
                        ),
                        TextRange::new(
                            (i64::from(cursor) + shift) as usize,
                            (i64::from(current.end) + shift) as usize,
                        ),
                    ));
                }
            }
            unchanged = next;
        }
        unchanged
    }
}

fn parent_offset(replacements: &[SourceRangeReplacement], offset: u32, is_end: bool) -> u32 {
    let mut shift = 0i64;
    for replacement in replacements {
        let generated = replacement.generated_range;
        let parent = replacement.parent_range;
        if if is_end {
            offset <= generated.start
        } else {
            offset < generated.start
        } {
            break;
        }
        if offset >= generated.end {
            shift += parent.len() as i64 - generated.len() as i64;
        } else {
            return if is_end { parent.end } else { parent.start };
        }
    }
    (i64::from(offset) + shift) as u32
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedSourceRange {
    pub primary: DiagnosticSourceSpan,
    pub related: Vec<DiagnosticSourceSpan>,
}

/// Forward boundary correspondence through authenticated textual insertions.
/// A point inside replaced text maps before its replacement; this preserves
/// lookup order without claiming that the removed syntax still exists.
pub struct SourceMaterializationExtension<'a> {
    earlier: &'a SourceCoordinateContext,
    later: &'a SourceCoordinateContext,
}

impl SourceMaterializationExtension<'_> {
    pub fn project_boundary(&self, position: u32) -> Result<u32, SourceProjectionError> {
        if position as usize > self.earlier.materialized_source().len() {
            return Err(SourceProjectionError::InvalidRange {
                file: self.earlier.origin.source.id,
                revision: self.earlier.origin.source.revision,
                range: TextRange::new(position as usize, position as usize),
            });
        }
        let mut position = position;
        for level in self.earlier.projection.depth..self.later.projection.depth {
            let mut shift = 0i64;
            let mut replaced = None;
            for replacement in self.later.projection.level(level) {
                let parent = replacement.parent_range;
                if position <= parent.start {
                    break;
                }
                if position < parent.end {
                    replaced = Some(replacement.generated_range.start);
                    break;
                }
                shift += replacement.generated_range.len() as i64 - parent.len() as i64;
            }
            position = replaced.unwrap_or((i64::from(position) + shift) as u32);
        }
        Ok(position)
    }
}

pub(crate) mod materialization;
pub(crate) mod projection;
#[cfg(test)]
mod tests;
pub use materialization::{
    AdmissionSourceSpan, AdmittedContentPiece, ProjectedAdmissionRange, SourceAdmissionProjection,
    SourceCoordinateContext,
};
pub use projection::{
    DebuggerSourceProjection, GeneratedDebugSourceBinding, RuntimeSourceSite, physical_source_range,
};
