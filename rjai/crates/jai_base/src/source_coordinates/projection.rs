use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeneratedDebugSourceBinding {
    generated: TextRange,
    materialization: Arc<SourceCoordinateContext>,
    document: Option<DiagnosticSourceSpan>,
}

#[derive(Clone, Debug)]
pub struct DebuggerSourceProjection {
    context: Arc<SourceCoordinateContext>,
    bindings: Vec<GeneratedDebugSourceBinding>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RuntimeSourceSite {
    source: Arc<SourceOriginSnapshot>,
    range: TextRange,
}

pub fn physical_source_range(
    file: FileId,
    replacements: impl IntoIterator<Item = SourceRangeReplacement>,
    depth: usize,
    range: TextRange,
) -> TextRange {
    let mut replacements = replacements
        .into_iter()
        .filter(|r| r.generated_file == file && r.parent_file == file)
        .collect::<Vec<_>>();
    replacements.sort_by_key(|r| (r.expansion_depth, r.generated_range.start));
    SourceRangeProjection::<()> {
        content: ContentProjection::Identity,
        depth,
        replacements: replacements.into(),
    }
    .insertion_range(range)
}

impl GeneratedDebugSourceBinding {
    pub fn with_document(
        &self,
        document: DiagnosticSourceSpan,
    ) -> Result<Self, SourceProjectionError> {
        Self::new(
            self.generated,
            Arc::clone(&self.materialization),
            Some(document),
        )
    }
    pub fn generated(&self) -> TextRange {
        self.generated
    }
    pub fn context(&self) -> &Arc<SourceCoordinateContext> {
        &self.materialization
    }
    pub fn document(&self) -> Option<&DiagnosticSourceSpan> {
        self.document.as_ref()
    }

    pub fn new(
        generated: TextRange,
        materialization: Arc<SourceCoordinateContext>,
        document: Option<DiagnosticSourceSpan>,
    ) -> Result<Self, SourceProjectionError> {
        let bytes = materialization
            .materialized_source()
            .get(generated.start as usize..generated.end as usize)
            .ok_or(SourceProjectionError::InvalidRange {
                file: materialization.origin.source.id,
                revision: materialization.origin.source.revision,
                range: generated,
            })?;
        if let Some(document) = &document {
            if generated.len() != document.range().len() {
                return Err(SourceProjectionError::CopyLengthMismatch {
                    buffer: generated,
                    content: document.range(),
                });
            }
            if bytes
                != &document.source().source.source
                    [document.range().start as usize..document.range().end as usize]
            {
                return Err(SourceProjectionError::CopyBytesMismatch {
                    buffer: generated,
                    content: document.range(),
                });
            }
        }
        Ok(Self {
            generated,
            materialization,
            document,
        })
    }
}

impl DebuggerSourceProjection {
    pub fn new(
        context: Arc<SourceCoordinateContext>,
        bindings: impl IntoIterator<Item = GeneratedDebugSourceBinding>,
    ) -> Result<Self, SourceProjectionError> {
        let mut bindings = bindings
            .into_iter()
            .filter(|binding| context.retains_materialization(&binding.materialization))
            .collect::<Vec<_>>();
        bindings.sort_by_key(|binding| {
            (
                binding.materialization.projection.depth,
                binding.generated.start,
            )
        });
        let copies = bindings
            .iter()
            .filter(|binding| binding.document.is_some())
            .collect::<Vec<_>>();
        for [first, second] in copies.array_windows() {
            if first.materialization.projection.depth == second.materialization.projection.depth
                && first.generated.end > second.generated.start
            {
                return Err(SourceProjectionError::PieceOverlap {
                    range: second.generated,
                });
            }
        }
        Ok(Self { context, bindings })
    }

    pub fn context(&self) -> &Arc<SourceCoordinateContext> {
        &self.context
    }

    pub fn matches_region(&self, binding: &GeneratedDebugSourceBinding, range: TextRange) -> bool {
        if !self.bindings.iter().any(|admitted| {
            admitted.generated == binding.generated
                && Arc::ptr_eq(&admitted.materialization, &binding.materialization)
        }) {
            return false;
        }
        let mut mapped = range;
        for level in (binding.materialization.projection.depth..self.context.projection.depth).rev()
        {
            let replacements = self.context.projection.level(level);
            mapped = TextRange::new(
                parent_offset(replacements, mapped.start, false) as usize,
                parent_offset(replacements, mapped.end, true) as usize,
            );
        }
        binding.generated.start <= mapped.start
            && (mapped.start < binding.generated.end
                || mapped.is_empty()
                    && mapped.start == binding.generated.end
                    && mapped.start as usize == binding.materialization.materialized_source().len())
    }

    pub fn range(&self, range: TextRange) -> Result<ProjectedSourceRange, SourceProjectionError> {
        if range.start > range.end || range.end as usize > self.context.materialized_source().len()
        {
            return Err(SourceProjectionError::InvalidRange {
                file: self.context.origin.source.id,
                revision: self.context.origin.source.revision,
                range,
            });
        }
        enum Part {
            Buffer(TextRange),
            Source(DiagnosticSourceSpan),
        }
        let mut parts = vec![Part::Buffer(range)];
        for depth in (0..=self.context.projection.depth).rev() {
            let stage_length = self.context.origin.source.source.len() as i64
                + self
                    .context
                    .projection
                    .replacements
                    .iter()
                    .filter(|replacement| replacement.expansion_depth < depth)
                    .map(|replacement| {
                        replacement.generated_range.len() as i64
                            - replacement.parent_range.len() as i64
                    })
                    .sum::<i64>();
            let replacements = if depth == 0 {
                &[][..]
            } else {
                self.context.projection.level(depth - 1)
            };
            let bindings = self
                .bindings
                .iter()
                .filter(|binding| {
                    binding.materialization.projection.depth == depth && binding.document.is_some()
                })
                .collect::<Vec<_>>();
            let mut next = Vec::new();
            for part in parts {
                let Part::Buffer(range) = part else {
                    next.push(part);
                    continue;
                };
                let mut cuts = vec![range.start, range.end];
                for bounds in replacements
                    .iter()
                    .map(|r| r.generated_range)
                    .chain(bindings.iter().map(|binding| binding.generated))
                {
                    if range.start < bounds.start && bounds.start < range.end {
                        cuts.push(bounds.start);
                    }
                    if range.start < bounds.end && bounds.end < range.end {
                        cuts.push(bounds.end);
                    }
                }
                cuts.sort_unstable();
                cuts.dedup();
                let segments = if range.is_empty() {
                    vec![range]
                } else {
                    cuts.array_windows()
                        .map(|&[start, end]| TextRange::new(start as usize, end as usize))
                        .collect()
                };
                for segment in segments {
                    let contains = |bounds: TextRange| {
                        bounds.start <= segment.start
                            && segment.end <= bounds.end
                            && (!segment.is_empty()
                                || segment.start < bounds.end
                                || i64::from(segment.start) == stage_length)
                    };
                    if let Some(binding) =
                        bindings.iter().find(|binding| contains(binding.generated))
                    {
                        let document = binding
                            .document
                            .as_ref()
                            .expect("selected binding has a document");
                        let start =
                            document.range().start + segment.start - binding.generated.start;
                        let end = document.range().start + segment.end - binding.generated.start;
                        next.push(Part::Source(
                            DiagnosticSourceSpan::new(
                                Arc::clone(document.source()),
                                TextRange::new(start as usize, end as usize),
                            )
                            .expect("validated generated copy preserves document bounds"),
                        ));
                    } else if let Some(replacement) =
                        replacements.iter().find(|r| contains(r.generated_range))
                    {
                        next.push(Part::Buffer(replacement.parent_range));
                    } else if depth > 0 {
                        next.push(Part::Buffer(TextRange::new(
                            parent_offset(replacements, segment.start, false) as usize,
                            parent_offset(replacements, segment.end, true) as usize,
                        )));
                    } else {
                        next.push(Part::Buffer(segment));
                    }
                }
            }
            parts = next;
        }
        let mut spans = Vec::new();
        for part in parts {
            match part {
                Part::Source(source) => spans.push(source),
                Part::Buffer(range) => {
                    let projected = self.context.admission_range(range)?;
                    spans.push(projected.primary);
                    spans.extend(projected.related);
                },
            }
        }
        let mut spans = spans.into_iter();
        Ok(ProjectedSourceRange {
            primary: spans
                .next()
                .expect("a validated debugger range always has a source"),
            related: spans.collect(),
        })
    }
}

impl RuntimeSourceSite {
    pub fn bind_source(
        source: Arc<SourceOriginSnapshot>,
        range: TextRange,
    ) -> Result<Self, SourceProjectionError> {
        validate_range(&source.source, range)?;
        Ok(Self { source, range })
    }
    pub fn from_span(span: &DiagnosticSourceSpan) -> Self {
        Self {
            source: Arc::clone(span.source()),
            range: span.range(),
        }
    }
    pub fn filename(&self) -> &str {
        &self.source.source.path
    }
    pub fn line_number(&self) -> u64 {
        u64::from(self.source.source.lines.position(self.range.start).line) + 1
    }
    pub fn anchor(&self) -> crate::SourceAnchor {
        crate::SourceAnchor {
            file: self.source.source.id,
            span: self.range,
        }
    }
    pub fn span(&self) -> DiagnosticSourceSpan {
        DiagnosticSourceSpan::new(Arc::clone(&self.source), self.range)
            .expect("runtime source site retains its validated range")
    }
}
