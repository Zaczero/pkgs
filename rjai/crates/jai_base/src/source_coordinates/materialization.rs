use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct AdmittedContent {
    pub(super) source: Arc<SourceFile>,
    pub(super) parents: Arc<[SourceFile]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AdmittedContentPiece {
    Copy {
        buffer: TextRange,
        source: Arc<SourceFile>,
        range: TextRange,
        parents: Arc<[SourceFile]>,
    },
    Anchor {
        buffer: TextRange,
        source: Arc<SourceFile>,
        range: TextRange,
        parents: Arc<[SourceFile]>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceAdmissionProjection {
    buffer: Arc<AdmittedContent>,
    projection: SourceRangeProjection<Arc<AdmittedContent>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AdmissionSourceSpan {
    source: Arc<AdmittedContent>,
    range: TextRange,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectedAdmissionRange {
    pub primary: AdmissionSourceSpan,
    pub related: Vec<AdmissionSourceSpan>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceCoordinateContext {
    pub(super) origin: Arc<SourceOriginSnapshot>,
    materialized: Arc<SourceOriginSnapshot>,
    pub(super) projection: SourceRangeProjection<Arc<SourceOriginSnapshot>>,
}

impl AdmittedContent {
    fn capture(
        source: Arc<SourceFile>,
        parents: &[SourceFile],
    ) -> Result<Arc<Self>, SourceProjectionError> {
        let by_file = parents
            .iter()
            .map(|file| (file.id, file))
            .collect::<BTreeMap<_, _>>();
        let mut retained = Vec::new();
        let mut seen = BTreeSet::from([source.id]);
        let mut child = source.as_ref();
        while let Some(origin) = child.origin.as_ref() {
            let parent =
                match &origin.parent {
                    SourceOriginParent::External(parent) => &parent.source,
                    SourceOriginParent::Local(file) => {
                        if !seen.insert(*file) {
                            break;
                        }
                        let parent = by_file.get(file).copied().ok_or(
                            SourceProjectionError::MissingParent {
                                source: child.id,
                                parent: *file,
                            },
                        )?;
                        retained.push(parent.clone());
                        parent
                    },
                };
            for range in std::iter::once(origin.call_site).chain(origin.definition_site) {
                if validate_range(parent, range).is_err() {
                    return Err(SourceProjectionError::InvalidOriginRange {
                        source: child.id,
                        parent: parent.id,
                        range,
                    });
                }
            }
            if matches!(&origin.parent, SourceOriginParent::External(_)) {
                break;
            }
            child = parent;
        }
        Ok(Arc::new(Self {
            source,
            parents: retained.into(),
        }))
    }
}

impl AdmissionSourceSpan {
    pub fn source(&self) -> &SourceFile {
        &self.source.source
    }
    pub fn parents(&self) -> &[SourceFile] {
        &self.source.parents
    }
    pub fn range(&self) -> TextRange {
        self.range
    }
}

impl SourceAdmissionProjection {
    pub fn identity(
        buffer: Arc<SourceFile>,
        parents: &[SourceFile],
    ) -> Result<Self, SourceProjectionError> {
        Ok(Self {
            buffer: AdmittedContent::capture(buffer, parents)?,
            projection: SourceRangeProjection {
                content: ContentProjection::Identity,
                depth: 0,
                replacements: Arc::from([]),
            },
        })
    }
    pub fn compose(
        buffer: Arc<SourceFile>,
        parents: &[SourceFile],
        offered: impl IntoIterator<Item = AdmittedContentPiece>,
    ) -> Result<Self, SourceProjectionError> {
        let buffer = AdmittedContent::capture(buffer, parents)?;
        let mut pieces = Vec::new();
        let mut sources = Vec::<Arc<AdmittedContent>>::new();
        let mut cursor = 0;
        for piece in offered {
            let (span, source, range, parents, anchor) = match piece {
                AdmittedContentPiece::Copy {
                    buffer,
                    source,
                    range,
                    parents,
                } => (buffer, source, range, parents, false),
                AdmittedContentPiece::Anchor {
                    buffer,
                    source,
                    range,
                    parents,
                } => (buffer, source, range, parents, true),
            };
            validate_range(&buffer.source, span)?;
            validate_range(&source, range)?;
            if span.start != cursor {
                return Err(if span.start < cursor {
                    SourceProjectionError::PieceOverlap { range: span }
                } else {
                    SourceProjectionError::PieceGap {
                        range: TextRange::new(cursor as usize, span.start as usize),
                    }
                });
            }
            if anchor {
                if range.start != 0
                    || range.end != 0
                    || &buffer.source.source[span.start as usize..span.end as usize] != b"\n"
                {
                    return Err(SourceProjectionError::InvalidSeparator { buffer: span });
                }
            } else {
                if span.len() != range.len() {
                    return Err(SourceProjectionError::CopyLengthMismatch {
                        buffer: span,
                        content: range,
                    });
                }
                if buffer.source.source[span.start as usize..span.end as usize]
                    != source.source[range.start as usize..range.end as usize]
                {
                    return Err(SourceProjectionError::CopyBytesMismatch {
                        buffer: span,
                        content: range,
                    });
                }
            }
            let captured = AdmittedContent::capture(source, &parents)?;
            let captured = sources
                .iter()
                .find(|old| ***old == *captured)
                .cloned()
                .unwrap_or_else(|| {
                    sources.push(Arc::clone(&captured));
                    captured
                });
            pieces.push(if anchor {
                ContentPiece::Anchor {
                    buffer: span,
                    source: captured,
                    range,
                }
            } else {
                ContentPiece::Copy {
                    buffer: span,
                    source: captured,
                    range,
                }
            });
            cursor = span.end;
        }
        if cursor as usize != buffer.source.source.len() || pieces.is_empty() {
            return Err(SourceProjectionError::PieceGap {
                range: TextRange::new(cursor as usize, buffer.source.source.len()),
            });
        }
        for (index, piece) in pieces.iter().enumerate() {
            if let ContentPiece::Anchor { buffer, source, .. } = piece
                && !matches!(pieces.get(index + 1), Some(ContentPiece::Copy { source: next, range, .. }) if next == source && range.start == 0)
            {
                return Err(SourceProjectionError::InvalidSeparator { buffer: *buffer });
            }
        }
        Ok(Self {
            buffer,
            projection: SourceRangeProjection {
                content: ContentProjection::Composed(pieces.into()),
                depth: 0,
                replacements: Arc::from([]),
            },
        })
    }
    pub fn buffer(&self) -> &Arc<SourceFile> {
        &self.buffer.source
    }
    pub fn buffer_parents(&self) -> &[SourceFile] {
        &self.buffer.parents
    }
    pub fn append(
        &self,
        buffer: Arc<SourceFile>,
        fragment: Arc<SourceFile>,
        parents: &[SourceFile],
    ) -> Result<Self, SourceProjectionError> {
        let mut pieces = match &self.projection.content {
            ContentProjection::Identity => vec![AdmittedContentPiece::Copy {
                buffer: TextRange::new(0, self.buffer.source.source.len()),
                source: Arc::clone(&self.buffer.source),
                range: TextRange::new(0, self.buffer.source.source.len()),
                parents: Arc::clone(&self.buffer.parents),
            }],
            ContentProjection::Composed(existing) => existing
                .iter()
                .map(|piece| match piece {
                    ContentPiece::Copy {
                        buffer,
                        source,
                        range,
                    } => AdmittedContentPiece::Copy {
                        buffer: *buffer,
                        source: Arc::clone(&source.source),
                        range: *range,
                        parents: Arc::clone(&source.parents),
                    },
                    ContentPiece::Anchor {
                        buffer,
                        source,
                        range,
                    } => AdmittedContentPiece::Anchor {
                        buffer: *buffer,
                        source: Arc::clone(&source.source),
                        range: *range,
                        parents: Arc::clone(&source.parents),
                    },
                })
                .collect(),
        };
        let start = self.buffer.source.source.len();
        let separator_end = start
            .checked_add(1)
            .ok_or(SourceProjectionError::OffsetOverflow)?;
        let end = separator_end
            .checked_add(fragment.source.len())
            .ok_or(SourceProjectionError::OffsetOverflow)?;
        if end > u32::MAX as usize {
            return Err(SourceProjectionError::OffsetOverflow);
        }
        pieces.push(AdmittedContentPiece::Anchor {
            buffer: TextRange::new(start, separator_end),
            source: Arc::clone(&fragment),
            range: TextRange::new(0, 0),
            parents: Arc::from(parents),
        });
        pieces.push(AdmittedContentPiece::Copy {
            buffer: TextRange::new(separator_end, end),
            range: TextRange::new(0, fragment.source.len()),
            source: fragment,
            parents: Arc::from(parents),
        });
        Self::compose(buffer, parents, pieces)
    }
    pub fn admission_range(
        &self,
        range: TextRange,
    ) -> Result<ProjectedAdmissionRange, SourceProjectionError> {
        validate_range(&self.buffer.source, range)?;
        let mut spans = self
            .projection
            .admission_range(&self.buffer, range)
            .into_iter()
            .map(|(source, range)| AdmissionSourceSpan { source, range });
        let primary = spans.next().ok_or(SourceProjectionError::InvalidRange {
            file: self.buffer.source.id,
            revision: self.buffer.source.revision,
            range,
        })?;
        Ok(ProjectedAdmissionRange {
            primary,
            related: spans.collect(),
        })
    }
    pub fn bind(
        &self,
        owner: impl Into<crate::SourceOwnerIdentity<UnitOwner>>,
    ) -> Result<SourceCoordinateContext, SourceProjectionError> {
        let owner = owner.into();
        if let crate::SourceOwnerIdentity::Instance(instance) = owner
            && instance.file != self.buffer.source.id
        {
            return Err(SourceProjectionError::WrongOwner {
                file: self.buffer.source.id,
                owner: instance,
            });
        }
        let bind = |source: &Arc<AdmittedContent>| {
            Arc::new(SourceOriginSnapshot::new(
                owner.map_instance(|instance| instance.instance_fingerprint),
                source.source.as_ref().clone(),
                &source.parents,
            ))
        };
        let origin = bind(&self.buffer);
        let content = match &self.projection.content {
            ContentProjection::Identity => ContentProjection::Identity,
            ContentProjection::Composed(pieces) => {
                let mut bound = Vec::<(Arc<AdmittedContent>, Arc<SourceOriginSnapshot>)>::new();
                let pieces = pieces
                    .iter()
                    .map(|piece| {
                        let source = match bound.iter().find(|(source, _)| source == piece.source())
                        {
                            Some((_, source)) => Arc::clone(source),
                            None => {
                                let snapshot = bind(piece.source());
                                bound.push((piece.source().clone(), Arc::clone(&snapshot)));
                                snapshot
                            },
                        };
                        match piece {
                            ContentPiece::Copy { buffer, range, .. } => ContentPiece::Copy {
                                buffer: *buffer,
                                range: *range,
                                source,
                            },
                            ContentPiece::Anchor { buffer, range, .. } => ContentPiece::Anchor {
                                buffer: *buffer,
                                range: *range,
                                source,
                            },
                        }
                    })
                    .collect::<Vec<_>>();
                ContentProjection::Composed(pieces.into())
            },
        };
        Ok(SourceCoordinateContext {
            materialized: Arc::clone(&origin),
            origin,
            projection: SourceRangeProjection {
                content,
                depth: 0,
                replacements: Arc::from([]),
            },
        })
    }
}

impl SourceCoordinateContext {
    /// Retain an immutable admitted source without textual replacements.
    pub fn identity(origin: Arc<SourceOriginSnapshot>) -> Self {
        Self {
            materialized: Arc::clone(&origin),
            origin,
            projection: SourceRangeProjection {
                content: ContentProjection::Identity,
                depth: 0,
                replacements: Arc::from([]),
            },
        }
    }

    pub fn origin(&self) -> &Arc<SourceOriginSnapshot> {
        &self.origin
    }
    pub fn materialized_source(&self) -> &Arc<[u8]> {
        &self.materialized.source.source
    }
    /// The origin authenticating semantic admission of this materialization.
    /// Unedited roots retain their authored origin; successors retain the
    /// snapshot issued with their validated materialization. Diagnostic ranges
    /// continue to project through the authored `origin`.
    pub fn admission_origin(&self) -> &Arc<SourceOriginSnapshot> {
        if self.projection.depth == 0 {
            &self.origin
        } else {
            &self.materialized
        }
    }
    pub fn matches_materialization(&self, source: &Arc<[u8]>) -> bool {
        Arc::ptr_eq(source, self.materialized_source())
            || source.as_ref() == self.materialized_source().as_ref()
    }
    pub fn materialization_at_depth(
        &self,
        source: Arc<[u8]>,
        depth: usize,
    ) -> Result<Self, SourceProjectionError> {
        if depth > self.projection.depth {
            return Err(SourceProjectionError::WrongBuffer {
                file: self.origin.source.id,
                revision: self.origin.source.revision,
            });
        }
        self.with_insertions(
            source,
            depth,
            self.projection
                .replacements
                .iter()
                .copied()
                .filter(|replacement| replacement.expansion_depth < depth),
        )
    }

    pub fn retains_materialization(&self, earlier: &Self) -> bool {
        if self.origin != earlier.origin
            || self.projection.content != earlier.projection.content
            || earlier.projection.depth > self.projection.depth
            || !self
                .projection
                .replacements
                .iter()
                .filter(|replacement| replacement.expansion_depth < earlier.projection.depth)
                .eq(earlier.projection.replacements.iter())
        {
            return false;
        }
        self.projection
            .unchanged_ranges(
                earlier.projection.depth,
                TextRange::new(0, self.materialized_source().len()),
            )
            .into_iter()
            .all(|(current, previous)| {
                let expected = earlier
                    .materialized_source()
                    .get(previous.start as usize..previous.end as usize);
                expected.is_some()
                    && expected
                        == self
                            .materialized_source()
                            .get(current.start as usize..current.end as usize)
            })
    }
    pub fn materialization_extension_from<'a>(
        &'a self,
        earlier: &'a Self,
    ) -> Option<SourceMaterializationExtension<'a>> {
        self.retains_materialization(earlier)
            .then_some(SourceMaterializationExtension {
                earlier,
                later: self,
            })
    }
    /// Extend this exact materialization with one replacement. Earlier
    /// replacements and their authored diagnostic projection remain retained.
    pub fn with_next_insertion(
        &self,
        materialized_source: Arc<[u8]>,
        parent: TextRange,
        generated: TextRange,
    ) -> Result<Self, SourceProjectionError> {
        let replacement = SourceRangeReplacement::new(
            self.origin.source.id,
            generated,
            self.origin.source.id,
            parent,
            self.projection.depth,
        );
        self.with_insertions(
            materialized_source,
            self.projection
                .depth
                .checked_add(1)
                .ok_or(SourceProjectionError::OffsetOverflow)?,
            self.projection
                .replacements
                .iter()
                .copied()
                .chain(std::iter::once(replacement)),
        )
    }

    pub fn with_insertions(
        &self,
        materialized_source: Arc<[u8]>,
        depth: usize,
        replacements: impl IntoIterator<Item = SourceRangeReplacement>,
    ) -> Result<Self, SourceProjectionError> {
        let mut replacements = replacements.into_iter().collect::<Vec<_>>();
        replacements.sort_by_key(|r| (r.expansion_depth, r.generated_range.start));
        let mut length = self.origin.source.source.len() as i64;
        for level in 0..depth {
            let mut shift = 0i64;
            let mut end = 0;
            for r in replacements.iter().filter(|r| r.expansion_depth == level) {
                if r.generated_file != self.origin.source.id
                    || r.parent_file != self.origin.source.id
                    || r.parent_range.start > r.parent_range.end
                    || r.parent_range.end as i64 > length
                    || r.parent_range.start < end
                    || r.generated_range.start > r.generated_range.end
                    || i64::from(r.generated_range.start) != i64::from(r.parent_range.start) + shift
                {
                    return Err(SourceProjectionError::WrongBuffer {
                        file: self.origin.source.id,
                        revision: self.origin.source.revision,
                    });
                }
                end = r.parent_range.end;
                shift += r.generated_range.len() as i64 - r.parent_range.len() as i64;
            }
            length = length
                .checked_add(shift)
                .ok_or(SourceProjectionError::OffsetOverflow)?;
            if length < 0 || length > i64::from(u32::MAX) {
                return Err(SourceProjectionError::OffsetOverflow);
            }
        }
        if replacements.iter().any(|r| r.expansion_depth >= depth)
            || length as usize != materialized_source.len()
        {
            return Err(SourceProjectionError::WrongBuffer {
                file: self.origin.source.id,
                revision: self.origin.source.revision,
            });
        }
        let projection = SourceRangeProjection {
            content: self.projection.content.clone(),
            depth,
            replacements: replacements.into(),
        };
        for (final_range, original) in
            projection.unchanged_ranges(0, TextRange::new(0, materialized_source.len()))
        {
            let expected = self
                .origin
                .source
                .source
                .get(original.start as usize..original.end as usize);
            let actual =
                materialized_source.get(final_range.start as usize..final_range.end as usize);
            if expected.is_none() || expected != actual {
                return Err(SourceProjectionError::WrongBuffer {
                    file: self.origin.source.id,
                    revision: self.origin.source.revision,
                });
            }
        }
        let materialized = if Arc::ptr_eq(&materialized_source, self.materialized_source()) {
            Arc::clone(&self.materialized)
        } else {
            Arc::new(SourceOriginSnapshot::new(
                self.origin.owner,
                SourceFile {
                    id: self.origin.source.id,
                    path: self.origin.source.path.clone(),
                    kind: self.origin.source.kind.clone(),
                    revision: self.origin.source.revision,
                    lines: crate::LineIndex::new(&materialized_source),
                    source: materialized_source,
                    origin: self.origin.source.origin.clone(),
                },
                &self.origin.parents,
            ))
        };
        Ok(Self {
            origin: Arc::clone(&self.origin),
            materialized,
            projection,
        })
    }
    pub fn admission_range(
        &self,
        range: TextRange,
    ) -> Result<ProjectedSourceRange, SourceProjectionError> {
        validate_range(&self.origin.source, range)?;
        let mut spans = self
            .projection
            .admission_range(&self.origin, range)
            .into_iter()
            .map(|(source, range)| {
                DiagnosticSourceSpan::new(Arc::clone(&source), range).map_err(|_| {
                    SourceProjectionError::InvalidRange {
                        file: source.source.id,
                        revision: source.source.revision,
                        range,
                    }
                })
            });
        let primary = spans.next().ok_or(SourceProjectionError::InvalidRange {
            file: self.origin.source.id,
            revision: self.origin.source.revision,
            range,
        })??;
        Ok(ProjectedSourceRange {
            primary,
            related: spans.collect::<Result<Vec<_>, _>>()?,
        })
    }
    pub fn materialized_range(
        &self,
        range: TextRange,
    ) -> Result<ProjectedSourceRange, SourceProjectionError> {
        if range.start > range.end || range.end as usize > self.materialized_source().len() {
            return Err(SourceProjectionError::InvalidRange {
                file: self.origin.source.id,
                revision: self.origin.source.revision,
                range,
            });
        }
        self.admission_range(self.projection.insertion_range(range))
    }

    /// Returns the source file and source-order path for a position in the
    /// current materialized buffer. Inserted text extends its parent's path
    /// with its offset within that insertion; diagnostics continue to use
    /// `materialized_range`.
    pub fn ordering_path(
        &self,
        range: TextRange,
    ) -> Result<(FileId, Vec<u32>), SourceProjectionError> {
        if range.start > range.end || range.end as usize > self.materialized_source().len() {
            return Err(SourceProjectionError::InvalidRange {
                file: self.origin.source.id,
                revision: self.origin.source.revision,
                range,
            });
        }
        let (source, path) = self.projection.ordering_path(&self.origin, range.start);
        Ok((source.source.id, path))
    }
}
