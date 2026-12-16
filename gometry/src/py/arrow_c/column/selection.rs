//! Logical Arrow row order for export and detachment. Keep codes local to
//! their dictionary, even when it is a leaf of a nested column.

use std::ops::Range;

use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::{ArrowError, DataType, UnionMode};

use super::{OwnedArrowColumn, encoded};
use crate::collections::HashMap;
use crate::geometry::storage::RowSelectionRef;

type Result<T> = std::result::Result<T, ArrowError>;

/// Source array, logical start and length for a PyArrow chunk.
pub(super) type ChunkSlice = (usize, usize, usize);

struct Run {
    chunk: usize,
    rows: Range<usize>,
}

impl OwnedArrowColumn {
    pub(super) fn export_chunks(
        &self,
        slices: Option<&mut Vec<ChunkSlice>>,
    ) -> Result<Vec<ArrayData>> {
        self.selected_chunks(false, slices)
    }

    pub(super) fn detached_chunks(&self) -> Result<Vec<ArrayData>> {
        self.selected_chunks(true, None)
    }

    fn runs(&self) -> Vec<Run> {
        let mut runs: Vec<Run> = Vec::new();
        let selection = self.selection.as_deref();
        if let RowSelectionRef::Gather(rows) = selection {
            for &physical in rows {
                let (chunk, index) = self.chunk_index(physical);
                if let Some(last) = runs.last_mut()
                    && last.chunk == chunk
                    && last.rows.end == index
                {
                    last.rows.end = index.saturating_add(1);
                } else {
                    runs.push(Run {
                        chunk,
                        rows: index..index.saturating_add(1),
                    });
                }
            }
        } else {
            let start = selection.physical(0);
            let end = start.saturating_add(self.__len__());
            let mut base = 0;
            for (chunk, &limit) in self.ends.iter().enumerate() {
                if base >= end {
                    break;
                }
                let rows = start.saturating_sub(base)..end.min(limit).saturating_sub(base);
                if !rows.is_empty() {
                    runs.push(Run { chunk, rows });
                }
                base = limit;
            }
        }
        runs
    }

    fn selected_chunks(
        &self,
        detach: bool,
        slices: Option<&mut Vec<ChunkSlice>>,
    ) -> Result<Vec<ArrayData>> {
        let runs = self.runs();
        let first = self.chunks.first().expect("Arrow column has a schema");
        if runs.is_empty() {
            // An empty input can carry a dictionary. It already owns its
            // labels; do not retain backing rows of an empty selection.
            if first.is_empty() && self.physical_len() == 0 {
                return Ok(vec![first.clone()]);
            }
            return Ok(vec![ArrayData::new_empty(first.data_type())]);
        }
        let mut output = Vec::new();
        // A window needs no index array or kernel. Ordinary gathers can
        // pack all sources together. Encoded children have local address
        // spaces: never unify dictionaries or expand shared child ranges.
        let gather = matches!(self.selection.as_deref(), RowSelectionRef::Gather(_));
        if gather && !encoded::source_local(first) {
            pack(&runs, &mut output, &|rows| self.pack_ordinary(rows, detach))?;
        } else {
            // Only nonmonotone gathers can revisit a source. PyArrow can
            // import it once and slice locally instead of one transfer per
            // visit. A reversed column still visits each source just once.
            let order = || runs.iter().map(|run| run.chunk);
            let mut slices = slices.filter(|_| {
                gather
                    && self.chunks.len() > 1
                    && !order().is_sorted()
                    && !order().rev().is_sorted()
            });
            let mut sources = HashMap::default();
            for group in runs.chunk_by(|a, b| a.chunk == b.chunk) {
                let run = group.first().expect("nonempty chunk run");
                let data = self.chunks.get(run.chunk).expect("admitted Arrow chunk");
                if !detach && group.len() == 1 && can_slice(data, run.rows.start) {
                    if let Some(plan) = &mut slices {
                        let source = sources.entry(run.chunk).or_insert_with(|| {
                            let index = output.len();
                            output.push(data.clone());
                            index
                        });
                        plan.push((*source, run.rows.start, run.rows.len()));
                    } else {
                        output.push(data.slice(run.rows.start, run.rows.len()));
                    }
                } else {
                    let spans = group.iter().map(|run| run.rows.clone()).collect::<Vec<_>>();
                    let start = output.len();
                    pack(&spans, &mut output, &|rows| {
                        encoded::gather(data, rows, detach)
                    })?;
                    if let Some(plan) = &mut slices {
                        // Offset overflow can split a packed group.
                        plan.extend(
                            output
                                .iter()
                                .enumerate()
                                .skip(start)
                                .map(|(i, data)| (i, 0, data.len())),
                        );
                    }
                }
            }
        }
        Ok(output)
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "run indices are admitted against the source chunks"
    )]
    fn pack_ordinary(&self, runs: &[Run], detach: bool) -> Result<ArrayData> {
        let len = runs.iter().map(|run| run.rows.len()).sum();
        let mut lookup = vec![None; self.chunks.len()];
        let mut inputs = Vec::new();
        for run in runs {
            if lookup[run.chunk].is_none() {
                lookup[run.chunk] = Some(inputs.len());
                inputs.push(&self.chunks[run.chunk]);
            }
        }
        let mut builder = MutableArrayData::try_new(inputs, false, len)?;
        for run in runs {
            let input = lookup[run.chunk].expect("selected Arrow chunk");
            builder.try_extend(input, run.rows.start, run.rows.end)?;
        }
        encoded::finish(builder, detach)
    }
}

/// Valid source ranges need not fit *together* in the destination offset
/// or run-end width. Arrow's list and byte builders report offset overflow
/// as InvalidArgumentError. Keep the type and split at a range boundary;
/// any failure on a single range must propagate.
fn pack<T>(
    spans: &[T],
    output: &mut Vec<ArrayData>,
    gather: &impl Fn(&[T]) -> Result<ArrayData>,
) -> Result<()> {
    match gather(spans) {
        Err(
            ArrowError::RunEndIndexOverflowError
            | ArrowError::OffsetOverflowError(_)
            | ArrowError::InvalidArgumentError(_),
        ) if spans.len() > 1 => {
            let (left, right) = spans.split_at(spans.len() / 2);
            pack(left, output, gather)?;
            pack(right, output, gather)
        },
        result => {
            output.push(result?);
            Ok(())
        },
    }
}

/// PyArrow 24 applies nonzero sparse-union offsets twice, even inside
/// structs. Pack those windows, including one-element scalar views.
pub(super) fn can_slice(data: &ArrayData, start: usize) -> bool {
    start == 0 || !has_sparse_union(data)
}

fn has_sparse_union(data: &ArrayData) -> bool {
    matches!(data.data_type(), DataType::Union(_, UnionMode::Sparse))
        || data.child_data().iter().any(has_sparse_union)
}
