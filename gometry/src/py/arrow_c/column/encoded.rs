//! Select encoded Arrow rows without flattening their payloads. Parent ranges
//! become physical child ranges; shared descendants are visited only once.

use std::ops::Range;

use arrow_array::{Array as _, BinaryViewArray, StringViewArray};
use arrow_buffer::{ArrowNativeType, Buffer, NullBuffer};
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_schema::{ArrowError, DataType, UnionMode};

type Result<T> = std::result::Result<T, ArrowError>;
type Spans = [Range<usize>];

pub(super) fn source_local(data: &ArrayData) -> bool {
    matches!(
        data.data_type(),
        DataType::Dictionary(..)
            | DataType::RunEndEncoded(..)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
    ) || data.child_data().iter().any(source_local)
}

pub(super) fn finish(builder: MutableArrayData<'_>, detach: bool) -> Result<ArrayData> {
    let data = builder.freeze();
    data.validate_full()?;
    if detach {
        compact_views(data)
    } else {
        Ok(data)
    }
}

/// The Arrow builder copies selected view descriptors but retains the entire
/// byte payload. Only explicit detachment needs to compact it.
fn compact_views(data: ArrayData) -> Result<ArrayData> {
    if data.data_type() == &DataType::Utf8View {
        return Ok(StringViewArray::from(data).gc().into_data());
    }
    if data.data_type() == &DataType::BinaryView {
        return Ok(BinaryViewArray::from(data).gc().into_data());
    }
    if data.child_data().is_empty() {
        return Ok(data);
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(compact_views)
        .collect::<Result<_>>()?;
    data.into_builder().child_data(children).build()
}

fn positions(spans: &Spans) -> impl Iterator<Item = usize> {
    spans.iter().cloned().flatten()
}

fn append(spans: &mut Vec<Range<usize>>, rows: Range<usize>) {
    if rows.is_empty() {
        return;
    }
    if let Some(previous) = spans.last_mut()
        && previous.end == rows.start
    {
        previous.end = rows.end;
    } else {
        spans.push(rows);
    }
}

fn narrow<T: ArrowNativeType>(index: usize) -> Result<T> {
    T::from_usize(index).ok_or(ArrowError::OffsetOverflowError(index))
}

#[expect(
    clippy::indexing_slicing,
    clippy::wildcard_enum_match_arm,
    reason = "admitted schemas fix every child count and offset; unencoded values use the Arrow builder"
)]
pub(super) fn gather(data: &ArrayData, spans: &Spans, detach: bool) -> Result<ArrayData> {
    let len = spans.iter().try_fold(0_usize, |n, rows| {
        n.checked_add(rows.len())
            .ok_or(ArrowError::OffsetOverflowError(usize::MAX))
    })?;
    let dtype = data.data_type();
    if !source_local(data) {
        // Empty lists or an unchosen union arm can still have dictionary
        // descendants. Only discard payloads of ordinary empty children.
        if len == 0 {
            return Ok(ArrayData::new_empty(dtype));
        }
        let mut builder = MutableArrayData::try_new(vec![data], false, len)?;
        for rows in spans {
            builder.try_extend(0, rows.start, rows.end)?;
        }
        return finish(builder, detach);
    }
    let children = data.child_data();
    if let DataType::Dictionary(key, _) = dtype {
        // Gather only codes. A label can be null even when its index is
        // valid; a source can also contain labels beyond the key range.
        let keys = ArrayData::builder(key.as_ref().clone())
            .len(data.len())
            .offset(data.offset())
            .nulls(data.nulls().cloned())
            .buffers(data.buffers().to_vec())
            .build()?;
        return gather(&keys, spans, false)?
            .into_builder()
            .data_type(dtype.clone())
            .child_data(children.to_vec())
            .build();
    }
    let mut result = ArrayData::builder(dtype.clone()).len(len);
    if let Some(mask) = data.nulls() {
        result = result.nulls(Some(
            positions(spans)
                .map(|row| mask.is_valid(row))
                .collect::<NullBuffer>(),
        ));
    }
    match dtype {
        DataType::RunEndEncoded(..) => {
            let [runs, payload] = children else {
                unreachable!("admitted run ends and values")
            };
            let (ends, values) = match runs.data_type() {
                DataType::Int16 => select_runs::<i16>(data, spans)?,
                DataType::Int32 => select_runs::<i32>(data, spans)?,
                DataType::Int64 => select_runs::<i64>(data, spans)?,
                _ => unreachable!("admitted run end width"),
            };
            result
                .child_data(vec![ends, gather(payload, &values, detach)?])
                .build()
        },
        DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::Map(..) => {
            let (buffers, values) =
                if matches!(dtype, DataType::LargeList(_) | DataType::LargeListView(_)) {
                    list_ranges::<i64>(data, spans)?
                } else {
                    list_ranges::<i32>(data, spans)?
                };
            result
                .buffers(buffers)
                .child_data(vec![gather(&children[0], &values, detach)?])
                .build()
        },
        DataType::Struct(_)
        | DataType::FixedSizeList(..)
        | DataType::Union(_, UnionMode::Sparse) => {
            let width = if let DataType::FixedSizeList(_, width) = dtype {
                usize::try_from(*width).expect("admitted list width")
            } else {
                1
            };
            if matches!(dtype, DataType::Union(..)) {
                let ids = data.buffer::<i8>(0);
                result = result.add_buffer(Buffer::from_iter(positions(spans).map(|i| ids[i])));
            }
            let index = |i: usize| data.offset().saturating_add(i).saturating_mul(width);
            let rows = spans
                .iter()
                .map(|r| index(r.start)..index(r.end))
                .collect::<Vec<_>>();
            result
                .child_data(
                    children
                        .iter()
                        .map(|child| gather(child, &rows, detach))
                        .collect::<Result<_>>()?,
                )
                .build()
        },
        DataType::Union(fields, UnionMode::Dense) => {
            let ids = data.buffer::<i8>(0);
            let offsets = data.buffer::<i32>(1);
            let mut selected = vec![Vec::new(); children.len()];
            let mut locations = Vec::with_capacity(len);
            let mut counts = vec![0_usize; children.len()];
            // Dense offsets within each child must increase in logical order.
            for i in positions(spans) {
                let index = fields
                    .iter()
                    .position(|(id, _)| id == ids[i])
                    .ok_or_else(|| {
                        ArrowError::InvalidArgumentError("unknown Arrow union field".into())
                    })?;
                let start = offsets[i].as_usize();
                locations.push(narrow::<i32>(counts[index])?);
                counts[index] = counts[index].saturating_add(1);
                append(&mut selected[index], start..start.saturating_add(1));
            }
            let columns = children
                .iter()
                .zip(selected)
                .map(|(child, ranges)| gather(child, &ranges, detach))
                .collect::<Result<_>>()?;
            result
                .buffers(vec![
                    Buffer::from_iter(positions(spans).map(|i| ids[i])),
                    Buffer::from_vec(locations),
                ])
                .child_data(columns)
                .build()
        },
        _ => unreachable!("only containers have encoded descendants"),
    }
}

/// A physical source run can represent billions of rows. Seek to each span
/// once, and gather only the value of each run that it actually intersects.
#[expect(
    clippy::indexing_slicing,
    reason = "admitted run ends are strictly increasing and cover the selected spans"
)]
fn select_runs<T: ArrowNativeType>(
    data: &ArrayData,
    spans: &Spans,
) -> Result<(ArrayData, Vec<Range<usize>>)> {
    let runs = &data.child_data()[0];
    let ends = &runs.buffer::<T>(0)[..runs.len()];
    let mut output = Vec::new();
    let mut values = Vec::new();
    let mut previous = None;
    let mut total = 0_usize;
    for span in spans {
        let mut start = data.offset().saturating_add(span.start);
        let end = data.offset().saturating_add(span.end);
        let mut index = ends.partition_point(|value| value.as_usize() <= start);
        while start < end {
            let limit = end.min(ends[index].as_usize());
            total = total.saturating_add(limit.saturating_sub(start));
            let position = T::from_usize(total).ok_or(ArrowError::RunEndIndexOverflowError)?;
            if previous == Some(index) {
                *output.last_mut().expect("previous run") = position;
            } else {
                append(&mut values, index..index.saturating_add(1));
                output.push(position);
                previous = Some(index);
            }
            index = index.saturating_add(1);
            start = limit;
        }
    }
    let selected = ArrayData::builder(runs.data_type().clone())
        .len(output.len())
        .add_buffer(Buffer::from_vec(output))
        .build()?;
    Ok((selected, values))
}

#[expect(
    clippy::indexing_slicing,
    reason = "admitted list ranges cover every selected row and terminal offset"
)]
fn list_ranges<T: ArrowNativeType>(
    data: &ArrayData,
    spans: &Spans,
) -> Result<(Vec<Buffer>, Vec<Range<usize>>)> {
    let starts = data.buffer::<T>(0);
    let mut offsets = Vec::new();
    if matches!(
        data.data_type(),
        DataType::ListView(_) | DataType::LargeListView(_)
    ) {
        let sizes = data.buffer::<T>(1);
        let mut lengths = Vec::new();
        let mut refs = Vec::new();
        for (row, i) in positions(spans).enumerate() {
            let start = starts[i].as_usize();
            let size = if data.is_null(i) {
                0
            } else {
                sizes[i].as_usize()
            };
            offsets.push(T::default());
            lengths.push(narrow::<T>(size)?);
            if size != 0 {
                refs.push((row, start..start.saturating_add(size)));
            }
        }
        let ranges = shared_ranges(refs, &mut offsets)?;
        return Ok((
            vec![Buffer::from_vec(offsets), Buffer::from_vec(lengths)],
            ranges,
        ));
    }
    let mut values = Vec::new();
    let mut len = 0_usize;
    offsets.push(T::default());
    for i in positions(spans) {
        if data.is_valid(i) {
            let span = starts[i].as_usize()..starts[i.saturating_add(1)].as_usize();
            len = len.saturating_add(span.len());
            append(&mut values, span);
        }
        offsets.push(narrow::<T>(len)?);
    }
    Ok((vec![Buffer::from_vec(offsets)], values))
}

/// Merge overlapping references in physical order. Write their rebased starts
/// back in logical order. Copying each interval separately can overflow a
/// nested run-end type even when just one parent row was selected.
fn shared_ranges<T: ArrowNativeType>(
    mut refs: Vec<(usize, Range<usize>)>,
    offsets: &mut [T],
) -> Result<Vec<Range<usize>>> {
    refs.sort_unstable_by_key(|(_, r)| r.start);
    let mut ranges: Vec<Range<usize>> = Vec::new();
    let mut packed = 0_usize;
    for (row, span) in refs {
        let start = if let Some(prev) = ranges.last_mut()
            && span.start <= prev.end
        {
            let start = packed.saturating_sub(prev.end.saturating_sub(span.start));
            packed = packed.saturating_add(span.end.saturating_sub(prev.end));
            prev.end = prev.end.max(span.end);
            start
        } else {
            let start = packed;
            packed = packed.saturating_add(span.len());
            ranges.push(span);
            start
        };
        *offsets.get_mut(row).expect("selected descriptor") = narrow(start)?;
    }
    Ok(ranges)
}
