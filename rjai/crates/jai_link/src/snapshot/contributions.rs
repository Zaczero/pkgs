use super::*;

pub(super) fn validate_records(
    mut records: Vec<Record>,
    expected: &[Requirement],
) -> Result<(), SnapshotPublicationError> {
    records.sort_by(|left, right| {
        compare_locations(left.payload, right.payload).then_with(|| {
            left.descriptor
                .fragment_index()
                .cmp(&right.descriptor.fragment_index())
        })
    });

    let mut contributions = Vec::new();
    let mut start = 0usize;
    while start < records.len() {
        let mut end = start + 1;
        while end < records.len() && records[end].payload == records[start].payload {
            end += 1;
        }
        let group = &records[start..end];
        let requirement = *group[0].descriptor.requirement();
        if group.len() != requirement.fragment_count as usize {
            return Err(SnapshotPublicationError::FragmentSet(requirement));
        }
        for record in group {
            if record.descriptor.requirement() != &requirement {
                return Err(SnapshotPublicationError::FragmentSet(requirement));
            }
            if record
                .payload
                .overlaps(
                    requirement.physical_bytes,
                    record.bitmap,
                    record.descriptor.retirement_bytes(),
                )
                .map_err(SnapshotPublicationError::Format)?
                || record
                    .payload
                    .overlaps(
                        requirement.physical_bytes,
                        record.note,
                        record.descriptor.note_bytes(),
                    )
                    .map_err(SnapshotPublicationError::Format)?
                || record
                    .bitmap
                    .overlaps(
                        record.descriptor.retirement_bytes(),
                        record.note,
                        record.descriptor.note_bytes(),
                    )
                    .map_err(SnapshotPublicationError::Format)?
            {
                return Err(SnapshotPublicationError::FragmentSet(requirement));
            }
        }
        for left in 0..group.len() {
            let left_record = &group[left];
            for right_record in &group[left + 1..] {
                if left_record.descriptor.fragment_index()
                    == right_record.descriptor.fragment_index()
                    || format::row_streams_overlap(
                        left_record.merge_rows.iter().copied().map(Ok),
                        right_record.merge_rows.iter().copied().map(Ok),
                    )
                    .map_err(SnapshotPublicationError::Format)?
                    || left_record
                        .bitmap
                        .overlaps(
                            left_record.descriptor.retirement_bytes(),
                            right_record.bitmap,
                            right_record.descriptor.retirement_bytes(),
                        )
                        .map_err(SnapshotPublicationError::Format)?
                {
                    return Err(SnapshotPublicationError::FragmentSet(requirement));
                }
            }
        }
        for (index, record) in group.iter().enumerate() {
            if usize::try_from(record.descriptor.fragment_index()).ok() != Some(index) {
                return Err(SnapshotPublicationError::FragmentSet(requirement));
            }
        }
        contributions.push(Contribution {
            requirement,
            payload: group[0].payload,
            records: start..end,
        });
        start = end;
    }

    for left_index in 0..contributions.len() {
        let left = &contributions[left_index];
        for right in &contributions[left_index + 1..] {
            if left
                .payload
                .overlaps(
                    left.requirement.physical_bytes,
                    right.payload,
                    right.requirement.physical_bytes,
                )
                .map_err(SnapshotPublicationError::Format)?
            {
                return Err(SnapshotPublicationError::DuplicateBacking(left.requirement));
            }
            for left_index in left.records.clone() {
                let left_record = &records[left_index];
                for right_index in right.records.clone() {
                    let right_record = &records[right_index];
                    let left_bitmap_bytes = left_record.descriptor.retirement_bytes();
                    let right_bitmap_bytes = right_record.descriptor.retirement_bytes();
                    if left_record
                        .bitmap
                        .overlaps(left_bitmap_bytes, right_record.bitmap, right_bitmap_bytes)
                        .map_err(SnapshotPublicationError::Format)?
                        || left_record
                            .bitmap
                            .overlaps(
                                left_bitmap_bytes,
                                right.payload,
                                right.requirement.physical_bytes,
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || right_record
                            .bitmap
                            .overlaps(
                                right_bitmap_bytes,
                                left.payload,
                                left.requirement.physical_bytes,
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || left_record
                            .bitmap
                            .overlaps(
                                left_bitmap_bytes,
                                right_record.note,
                                right_record.descriptor.note_bytes(),
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || right_record
                            .bitmap
                            .overlaps(
                                right_bitmap_bytes,
                                left_record.note,
                                left_record.descriptor.note_bytes(),
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || left_record
                            .note
                            .overlaps(
                                left_record.descriptor.note_bytes(),
                                right_record.note,
                                right_record.descriptor.note_bytes(),
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || left_record
                            .note
                            .overlaps(
                                left_record.descriptor.note_bytes(),
                                right.payload,
                                right.requirement.physical_bytes,
                            )
                            .map_err(SnapshotPublicationError::Format)?
                        || right_record
                            .note
                            .overlaps(
                                right_record.descriptor.note_bytes(),
                                left.payload,
                                left.requirement.physical_bytes,
                            )
                            .map_err(SnapshotPublicationError::Format)?
                    {
                        return Err(SnapshotPublicationError::FragmentSet(left.requirement));
                    }
                }
            }
        }
    }

    let mut matched = vec![false; contributions.len()];
    for expected_requirement in expected {
        let Some(index) = contributions
            .iter()
            .enumerate()
            .find_map(|(index, contribution)| {
                (!matched[index] && contribution.requirement == *expected_requirement)
                    .then_some(index)
            })
        else {
            return Err(SnapshotPublicationError::MissingContribution(
                *expected_requirement,
            ));
        };
        matched[index] = true;
    }
    for (contribution, matched) in contributions.iter().zip(matched) {
        if !matched {
            return Err(SnapshotPublicationError::UnexpectedContribution(
                contribution.requirement,
            ));
        }
    }
    Ok(())
}
