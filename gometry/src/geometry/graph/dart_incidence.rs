//! Packed outgoing dart rows for an admitted paired-span drawing.

use crate::error::{ResourceError, Result};
use crate::geometry::GeometryErrorKind;

/// Owned outgoing rows, including empty rows for isolated nodes. Filled in
/// paired span order; a geometric rotation may reorder darts within each row.
#[derive(Debug)]
pub(in crate::geometry) struct DartIncidence<Dart = u32> {
    starts: Vec<u32>,
    darts: Vec<Dart>,
}

impl DartIncidence<u32> {
    /// Transpose paired span endpoints into node rows. Each endpoint names an
    /// admitted node; the same forward endpoints must be returned on both passes.
    /// An unrepresentable row or dart extent is reported before allocation.
    #[expect(
        clippy::indexing_slicing,
        reason = "node endpoints belong to this drawing; reverse placement consumes exactly the counted darts in each row"
    )]
    pub(in crate::geometry) fn from_spans<T>(
        nodes: usize,
        spans: &[T],
        endpoints: impl Fn(&T) -> [u32; 2],
    ) -> Result<Self> {
        let extent = nodes.checked_add(1).ok_or(ResourceError::SizeOverflow)?;
        let dart_count = spans
            .len()
            .checked_mul(2)
            .and_then(|count| u32::try_from(count).ok())
            .ok_or(ResourceError::SizeOverflow)?;
        let mut starts = vec![0_u32; extent];
        let (sentinel, ends) = starts.split_last_mut().expect("initial row sentinel");
        for span in spans {
            for node in endpoints(span) {
                let count = &mut ends[node as usize];
                *count = count.wrapping_add(1);
            }
        }
        let mut end = 0_u32;
        for count in ends {
            end = end.wrapping_add(*count);
            *count = end;
        }
        debug_assert_eq!(end, dart_count);
        *sentinel = end;
        let reverse = spans.iter().enumerate().rev().flat_map(|(span, item)| {
            let [from, to] = endpoints(item);
            let forward = (span as u32).wrapping_mul(2);
            [(to, forward ^ 1), (from, forward)]
        });
        Ok(Self::scatter(starts, dart_count, reverse, 0))
    }

    /// The outgoing darts of one admitted node in this drawing.
    pub(in crate::geometry) fn outgoing(&self, node: u32) -> &[u32] {
        self.row(node as usize)
    }
}

impl<Dart: Copy> DartIncidence<Dart> {
    /// Fill an already-counted rotation without recounting its departures.
    /// The reverse stream visits each issued dart once and must match the
    /// per-node degrees in the same admitted node namespace.
    pub(in crate::geometry) fn from_degrees<I: IntoIterator<Item = (u32, Dart)>>(
        degree: &[usize],
        dart_count: u32,
        reverse: I,
        placeholder: Dart,
    ) -> Result<Self> {
        let extent = degree
            .len()
            .checked_add(1)
            .ok_or(ResourceError::SizeOverflow)?;
        let mut starts = Vec::with_capacity(extent);
        let mut total = 0_usize;
        for &count in degree {
            total = total
                .checked_add(count)
                .ok_or(ResourceError::SizeOverflow)?;
            starts.push(u32::try_from(total).map_err(|_| ResourceError::SizeOverflow)?);
        }
        if total != dart_count as usize {
            return Err(GeometryErrorKind::Invalid(
                "outgoing degrees do not match the dart total".into(),
            )
            .into());
        }
        starts.push(dart_count);
        Ok(Self::scatter(starts, dart_count, reverse, placeholder))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "reverse placement consumes exactly the counted, admitted departures in each row"
    )]
    fn scatter<I: IntoIterator<Item = (u32, Dart)>>(
        mut starts: Vec<u32>,
        dart_count: u32,
        reverse: I,
        placeholder: Dart,
    ) -> Self {
        let (_, ends) = starts.split_last_mut().expect("initial row sentinel");

        // Exclusive ends double as reverse cursors. Once every dart is
        // placed the cursors are the row starts; the sentinel is unchanged.
        let mut darts = vec![placeholder; dart_count as usize];
        for (node, dart) in reverse {
            let cursor = &mut ends[node as usize];
            *cursor = cursor.wrapping_sub(1);
            darts[*cursor as usize] = dart;
        }
        Self { starts, darts }
    }

    /// Number of node rows in this drawing, even if it has no darts.
    pub(in crate::geometry) const fn node_count(&self) -> usize {
        self.starts.len().wrapping_sub(1)
    }

    /// The outgoing darts of one admitted node in this drawing.
    pub(in crate::geometry) fn row(&self, node: usize) -> &[Dart] {
        self.get_row(node).expect("admitted dart incidence node")
    }

    /// Borrow a row, including an empty row, or report an unknown node.
    pub(in crate::geometry) fn get_row(&self, node: usize) -> Option<&[Dart]> {
        let &bounds = self.starts.array_windows::<2>().nth(node)?;
        Some(self.between(bounds))
    }

    /// Iterate the outgoing rows in issuing node order.
    pub(in crate::geometry) fn rows(&self) -> impl ExactSizeIterator<Item = &[Dart]> + '_ {
        self.starts
            .array_windows::<2>()
            .map(|&bounds| self.between(bounds))
    }

    /// Borrow one test row for changing its cyclic order without changing membership.
    #[cfg(test)]
    pub(in crate::geometry) fn row_mut(&mut self, node: usize) -> &mut [Dart] {
        let &[start, end] = self
            .starts
            .array_windows::<2>()
            .nth(node)
            .expect("admitted dart incidence node");
        self.darts
            .get_mut(start as usize..end as usize)
            .expect("admitted dart row")
    }

    /// Reorder departures within each row without moving its bounds.
    pub(in crate::geometry) fn try_for_each_row_mut<F: FnMut(&mut [Dart]) -> Result<()>>(
        &mut self,
        mut visit: F,
    ) -> Result<()> {
        let mut tail = self.darts.as_mut_slice();
        for &[start, end] in self.starts.array_windows::<2>() {
            let (row, rest) = tail.split_at_mut(end.wrapping_sub(start) as usize);
            visit(row)?;
            tail = rest;
        }
        Ok(())
    }

    /// Detect isolated nodes without resolving their departure slices.
    pub(in crate::geometry) fn isolation(&self) -> impl ExactSizeIterator<Item = bool> + '_ {
        self.starts
            .array_windows::<2>()
            .map(|[start, end]| start == end)
    }

    /// Bytes reserved for this row bank, excluding dart-owned allocations.
    pub(in crate::geometry) const fn buffer_bytes(&self) -> usize {
        self.starts
            .capacity()
            .wrapping_mul(size_of::<u32>())
            .wrapping_add(self.darts.capacity().wrapping_mul(size_of::<Dart>()))
    }

    #[expect(
        clippy::indexing_slicing,
        reason = "admitted node rows address the exact dart bank produced by placement"
    )]
    fn between(&self, [begin, end]: [u32; 2]) -> &[Dart] {
        &self.darts[begin as usize..end as usize]
    }
}

impl crate::HeapSize for DartIncidence {
    fn heap_bytes(&self) -> usize {
        self.starts
            .heap_bytes()
            .saturating_add(self.darts.heap_bytes())
    }
}

#[cfg(test)]
mod tests {
    use super::DartIncidence;

    #[test]
    fn rows_keep_isolated_nodes_and_both_directions_of_a_loop() {
        let spans = [[2, 1], [2, 2], [4, 1]];
        let incidence = DartIncidence::from_spans(6, &spans, |&nodes| nodes).unwrap();
        assert_eq!(incidence.node_count(), 6);
        assert!(incidence.outgoing(0).is_empty());
        assert_eq!(incidence.outgoing(1), [1, 5]);
        assert_eq!(incidence.outgoing(2), [0, 2, 3]);
        assert!(incidence.outgoing(3).is_empty());
        assert_eq!(incidence.outgoing(4), [4]);
        assert!(incidence.outgoing(5).is_empty());

        let reverse = [(1, 5), (4, 4), (2, 3), (2, 2), (1, 1), (2, 0)];
        let mut counted = DartIncidence::from_degrees(&[0, 2, 3, 0, 1, 0], 6, reverse, 0).unwrap();
        assert!(counted.rows().eq(incidence.rows()));
        assert!(counted.get_row(6).is_none());
        counted
            .try_for_each_row_mut(|row| {
                row.reverse();
                Ok(())
            })
            .unwrap();
        let expected: [&[u32]; 6] = [&[], &[5, 1], &[3, 2, 0], &[], &[4], &[]];
        assert!(counted.rows().eq(expected));
    }
}
