//! Borrowed, longitude-ordered ring words and their exact common refinement.
//!
//! The words retain original ring and edge identities. Order certification and
//! host lookup choose which edge data to retain without copying coordinates.

use std::cmp::Ordering;

use super::super::super::{
    ExactChartPiece, ExactChartPoint, ExactGeographicChartInventory, ExactRational, SourceEdgeId,
    SourceEdgeKind,
};
use crate::error::Result;
use crate::geometry::segments::ordering;
use crate::work::Work;

impl ExactGeographicChartInventory {
    /// Interpolate the exact height on a nonvertical signed ring piece.
    pub(in crate::geometry::topology::exact::derived) fn paired_height_at<W: Work>(
        [a, b]: [&ExactChartPoint; 2],
        x: &ExactRational,
        work: &mut W,
    ) -> Result<ExactRational> {
        let t = x
            .try_subtract_with_work(&a.x, work)?
            .try_quotient_with_work(&b.x.try_subtract_with_work(&a.x, work)?, work)?;
        a.y.try_add_with_work(
            &b.y.try_subtract_with_work(&a.y, work)?
                .try_product_with_work(&t, work)?,
            work,
        )
    }

    /// Exact common-refinement order of two longitude-monotone periodic
    /// words. The height difference is affine between consecutive shared
    /// breakpoints, so strict endpoint inequalities certify the interval.
    /// The signed seam ports remain separate but must close at equal height.
    pub(in crate::geometry::topology::exact::derived) fn pointwise_periodic_lower(
        &self,
        pieces: &[ExactChartPiece],
        work: &mut impl Work,
    ) -> Result<Option<usize>> {
        let mut order = None;
        let continuous = self.for_each_periodic_height_interval(
            pieces,
            |_, begin, end, _| {
                let expected = *order.get_or_insert(begin);
                Ok(!expected.is_eq() && begin == expected && end == expected)
            },
            work,
        )?;
        Ok(order
            .filter(|_| continuous)
            .map(|order| usize::from(order.is_gt())))
    }

    /// Visit the two continuous single-turn words on their exact common
    /// longitude refinement. The callback observes their endpoint height orders.
    pub(in crate::geometry::topology::exact::derived) fn for_each_periodic_height_interval<
        W: Work,
    >(
        &self,
        pieces: &[ExactChartPiece],
        mut visit: impl FnMut(
            [SourceEdgeId; 2],
            std::cmp::Ordering,
            std::cmp::Ordering,
            &mut W,
        ) -> Result<bool>,
        work: &mut W,
    ) -> Result<bool> {
        let mut words = [Vec::new(), Vec::new()];
        if !self.collect_periodic_words(
            pieces,
            &mut words,
            |points, source| (points, source),
            work,
        )? {
            return Ok(false);
        }
        let half = self.frame.longitude().half_period();
        let west = ExactRational::from_f64(-half);
        let east = ExactRational::from_f64(half);
        for word in &mut words {
            ordering::try_sort_by_with_work(word, work, |a, b, work| {
                a.0[0].x.try_cmp_with_work(&b.0[0].x, work)
            })?;
            let (Some(([first, _], _)), Some(([_, last], _))) = (word.first(), word.last()) else {
                return Ok(false);
            };
            if !first.x.try_eq_with_work(&west, work)?
                || !last.x.try_eq_with_work(&east, work)?
                || !first.y.try_eq_with_work(&last.y, work)?
            {
                return Ok(false);
            }
            for [a, b] in word.array_windows() {
                work.charge_into_error(1)?;
                if !a.0[1].try_eq_with_work(b.0[0], work)? {
                    return Ok(false);
                }
            }
        }
        let [left_word, right_word] = &words;
        let (mut a, mut b) = (left_word.as_slice(), right_word.as_slice());
        let (Some(([start_a, _], _)), Some(([start_b, _], _))) = (a.first(), b.first()) else {
            return Ok(false);
        };
        let mut previous_order = start_a.y.try_cmp_with_work(&start_b.y, work)?;
        let height = |[start, end]: [&ExactChartPoint; 2],
                      x: &ExactRational,
                      work: &mut _|
         -> Result<ExactRational> {
            if start.x.try_eq_with_work(x, work)? {
                return start.y.try_clone_with_work(work);
            }
            if end.x.try_eq_with_work(x, work)? {
                return end.y.try_clone_with_work(work);
            }
            Self::paired_height_at([start, end], x, work)
        };
        while let (Some((&(left, left_source), next_a)), Some((&(right, right_source), next_b))) =
            (a.split_first(), b.split_first())
        {
            work.charge_into_error(1)?;
            let order = left[1].x.try_cmp_with_work(&right[1].x, work)?;
            let endpoint = if order.is_gt() {
                &right[1].x
            } else {
                &left[1].x
            };
            let y = height(left, endpoint, work)?;
            let z = height(right, endpoint, work)?;
            let next = y.try_cmp_with_work(&z, work)?;
            if !visit([left_source, right_source], previous_order, next, work)? {
                return Ok(false);
            }
            previous_order = next;
            if !order.is_gt() {
                a = next_a;
            }
            if !order.is_lt() {
                b = next_b;
            }
        }
        Ok(a.is_empty() && b.is_empty())
    }

    /// Collect each source-ring piece in increasing longitude, retaining only
    /// the data the consuming sweep needs. A vertical piece cannot be a word.
    /// The caller provides one row per admitted ring, in source order.
    fn collect_periodic_words<'p, T>(
        &self,
        pieces: &'p [ExactChartPiece],
        words: &mut [Vec<T>],
        entry: impl Fn([&'p ExactChartPoint; 2], SourceEdgeId) -> T,
        work: &mut impl Work,
    ) -> Result<bool> {
        debug_assert_eq!(words.len(), self.rings.len());
        for piece in pieces {
            work.charge_into_error(1)?;
            let SourceEdgeKind::Ring { ring, .. } = self.active_edge(piece.source_edge).kind else {
                continue;
            };
            let [a, b] = [&piece.start, &piece.end];
            let ordered = match a.x.try_cmp_with_work(&b.x, work)? {
                Ordering::Less => [a, b],
                Ordering::Greater => [b, a],
                Ordering::Equal => return Ok(false),
            };
            #[expect(
                clippy::indexing_slicing,
                reason = "the ring rows were sized from the source that issued the ring ID"
            )]
            let row = &mut words[ring.0 as usize];
            row.push(entry(ordered, piece.source_edge));
        }
        Ok(true)
    }

    /// Assemble borrowed host-lookup words without retaining unused edge IDs.
    pub(super) fn periodic_host_words<'a, W: Work>(
        &self,
        pieces: &'a [ExactChartPiece],
        work: &mut W,
    ) -> Result<Option<Vec<Vec<[&'a ExactChartPoint; 2]>>>> {
        work.charge_product_into_error(self.rings.len(), 1)?;
        let mut words: Vec<Vec<[_; 2]>> = std::iter::repeat_with(Vec::new)
            .take(self.rings.len())
            .collect();
        if !self.collect_periodic_words(pieces, &mut words, |points, _| points, work)? {
            return Ok(None);
        }
        for word in &mut words {
            ordering::try_sort_by_with_work(word, work, |a, b, work| {
                a[0].x.try_cmp_with_work(&b[0].x, work)
            })?;
        }
        Ok(Some(words))
    }
}
