//! Exact clock domains of a literal route word. Geometry is selected by the
//! word; the clock assignment is solved jointly before any field is evaluated.

use super::{Atom, CellWall, ExactRational, Result};
use crate::geometry::segments::ordering::try_sort_by;

#[derive(Clone)]
pub(super) enum KnotClock {
    /// The exact parameter of an authored endpoint or event.
    Fixed(ExactRational),
    /// A marked or optional literal visit, not yet a sampled source position.
    Interval([CellWall; 2]),
}

impl KnotClock {
    pub(super) fn from_carrier(
        interval: &[ExactRational; 2],
        mut walls: [CellWall; 2],
    ) -> Result<Self> {
        let [a, b] = interval;
        let d = b.try_subtract(a)?;
        for wall in &mut walls {
            wall.value = wall.value.try_subtract(a)?.try_quotient(&d)?;
        }
        let [first, last] = &walls;
        if first.value.try_cmp(&last.value)?.is_gt() {
            walls.swap(0, 1);
        }
        Ok(Self::Interval(walls))
    }

    pub(super) const fn start(&self) -> &ExactRational {
        match self {
            Self::Fixed(t) => t,
            Self::Interval([a, _]) => &a.value,
        }
    }

    /// Source order for disjoint inverse fibres. At a shared numeric
    /// lower wall, the closed singleton is visited before the open run.
    pub(super) fn compare_start(&self, other: &Self) -> Result<std::cmp::Ordering> {
        Ok(self
            .start()
            .try_cmp(other.start())?
            .then_with(|| other.first_closed().cmp(&self.first_closed())))
    }

    /// Geometric ranking key, never a materialized witness or a constraint.
    pub(super) fn centre(&self) -> Result<ExactRational> {
        match self {
            Self::Fixed(t) => Ok(t.clone()),
            Self::Interval(w) => witness(w),
        }
    }

    pub(super) const fn last(&self) -> (&ExactRational, bool) {
        match self {
            Self::Fixed(t) => (t, true),
            Self::Interval([_, b]) => (&b.value, b.closed),
        }
    }

    const fn first_closed(&self) -> bool {
        match self {
            Self::Fixed(_) => true,
            Self::Interval([a, _]) => a.closed,
        }
    }

    /// Return the singleton strata and the nonzero intervals separately, in
    /// numerical order. Authored equalities take priority over intervals.
    fn strata(&self, critical: &[ExactRational]) -> Result<[Vec<[CellWall; 2]>; 2]> {
        let point = |x: &ExactRational| {
            [
                CellWall {
                    value: x.clone(),
                    closed: true,
                },
                CellWall {
                    value: x.clone(),
                    closed: true,
                },
            ]
        };
        let Self::Interval([lo, hi]) = self else {
            return Ok([vec![point(self.start())], Vec::new()]);
        };
        if lo.value.try_cmp(&hi.value)?.is_eq() {
            return Ok([vec![point(&lo.value)], Vec::new()]);
        }
        let mut points = Vec::new();
        let mut gaps = Vec::new();
        let mut previous = lo.clone();
        for t in critical {
            let (a, b) = (lo.value.try_cmp(t)?, hi.value.try_cmp(t)?);
            if a.is_gt() || b.is_lt() || (a.is_eq() && !lo.closed) || (b.is_eq() && !hi.closed) {
                continue;
            }
            if previous.value.try_cmp(t)?.is_lt() {
                gaps.push([previous.clone(), CellWall {
                    value: t.clone(),
                    closed: false,
                }]);
            } else if !previous.closed {
                continue;
            }
            points.push(point(t));
            previous = CellWall {
                value: t.clone(),
                closed: false,
            };
        }
        if previous.value.try_cmp(&hi.value)?.is_lt() {
            gaps.push([previous, hi.clone()]);
        }
        Ok([points, gaps])
    }
}

struct Choice {
    atom: usize,
    knot: usize,
    strata: Vec<[CellWall; 2]>,
    index: usize,
}

/// The assigned clocks in the current drawing's atom and knot order.
/// These rows are published only for a complete candidate, never a partial word.
#[derive(Clone)]
pub(super) struct ClockRows(Vec<Vec<ExactRational>>);

impl ClockRows {
    #[expect(
        clippy::indexing_slicing,
        reason = "the complete clock assignment has one row per admitted atom"
    )]
    pub(super) fn for_atom(&self, atom: usize) -> &[ExactRational] {
        &self.0[atom]
    }

    /// Update one authored variable of the current candidate clock word.
    #[expect(
        clippy::indexing_slicing,
        reason = "choices are issued for actual knots in these same atom rows"
    )]
    pub(super) fn set(&mut self, atom: usize, knot: usize, value: ExactRational) {
        self.0[atom][knot] = value;
    }
}

impl Choice {
    /// Advance this choice and indicate whether carry must reach a sibling.
    #[expect(
        clippy::indexing_slicing,
        reason = "a choice always has nonempty strata and the cursor wraps within them"
    )]
    fn step(&mut self) -> Result<(ExactRational, bool)> {
        let next = self.index.wrapping_add(1);
        self.index = if next == self.strata.len() { 0 } else { next };
        Ok((witness(&self.strata[self.index])?, self.index == 0))
    }
}

/// One joint choice per atom, reused by every directed original occurrence.
/// Along an affine source atom, distinct inverse literals are disjoint and
/// ordered. The only duplicate literal in these words is the pair of fixed
/// endpoint events of a collapsed atom. Thus strictly ordered domains—not
/// sampled clock inequalities—certify a Cartesian product of clock strata.
/// Equality with a cleaned authored event is one stratum; either side is
/// another. This iterator does not claim to cover unknown proof predicates.
pub(super) struct ClockWord {
    values: ClockRows,
    choices: Vec<Choice>,
    first: bool,
    finished: bool,
}

fn witness([a, b]: &[CellWall; 2]) -> Result<ExactRational> {
    if a.value.try_cmp(&b.value)?.is_eq() {
        Ok(a.value.clone())
    } else {
        a.value.try_midpoint(&b.value)
    }
}

impl ClockWord {
    pub(super) fn new(atoms: &[Atom], critical: &[Vec<ExactRational>]) -> Result<Self> {
        let mut values = Vec::with_capacity(atoms.len());
        let mut choices = Vec::new();
        for (atom, route) in atoms.iter().enumerate() {
            for [a, b] in route.knots.array_windows::<2>() {
                let (end, included) = a.clock.last();
                let order = end.try_cmp(b.clock.start())?;
                if order.is_gt() || (order.is_eq() && included && b.clock.first_closed()) {
                    return Ok(Self {
                        values: ClockRows(values),
                        choices,
                        first: false,
                        finished: true,
                    });
                }
            }
            let mut row = Vec::with_capacity(route.knots.len());
            for (knot, visit) in route.knots.iter().enumerate() {
                if let KnotClock::Fixed(t) = &visit.clock {
                    row.push(t.clone());
                    continue;
                }
                let [mut points, mut gaps] = visit
                    .clock
                    .strata(critical.get(atom).map_or(&[], Vec::as_slice))?;
                if points.is_empty() && gaps.is_empty() {
                    return Ok(Self {
                        values: ClockRows(values),
                        choices,
                        first: false,
                        finished: true,
                    });
                }
                // Rank free strata in canonical source direction, independent
                // of the direction in which an occurrence traverses the atom.
                let [from, to] = &route.interval;
                if from.try_cmp(to)?.is_gt() {
                    points.reverse();
                    gaps.reverse();
                }
                let strata = if points.is_empty() {
                    gaps
                } else {
                    points.extend(gaps);
                    points
                };
                row.push(witness(strata.first().expect("nonempty clock strata"))?);
                if strata.len() > 1 {
                    choices.push(Choice {
                        atom,
                        knot,
                        strata,
                        index: 0,
                    });
                }
            }
            values.push(row);
        }
        Ok(Self {
            values: ClockRows(values),
            choices,
            first: true,
            finished: false,
        })
    }

    /// Sort only variable strata; ordinary fixed-clock words allocate no keys.
    pub(super) fn rank(
        &mut self,
        mut key: impl FnMut(usize, usize) -> Result<[ExactRational; 4]>,
    ) -> Result<()> {
        let mut ranked = std::mem::take(&mut self.choices)
            .into_iter()
            .map(|choice| Ok((key(choice.atom, choice.knot)?, choice)))
            .collect::<Result<Vec<_>>>()?;
        try_sort_by(&mut ranked, |(a, _), (b, _)| {
            for (a, b) in a.iter().zip(b) {
                let cmp = a.try_cmp(b)?;
                if !cmp.is_eq() {
                    return Ok(cmp);
                }
            }
            Ok(std::cmp::Ordering::Equal)
        })?;
        self.choices = ranked.into_iter().map(|(_, choice)| choice).collect();
        Ok(())
    }

    pub(super) fn advance(&mut self) -> Result<Option<&ClockRows>> {
        if self.finished {
            return Ok(None);
        }
        if self.first {
            self.first = false;
            return Ok(Some(&self.values));
        }
        for choice in self.choices.iter_mut().rev() {
            let (clock, carry) = choice.step()?;
            self.values.set(choice.atom, choice.knot, clock);
            if !carry {
                return Ok(Some(&self.values));
            }
        }
        self.finished = true;
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Knot, KnotSource};
    use super::*;
    use crate::geometry::{Segment, XY};

    #[rstest::rstest]
    #[case([0.0, 1.0], [0.5, 0.75, 0.375, 0.625])]
    #[case([1.0, 0.0], [0.75, 0.5, 0.625, 0.375])]
    fn clock_strata_keep_authored_equalities_and_do_not_include_open_walls(
        #[case] interval: [f64; 2],
        #[case] expected: [f64; 4],
    ) {
        let t = ExactRational::from_f64;
        let window = KnotClock::Interval([
            CellWall {
                value: t(0.25),
                closed: false,
            },
            CellWall {
                value: t(0.75),
                closed: true,
            },
        ]);
        let route = Atom {
            carrier: Segment {
                start: XY::new(0.0, 0.0),
                end: XY::new(2.0, 0.0),
            },
            interval: interval.map(t),
            knots: vec![
                Knot {
                    site: XY::new(0.0, 0.0),
                    clock: KnotClock::Fixed(t(0.0)),
                    source: KnotSource::Recovery,
                },
                Knot {
                    site: XY::new(1.0, 0.0),
                    clock: window,
                    source: KnotSource::Recovery,
                },
                Knot {
                    site: XY::new(2.0, 0.0),
                    clock: KnotClock::Fixed(t(1.0)),
                    source: KnotSource::Recovery,
                },
            ],
        };
        let mut words = ClockWord::new(&[route], &[vec![t(0.25), t(0.5), t(0.75)]]).unwrap();
        for expected in expected {
            let clocks = words.advance().unwrap().unwrap();
            assert!(clocks.for_atom(0)[1].try_cmp(&t(expected)).unwrap().is_eq());
        }
        assert!(words.advance().unwrap().is_none());
    }
}
