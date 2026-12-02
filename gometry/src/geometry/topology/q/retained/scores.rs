//! Area preferences on the exact input quotient, independent of publication sites.

use std::cmp::Ordering;

use super::{ExactGeographicTopology, ExactRational};
use crate::error::{ResourceError, Result};
use crate::geographic::GeographicFrame;
use crate::geometry::graph::{
    ArealLayout, CellSelection, CellTopology as _, FaceDual, RingWindings, forward_dart,
    selected_layout,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::q::QDartId;
use crate::geometry::topology::q::exact_cells::ExactCells;
use crate::geometry::topology::q::ring_roles::exact_canonical_longitude_with_work;
use crate::geometry::topology::{vector_cross_with_work, vector_difference_with_work};
use crate::geometry::{ExactDyadic, GeographicAreaDensity, round_geographic_area};
use crate::work::Work;

/// Borrow already sewn, exact faces and source transitions. No output routing
/// or new arrangement participates in either score or geometric ordering.
pub(super) struct ChartScores<'a>(&'a ExactGeographicTopology);

impl<'a> ChartScores<'a> {
    pub(super) const fn new(topology: &'a ExactGeographicTopology) -> Self {
        Self(topology)
    }

    /// Transport the same source-ring gauge used by native publication. Keep
    /// this separate from admitted row occupancy: the rejected rings themselves
    /// are the inputs to repair, not selected source polygons.
    pub(super) fn windings(&self, work: &mut impl Work) -> Result<RingWindings> {
        let q = ExactCells(&self.0.q);
        let north =
            super::super::global_faces::north_pole_ring_windings(&self.0.sources, &q.0.cut)?;
        let arcs = FaceDual::from_topology(&q);
        RingWindings::transport(
            q.pole_face(true),
            &arcs,
            north,
            |span, multiplier, state| {
                work.charge_into_error(1)?;
                let dart = q.0.dart(QDartId(forward_dart(span)));
                let span = q.0.span_at(dart.span.0 as usize);
                for transition in span.owners.iter().filter_map(|owner| owner.ring_transition) {
                    work.charge_into_error(1)?;
                    state.add(
                        transition.ring.0 as usize,
                        transition.delta.wrapping_mul(multiplier),
                    );
                }
                Ok(())
            },
        )
    }

    pub(super) fn region(
        &self,
        selected: impl Fn(u32) -> bool,
        work: &mut impl Work,
    ) -> Result<ScoreRegion> {
        let q = ExactCells(&self.0.q);
        let frame = self.0.sources.frame;
        work.charge_into_error(
            u64::try_from(
                q.face_count()
                    .saturating_add(q.span_count())
                    .saturating_add(q.node_count()),
            )
            .map_err(|_| ResourceError::SizeOverflow)?,
        )?;
        let selection = CellSelection {
            faces: (0..q.face_count())
                .map(|face| selected(u32::try_from(face).expect("admitted Q face")))
                .collect(),
            spans: vec![false; q.span_count()],
            nodes: vec![false; q.node_count()],
        };
        let period = ExactRational::from_f64(frame.longitude().period());
        let mut widths = [false, true].map(|north| {
            if selected(q.pole_face(north)) {
                period.clone()
            } else {
                ExactRational::zero()
            }
        });
        let mut runs = Vec::new();
        if let ArealLayout::Boundaries(walks) = selected_layout(&q, &selection).areal {
            let cut_east = q.0.cut.try_add_with_work(&period, work)?;
            for (_, walk) in walks {
                let mut cycle = Vec::<Run>::new();
                for &dart in walk.darts() {
                    let dart = q.0.dart(QDartId(dart));
                    let a = &q.0.port(dart.from_port).point;
                    let b = &q.0.port(dart.to_port).point;
                    let delta = vector_difference_with_work(a, b, work)?;
                    // At a pole the angular footprint is an exact step function
                    // of longitude. Its value just west of the cut is known from
                    // the sewn face interval. An outgoing north dart enters the
                    // selected footprint when moving east, and vice versa south.
                    for (point, node, outgoing) in
                        [(a, dart.from_node, true), (b, dart.to_node, false)]
                    {
                        if let Some(pole) = q.0.physical_node(node).pole {
                            let north = pole == super::ChartPole::North;
                            if !point.x.try_eq_with_work(&cut_east, work)? {
                                let x = point.x.try_subtract_with_work(&q.0.cut, work)?;
                                let [south_width, north_width] = &mut widths;
                                let width = if north { north_width } else { south_width };
                                *width = if north == outgoing {
                                    width.try_subtract_with_work(&x, work)?
                                } else {
                                    width.try_add_with_work(&x, work)?
                                };
                            }
                        }
                    }
                    if let Some(last) = cycle.last_mut()
                        && last.continues(&delta, work)?
                    {
                        last.extend(&delta.0, &b.y, work)?;
                        continue;
                    }
                    cycle.push(Run {
                        origin: exact_canonical_longitude_with_work(frame, &a.x, work)?,
                        latitudes: [
                            a.y.try_clone_with_work(work)?,
                            b.y.try_clone_with_work(work)?,
                        ],
                        delta,
                    });
                }
                if let [first, .., last] = cycle.as_mut_slice()
                    && last.continues(&first.delta, work)?
                {
                    last.extend(&first.delta.0, &first.latitudes[1], work)?;
                    std::mem::swap(first, last);
                    drop(cycle.pop());
                }
                for run in &mut cycle {
                    if run.delta.1.is_zero()
                        && (run.delta.0.try_eq_with_work(&period, work)?
                            || run.delta.0.try_add_with_work(&period, work)?.is_zero())
                    {
                        // A whole parallel has no distinguished start.
                        run.origin = ExactRational::zero();
                    }
                }
                runs.extend(cycle);
            }
        }
        Ok(ScoreRegion {
            runs,
            widths,
            ordered: false,
        })
    }
}

/// Native affine runs with an exact signed lift, not endpoint-to-endpoint
/// shortest arcs. The origin's canonical longitude distinguishes seam halves.
struct Run {
    origin: ExactRational,
    latitudes: [ExactRational; 2],
    delta: (ExactRational, ExactRational),
}

impl Run {
    fn continues(
        &self,
        next: &(ExactRational, ExactRational),
        work: &mut impl Work,
    ) -> Result<bool> {
        // Darts in one walk already share a physical endpoint. At a nonpolar
        // seam the lifts differ only by a period. At a pole the latitude rate
        // reverses, so the test cannot erase a polar turn or change its port.
        if self.delta.1.sign() != next.1.sign() || self.delta.0.sign() != next.0.sign() {
            return Ok(false);
        }
        Ok(vector_cross_with_work(&self.delta, next, work)?.is_zero())
    }

    fn extend(
        &mut self,
        dx: &ExactRational,
        latitude: &ExactRational,
        work: &mut impl Work,
    ) -> Result<()> {
        self.delta.0 = self.delta.0.try_add_with_work(dx, work)?;
        self.delta.1 = latitude.try_subtract_with_work(&self.latitudes[0], work)?;
        self.latitudes[1] = latitude.try_clone_with_work(work)?;
        Ok(())
    }

    fn compare(&self, other: &Self, work: &mut impl Work) -> Result<Ordering> {
        for (a, b) in [
            (&self.latitudes[0], &other.latitudes[0]),
            (&self.origin, &other.origin),
            (&self.latitudes[1], &other.latitudes[1]),
            (&self.delta.0, &other.delta.0),
        ] {
            let order = a.try_cmp_with_work(b, work)?;
            if !order.is_eq() {
                return Ok(order);
            }
        }
        Ok(Ordering::Equal)
    }
}

/// Canonical boundary and polar widths of an exact physical candidate.
pub(super) struct ScoreRegion {
    runs: Vec<Run>,
    widths: [ExactRational; 2],
    ordered: bool,
}

impl ScoreRegion {
    /// Integrate the selected-left boundary using the ellipsoid's authalic
    /// primitive. Common positive axis and longitude scales are immaterial
    /// to ranking. Correct the pole terms using the actual occupied widths.
    pub(super) fn score(
        &self,
        frame: GeographicFrame,
        density: &GeographicAreaDensity,
        work: &mut impl Work,
    ) -> Result<f64> {
        let pole = ExactRational::from_f64(frame.pole());
        let south = ExactRational::from_f64(-frame.pole());
        let unit = ExactRational::from_f64(frame.latitude_radians_per_unit());
        let [south_width, north_width] = &self.widths;
        let reference = if south_width.is_zero() && north_width.is_zero() {
            let mut low = &pole;
            let mut high = &south;
            for latitude in self.runs.iter().flat_map(|run| &run.latitudes) {
                if latitude.try_cmp_with_work(low, work)?.is_lt() {
                    low = latitude;
                }
                if latitude.try_cmp_with_work(high, work)?.is_gt() {
                    high = latitude;
                }
            }
            midpoint(low, high, work)?
        } else if south_width.try_cmp_with_work(north_width, work)?.is_gt() {
            south.try_clone_with_work(work)?
        } else {
            pole.try_clone_with_work(work)?
        };
        let use_north = reference.sign() != ExactSign::Negative;
        let reference_angle = if use_north {
            pole.try_subtract_with_work(&reference, work)?
        } else {
            reference.try_subtract_with_work(&south, work)?
        }
        .try_product_with_work(&unit, work)?
        .round_with_work(work)?;
        let mut area = ExactDyadic::zero();
        let mut add = |start: &ExactRational,
                       end: &ExactRational,
                       width: &ExactRational,
                       positive: bool,
                       work: &mut _|
         -> Result<()> {
            if width.is_zero() {
                return Ok(());
            }
            let center = midpoint(start, end, work)?;
            let delta = center
                .try_subtract_with_work(&reference, work)?
                .try_product_with_work(&unit, work)?
                .round_with_work(work)?;
            let half_span = end
                .try_subtract_with_work(start, work)?
                .try_product_with_work(&unit, work)?
                .round_with_work(work)?
                * 0.5;
            let potential = if use_north {
                density.chart_affine_potential(reference_angle, -delta, half_span)
            } else {
                -density.chart_affine_potential(reference_angle, delta, half_span)
            };
            let potential = if positive { potential } else { -potential };
            let term = ExactDyadic::from_f64(width.round_with_work(work)?)
                .try_product_with_work(&ExactDyadic::from_f64(potential), work)?;
            area =
                std::mem::replace(&mut area, ExactDyadic::zero()).try_add_with_work(term, work)?;
            Ok(())
        };
        for run in &self.runs {
            add(
                &run.latitudes[0],
                &run.latitudes[1],
                &run.delta.0,
                false,
                work,
            )?;
        }
        add(&pole, &pole, north_width, true, work)?;
        add(&south, &south, south_width, false, work)?;
        Ok(round_geographic_area(&area)?.max(0.0))
    }

    /// Establish the full physical ordering only for numerical ties. The
    /// directed inventory determines the region, regardless of cycle starts,
    /// arrangement IDs or the arbitrary winding origin.
    pub(super) fn compare(&mut self, other: &mut Self, work: &mut impl Work) -> Result<Ordering> {
        // Most ties differ at the first run. Do not order the rest of
        // either boundary until the two least runs actually agree.
        let first = self.first_run(work)?;
        let other_first = other.first_run(work)?;
        match (first, other_first) {
            (Some(a), Some(b)) => {
                let order = a.compare(b, work)?;
                if !order.is_eq() {
                    return Ok(order);
                }
            },
            (None, None) => return self.widths[0].try_cmp_with_work(&other.widths[0], work),
            (None, Some(_)) => return Ok(Ordering::Less),
            (Some(_), None) => return Ok(Ordering::Greater),
        }
        for region in [&mut *self, &mut *other] {
            if !region.ordered {
                try_sort_by_with_work(&mut region.runs, work, Run::compare)?;
                region.ordered = true;
            }
        }
        for (a, b) in self.runs.iter().zip(&other.runs) {
            let order = a.compare(b, work)?;
            if !order.is_eq() {
                return Ok(order);
            }
        }
        let length = self.runs.len().cmp(&other.runs.len());
        if !length.is_eq() {
            return Ok(length);
        }
        self.widths[0].try_cmp_with_work(&other.widths[0], work)
    }

    fn first_run(&self, work: &mut impl Work) -> Result<Option<&Run>> {
        if self.ordered {
            return Ok(self.runs.first());
        }
        let mut runs = self.runs.iter();
        let Some(mut first) = runs.next() else {
            return Ok(None);
        };
        for run in runs {
            if run.compare(first, work)?.is_lt() {
                first = run;
            }
        }
        Ok(Some(first))
    }
}

fn midpoint(a: &ExactRational, b: &ExactRational, work: &mut impl Work) -> Result<ExactRational> {
    a.try_add_with_work(b, work)?
        .try_product_with_work(&ExactRational::from_f64(0.5), work)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::{GeodeticPole, GeographicInputs};
    use crate::geometry::types::{SurfaceRing, SurfaceSide};
    use crate::geometry::{CoordSeq, Point, Polygon, Ring, Shape};
    use crate::work::Unmetered;

    fn closed(points: &[(f64, f64)]) -> Ring {
        let records = points
            .iter()
            .chain(points.first())
            .map(|&(x, y)| Point::new_raw_xy(x, y))
            .collect::<Vec<_>>();
        Ring::try_from_closed(CoordSeq::try_from_points(&records).unwrap()).unwrap()
    }

    fn polygon(points: &[(f64, f64)]) -> Shape {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(closed(points), SurfaceSide::Left),
            Vec::new(),
        ))
    }

    fn topology(shapes: &[Shape]) -> ExactGeographicTopology {
        let frame = GeographicFrame::crs84();
        let inputs = GeographicInputs::try_from_shapes(frame, shapes.iter()).unwrap();
        ExactGeographicTopology::from_views(frame, inputs.views().iter().copied()).unwrap()
    }

    fn sphere() -> GeographicAreaDensity {
        let mut coefficients = [0.0; crate::geometry::MAX_AUTHALIC_HARMONICS];
        coefficients[0] = 2.0;
        GeographicAreaDensity::new(coefficients, 1, 1.0, 0.0, GeodeticPole::North)
    }

    #[test]
    fn chart_score_ignores_rational_contacts_in_oblique_runs() {
        let triangle = [(0., 0.), (3., 1.), (0., 2.)].repeat(3);
        let shapes = [
            polygon(&triangle),
            polygon(&[(1., -1.), (1., 1.), (1., 3.)]),
        ];
        let [a, b] = [topology(&shapes[..1]), topology(&shapes)];
        assert!(b.q.darts.len() > a.q.darts.len());
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = crate::crs::GeodesicMetric::from_model(&model).unwrap();
        let density =
            crate::geometry::ChartMetric::chart_area_density(&metric, 0.0, GeodeticPole::North);
        for foreground in [true, false] {
            let mut candidates = [&a, &b].map(|topology| {
                let scorer = ChartScores::new(topology);
                let windings = scorer.windings(&mut Unmetered).unwrap();
                scorer
                    .region(
                        |f| (windings.value(0, f) != 0) == foreground,
                        &mut Unmetered,
                    )
                    .unwrap()
            });
            for candidate in &candidates {
                assert_eq!(candidate.runs.len(), 3);
            }
            let frame = a.sources.frame;
            assert_eq!(
                candidates[0]
                    .score(frame, &density, &mut Unmetered)
                    .unwrap()
                    .to_bits(),
                candidates[1]
                    .score(frame, &density, &mut Unmetered)
                    .unwrap()
                    .to_bits()
            );
            let [a, b] = &mut candidates;
            assert_eq!(a.compare(b, &mut Unmetered).unwrap(), Ordering::Equal);
        }
    }

    #[test]
    fn chart_score_compares_later_runs_after_a_shared_first_run() {
        let shapes = [
            polygon(&[(10., -60.), (20., -60.), (20., -50.), (10., -50.)]),
            polygon(&[(180., 0.), (190., 0.), (190., 10.), (180., 10.)]),
            polygon(&[(170., 0.), (180., 0.), (180., 10.), (170., 10.)]),
        ];
        let topology = topology(&shapes);
        let scorer = ChartScores::new(&topology);
        let winding = scorer.windings(&mut Unmetered).unwrap();
        let [mut east, mut west] = [1, 2].map(|ring| {
            scorer
                .region(
                    |face| winding.value(0, face) != 0 || winding.value(ring, face) != 0,
                    &mut Unmetered,
                )
                .unwrap()
        });
        assert_eq!(
            east.first_run(&mut Unmetered)
                .unwrap()
                .unwrap()
                .compare(
                    west.first_run(&mut Unmetered).unwrap().unwrap(),
                    &mut Unmetered
                )
                .unwrap(),
            Ordering::Equal
        );
        let frame = topology.sources.frame;
        assert_eq!(
            east.score(frame, &sphere(), &mut Unmetered)
                .unwrap()
                .to_bits(),
            west.score(frame, &sphere(), &mut Unmetered)
                .unwrap()
                .to_bits()
        );
        let order = east.compare(&mut west, &mut Unmetered).unwrap();
        assert_ne!(order, Ordering::Equal);
        assert_eq!(
            west.compare(&mut east, &mut Unmetered).unwrap(),
            order.reverse()
        );
    }

    #[test]
    fn chart_score_integrates_polar_wedges_and_complements() {
        let shapes = [polygon(&[(0., -90.), (60., -90.), (60., 90.), (0., 90.)])];
        let topology = topology(&shapes);
        let scorer = ChartScores::new(&topology);
        let windings = scorer.windings(&mut Unmetered).unwrap();
        let frame = topology.sources.frame;
        for (inside, expected) in [(true, 240.), (false, 1200.)] {
            let region = scorer
                .region(
                    |face| (windings.value(0, face) != 0) == inside,
                    &mut Unmetered,
                )
                .unwrap();
            let area = region.score(frame, &sphere(), &mut Unmetered).unwrap();
            assert!(
                (area - expected).abs() < 1e-11,
                "area {area}, expected {expected}"
            );
        }
    }
}
