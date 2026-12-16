//! Coordinate representations for the shared source-directed image engine.
//!
//! Native images retain their target model's alias and metric operations.
//! Cartesian world and tile images share rational position/feedback arithmetic,
//! keeping their frames distinct until the consuming publication or grid owner.

use std::cmp::Ordering;

use super::super::ConversionPrecision;
use super::{AdmittedRegion, RegionReference, TargetAdmission};
use crate::crs::GeodesicMetric;
use crate::error::{Error, Result};
use crate::geometry::embedding_completion::mapped::plane::admit_curve_plane_rational;
use crate::geometry::embedding_completion::mapped::{
    ChordFraction, MappedAttempt, MappedEdge, MappedPort,
};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::source_curve::{
    MappedSourceInterval, try_approximate_mapped_interval, try_approximate_mapped_interval_xy,
};
use crate::geometry::space_conversion::cartesian::{self, CartesianFrame, CartesianPosition};
use crate::geometry::{ExactRational, Point, SourceArcContext, SourceCurve, TopologyDomain};

/// Model operations on one image table, independently of its coordinate executor.
pub(in crate::geometry::space_conversion) trait RegionPosition:
    Clone
{
    /// Native WORLD coordinate boxes enclose this representation as published.
    ///
    /// Rational raw-finalization and tile frames need representation-qualified
    /// bounds. Their source queries remain available, but native output boxes
    /// must not silently become bounds on their represented positions.
    /// The mapper separately establishes the actual image's coordinate frame.
    const NATIVE_WORLD_BOUNDS: bool = false;
    /// Cartesian construction consumers retain all independent source-use facts.
    /// Ordinary native Point mapping executes only its chosen representative.
    const RETAINS_GEOMETRY_USES: bool = false;
    /// Coordinates supplied to this representation's admission owner.
    type Coordinates;
    /// Rejection hint in the representation's explicit geometric namespace.
    type Hint;

    /// Retain another authentic use, without changing the representative XY.
    fn retain_geometry_use(&mut self, _other: Self) {}

    /// Produce admission coordinates, preserving the representation's handedness.
    fn coordinates(&self) -> Result<Self::Coordinates>;
    /// Lend this admission-frame position for source-bank error assessment.
    ///
    /// This executes no map and supplies no field or continuity authority.
    /// Native XY stays native; tile coordinates use (X, -Y).
    fn positioning_coordinates(&self) -> Result<[ExactRational; 2]>;
    /// Compare coordinate spellings without quotienting aliases or bank identities.
    fn same_port(&self, other: &Self) -> Result<bool>;
    /// Check that two source-proved aliases read back at the same target port.
    /// Representations retaining independent executions also check those uses.
    fn coincident_station_readback(&self, other: &Self) -> Result<bool> {
        self.same_port(other)
    }
    /// Compare represented model sites; the caller still owns bank connectivity.
    fn same_site(&self, other: &Self, domain: TopologyDomain) -> Result<bool>;
    /// Whether one identified site needs both coordinate ports in a chart walk.
    fn separate_ports(&self, other: &Self, domain: TopologyDomain) -> bool;
    /// Order abscissa spellings for source-free bank-port lookup.
    fn compare_x(&self, other: &Self) -> Result<Ordering>;
    /// Test a source-free port against its literal represented guard chord.
    fn on_chord(&self, ends: [&Self; 2], domain: TopologyDomain) -> Result<bool>;
    /// Derive a native Chart pole's incident spelling without another field row.
    fn incident_port(&self, other: &Self, domain: TopologyDomain) -> Option<Self>;
    /// Nominate the indicated chord endpoint, without original endpoint credit.
    fn endpoint_hint(&self, end: bool) -> Self::Hint;
    /// Convert rejection feedback to the existing sampler's floating seed.
    fn chord_fraction(ends: [&Self; 2], hint: &Self::Hint, domain: TopologyDomain) -> Result<f64>;
    /// Delegate chord assignment to the owning native or rational admission path.
    fn admit(
        admission: &TargetAdmission,
        ports: &[MappedPort<Self::Coordinates>],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        reference: &RegionReference,
    ) -> Result<MappedAttempt<AdmittedRegion, Self::Hint>>;

    /// Use the one shared adaptive controller with this representation's metric.
    ///
    /// The sampler owns actual execution and observation metadata, including
    /// probes not retained as output samples. This method adds no field inverse
    /// or original endpoint qualification.
    fn approximate<E: From<Error>, F: FnMut(f64) -> Result<Self, E>>(
        interval: [f64; 2],
        domain: TopologyDomain,
        precision: &ConversionPrecision,
        interior_limit: usize,
        sample: F,
    ) -> Result<MappedSourceInterval<Self>, E>;
}

impl RegionPosition for Point {
    const NATIVE_WORLD_BOUNDS: bool = true;

    type Coordinates = Self;
    type Hint = Self;

    fn coordinates(&self) -> Result<Self> {
        Ok(*self)
    }

    fn positioning_coordinates(&self) -> Result<[ExactRational; 2]> {
        Ok([self.x, self.y].map(ExactRational::from_f64))
    }

    fn same_port(&self, other: &Self) -> Result<bool> {
        Ok(crate::geometry::same_point(*self, *other))
    }

    fn same_site(&self, other: &Self, domain: TopologyDomain) -> Result<bool> {
        Ok(super::super::curves::same_site(domain, *self, *other))
    }

    fn separate_ports(&self, other: &Self, domain: TopologyDomain) -> bool {
        super::super::curves::separate_chart_ports(domain, *self, *other)
    }

    fn compare_x(&self, other: &Self) -> Result<Ordering> {
        Ok(self.x.total_cmp(&other.x))
    }

    fn on_chord(&self, ends: [&Self; 2], domain: TopologyDomain) -> Result<bool> {
        Ok(!super::chords::changes_target_chord(
            domain, *ends[0], *ends[1], *self,
        )?)
    }

    fn incident_port(&self, other: &Self, domain: TopologyDomain) -> Option<Self> {
        let TopologyDomain::Chart(frame) = domain else {
            return None;
        };
        if !matches!(
            frame.quotient_vertex(self.x, self.y),
            crate::geographic::QuotientVertex::ChartPole(_)
        ) {
            return None;
        }
        let point = Self::new_raw_xy(other.x, self.y);
        (!crate::geometry::same_point(point, *self)).then_some(point)
    }

    fn endpoint_hint(&self, _end: bool) -> Self {
        *self
    }

    fn chord_fraction(ends: [&Self; 2], hint: &Self, domain: TopologyDomain) -> Result<f64> {
        let chord = SourceCurve::<GeodesicMetric>::new(
            ends.map(|point| *point),
            SourceArcContext::new(domain, None),
        );
        match chord {
            Ok(chord) => chord.projection_parameter(*hint),
            Err(error)
                if matches!(
                    error.kind(),
                    crate::error::ErrorKind::Geometry(
                        crate::geometry::GeometryErrorKind::AntipodalSphericalEdge,
                    )
                ) =>
            {
                Ok(0.5)
            },
            Err(error) => Err(error),
        }
    }

    fn admit(
        admission: &TargetAdmission,
        ports: &[MappedPort],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        reference: &RegionReference,
    ) -> Result<MappedAttempt<AdmittedRegion>> {
        admission.admit_native(ports, vertices, edges, reference)
    }

    fn approximate<E: From<Error>, F: FnMut(f64) -> Result<Self, E>>(
        interval: [f64; 2],
        domain: TopologyDomain,
        precision: &ConversionPrecision,
        interior_limit: usize,
        sample: F,
    ) -> Result<MappedSourceInterval<Self>, E> {
        try_approximate_mapped_interval_xy(
            interval,
            domain,
            precision.tolerance(),
            interior_limit,
            sample,
            |a, b| precision.distance(a, b),
        )
    }
}

impl<Frame: CartesianFrame> RegionPosition for CartesianPosition<Frame> {
    const RETAINS_GEOMETRY_USES: bool = true;
    type Coordinates = [ExactRational; 2];
    type Hint = ChordFraction;

    fn retain_geometry_use(&mut self, other: Self) {
        self.include_geometry_use(other);
    }

    fn coordinates(&self) -> Result<Self::Coordinates> {
        Frame::admission_coordinates(self.cartesian_coordinates())
    }

    fn positioning_coordinates(&self) -> Result<[ExactRational; 2]> {
        self.coordinates()
    }

    fn same_port(&self, other: &Self) -> Result<bool> {
        self.same_site(other, TopologyDomain::Cartesian)
    }

    fn coincident_station_readback(&self, other: &Self) -> Result<bool> {
        let point = self.cartesian_coordinates();
        Ok(self.all_geometry_uses_at(point) && other.all_geometry_uses_at(point))
    }

    fn same_site(&self, other: &Self, _domain: TopologyDomain) -> Result<bool> {
        for (left, right) in self
            .cartesian_coordinates()
            .iter()
            .zip(other.cartesian_coordinates())
        {
            if !left.try_cmp(right)?.is_eq() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn separate_ports(&self, _other: &Self, _domain: TopologyDomain) -> bool {
        false
    }

    fn compare_x(&self, other: &Self) -> Result<Ordering> {
        self.cartesian_coordinates()[0].try_cmp(&other.cartesian_coordinates()[0])
    }

    fn on_chord(&self, ends: [&Self; 2], _domain: TopologyDomain) -> Result<bool> {
        let ends = ends.map(|point| point.cartesian_coordinates().clone());
        let fraction = project_rational_segment(&ends, self.cartesian_coordinates())?;
        let expected = interpolate_rational_segment(&ends, &fraction)?;
        for (actual, expected) in self.cartesian_coordinates().iter().zip(&expected) {
            if !actual.try_cmp(expected)?.is_eq() {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn incident_port(&self, _other: &Self, _domain: TopologyDomain) -> Option<Self> {
        None
    }

    fn endpoint_hint(&self, end: bool) -> Self::Hint {
        ChordFraction {
            parameter: if end {
                ExactRational::one()
            } else {
                ExactRational::zero()
            },
        }
    }

    fn chord_fraction(
        _ends: [&Self; 2],
        hint: &Self::Hint,
        _domain: TopologyDomain,
    ) -> Result<f64> {
        // This is a seed in the existing native sampler's f64 namespace.
        // Final source-field fractions remain independent and rational.
        hint.parameter.round()
    }

    fn admit(
        admission: &TargetAdmission,
        ports: &[MappedPort<Self::Coordinates>],
        vertices: &[Option<u32>],
        edges: &[MappedEdge],
        reference: &RegionReference,
    ) -> Result<MappedAttempt<AdmittedRegion, Self::Hint>> {
        use crate::geometry::embedding_completion::mapped::plane::{
            admit_plane_rational_known_exterior, admit_regional_plane_rational,
        };
        match *admission {
            TargetAdmission::CurvePlane => Ok(
                match admit_curve_plane_rational(
                    ports,
                    vertices,
                    edges,
                    &mut crate::work::Unmetered,
                )? {
                    MappedAttempt::Admitted(()) => {
                        MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                    },
                    MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                },
            ),
            TargetAdmission::Plane { reverse_native } => Ok(
                match admit_plane_rational_known_exterior(
                    ports,
                    vertices,
                    edges,
                    reference.cells(),
                    reverse_native,
                    &mut crate::work::Unmetered,
                )? {
                    MappedAttempt::Admitted(()) => {
                        MappedAttempt::Admitted(AdmittedRegion::Ordinary)
                    },
                    MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                },
            ),
            TargetAdmission::RegionalPlane { reverse_native } => {
                let occupied = reference
                    .occupied_faces()
                    .expect("regional admission retains original selected occupancy");
                Ok(
                    match admit_regional_plane_rational(
                        ports,
                        vertices,
                        edges,
                        reference.cells(),
                        occupied,
                        reverse_native,
                        &mut crate::work::Unmetered,
                    )? {
                        MappedAttempt::Admitted(publication) => {
                            MappedAttempt::Admitted(AdmittedRegion::RegionalPlane(publication))
                        },
                        MappedAttempt::Refine(requests) => MappedAttempt::Refine(requests),
                    },
                )
            },
            TargetAdmission::Chart { .. } | TargetAdmission::Spherical { .. } => {
                unreachable!("Cartesian position preparation requires an admitted planar target")
            },
        }
    }

    fn approximate<E: From<Error>, F: FnMut(f64) -> Result<Self, E>>(
        interval: [f64; 2],
        _domain: TopologyDomain,
        precision: &ConversionPrecision,
        interior_limit: usize,
        sample: F,
    ) -> Result<MappedSourceInterval<Self>, E> {
        try_approximate_mapped_interval(
            interval,
            precision.tolerance(),
            interior_limit,
            sample,
            |probe| {
                cartesian::probe_fits(
                    &probe,
                    precision.tolerance(),
                    |a, b| Frame::distance_squared(a, b, precision),
                    |xy, spacing| Frame::spacing_squared(xy, spacing, precision),
                )
                .map_err(E::from)
            },
        )
    }
}

/// Place date-line crossings on the original sampler clock, not on the
/// approximate target chord. The chart opening subsequently duplicates this
/// station with both literal seam spellings. Poles have their own incident
/// ports and are never inferred from longitude jumps.
pub(super) fn seam_stations(
    frame: crate::geographic::GeographicFrame,
    [start, end]: [&Point; 2],
    turns: Vec<f64>,
    mut sample: impl FnMut(f64) -> Result<Point>,
) -> Result<Vec<(f64, Point)>> {
    let mut cuts = Vec::new();
    let half = frame.longitude().half_period();
    let mut previous = (0.0, *start);
    for t in turns.into_iter().chain([1.0]) {
        let b = if t < 1.0 { sample(t)? } else { *end };
        let (mut lo, a) = previous;
        let mut hi = t;
        previous = (hi, b);
        if frame.is_pole_latitude(a.y) || frame.is_pole_latitude(b.y) {
            continue;
        }
        if frame.is_literal_seam(b.x) {
            if hi < 1.0 && !frame.is_literal_seam(a.x) {
                cuts.push((hi, b));
            }
            continue;
        }
        if frame.is_literal_seam(a.x) || !frame.longitude().edge_exceeds_half_period(a.x, b.x) {
            continue;
        }
        // Bisect in the original positive parameter's ordered bits. This
        // reaches even a cut next to zero in at most 62 evaluations.
        loop {
            let mid = f64::from_bits(lo.to_bits().midpoint(hi.to_bits()));
            if mid <= lo {
                let fraction = if lo > 0.0 { lo } else { hi };
                let point = sample(fraction)?;
                cuts.push((fraction, point.with_xy_raw(-half, point.y)));
                break;
            }
            let point = sample(mid)?;
            if frame.is_literal_seam(point.x) {
                cuts.push((mid, point));
                break;
            }
            if frame.longitude().edge_exceeds_half_period(a.x, point.x) {
                hi = mid;
            } else {
                lo = mid;
            }
        }
    }
    // An excursion with both endpoints on the cut needs a witness on
    // the actual intervening bank even at the loosest drawing tolerance.
    if cuts.len() >= 2 || frame.is_literal_seam(start.x) || frame.is_literal_seam(end.x) {
        let mut stations = Vec::with_capacity(cuts.len());
        let mut last = frame.is_literal_seam(start.x).then_some(0.0_f64);
        for (t, point) in cuts.into_iter().chain([(1.0, *end)]) {
            if let Some(lo) = last
                && frame.is_literal_seam(point.x)
            {
                let mid = lo.midpoint(t);
                if mid > lo && mid < t {
                    let witness = sample(mid)?;
                    if !frame.is_literal_seam(witness.x) {
                        stations.push((mid, witness));
                    }
                }
            }
            last = Some(t);
            if t < 1.0 {
                stations.push((t, point));
            }
        }
        return Ok(stations);
    }
    Ok(cuts)
}
