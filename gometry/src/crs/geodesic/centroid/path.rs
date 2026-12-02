//! Source-curve normal directions and scaled differentials for physical moments.
//!
//! Affine paths retain the literal or admitted Chart longitude branch. Normal
//! arcs reuse their source-conditioned basis. Differences from a ring anchor
//! are evaluated before subtracting rounded unit directions.

use super::{
    ExactDyadic, GeographicFrame, GeometryErrorKind, Point, Result, TopologyDomain, Unmetered,
    geodetic, numerical_failure, round_ratio,
};
use crate::geometry::ExactRational;

/// A differential in unit normal coordinates, per factored angular rate.
pub(super) struct Sample {
    /// Geodetic unit-normal direction on the retained source curve.
    pub(super) normal: [f64; 3],
    /// Normal derivative per radian of the factored angular travel.
    pub(super) tangent: [f64; 3],
    /// Normal direction minus the original ring or line anchor.
    pub(super) offset: [f64; 3],
}

/// Original curve with a positive angular scale retained outside quadrature.
pub(super) struct Path {
    /// Positive radians per complete source parameter interval.
    pub(super) scale: ExactDyadic,
    curve: Curve,
}

enum Curve {
    Affine {
        latitude: super::super::affine_latitude::AffineLatitude,
        longitude: f64,
        longitude_rate: f64,
        rates: [f64; 2],
        anchor: [f64; 2],
        delta: [f64; 2],
    },
    Normal {
        arc: crate::geographic::NormalArc,
        angle: f64,
        start_offset: [f64; 3],
    },
}

/// Analytic parallel primitives, including literal full longitude turns.
pub(super) struct Parallel {
    /// Complete signed source travel in radians, before binary64 rounding.
    pub(super) travel: ExactDyadic,
    /// Endpoint travel on the minor branch; complete turns integrate to zero
    /// in the horizontal position components.
    pub(super) residual: ExactDyadic,
    /// Mean cosine/sine of longitude on that endpoint branch.
    pub(super) longitude_mean: [f64; 2],
    /// Sine/cosine of the constant geodetic latitude.
    pub(super) latitude: [f64; 2],
}

/// Return endpoint primitives only when the source curve is an affine parallel.
#[expect(
    clippy::float_cmp,
    reason = "analytic parallels require exactly equal original latitudes"
)]
pub(super) fn parallel(
    frame: GeographicFrame,
    domain: TopologyDomain,
    records: &[Point; 2],
) -> Result<Option<Parallel>> {
    let [start, end] = *records;
    if matches!(domain, TopologyDomain::Spherical(_)) || start.y != end.y {
        return Ok(None);
    }
    let travel = longitude_extent(frame, domain, records)?;
    let residual = longitude_extent(frame, TopologyDomain::Chart(frame), records)?;
    let half = 0.5 * ExactRational::from_dyadic(residual.clone()).round()?;
    // sin(x)/x differs from one by at most epsilon/6 in this interval.
    let sinc = if half.abs() <= f64::EPSILON.sqrt() {
        1.0
    } else {
        half.sin() / half
    };
    let (longitude, _) = geodetic(frame, start);
    let (sine, cosine) = super::super::sincos_degrees(longitude, half.to_degrees());
    let latitude =
        super::super::affine_latitude::AffineLatitude::from_admitted(frame, start.y, end.y);
    let latitude = latitude.sincos::<false>(0.0).into();
    Ok(Some(Parallel {
        travel,
        residual,
        longitude_mean: [sinc * cosine, sinc * sine],
        latitude,
    }))
}

impl Path {
    pub(super) fn new(
        frame: GeographicFrame,
        domain: TopologyDomain,
        records: &[Point; 2],
        anchor: Point,
    ) -> Result<Option<Self>> {
        let [start, end] = *records;
        if matches!(domain, TopologyDomain::Spherical(_)) {
            let Some(arc) = crate::geographic::NormalArc::from_admitted(frame, records)? else {
                return Ok(None);
            };
            let scale = arc.angle().clone();
            let angle = ExactRational::from_dyadic(scale.clone()).round()?;
            return Ok(Some(Self {
                scale,
                curve: Curve::Normal {
                    arc,
                    angle,
                    start_offset: normal_offset(frame, anchor, start)?,
                },
            }));
        }
        let latitude =
            super::super::affine_latitude::AffineLatitude::from_admitted(frame, start.y, end.y);
        let longitude_extent = longitude_extent(frame, domain, records)?;
        let latitude_extent = ExactDyadic::from_f64(latitude.end())
            .try_subtract(ExactDyadic::from_f64(latitude.start()))?
            .try_product(&ExactDyadic::from_f64(latitude.signed_unit()))?;
        let Some((scale, _)) = super::super::chart_edge::derivatives::normalize_angular_rates(
            longitude_extent.clone(),
            latitude_extent.clone(),
            &mut Unmetered,
        )?
        else {
            return Ok(None);
        };
        let rates = [
            round_ratio(&longitude_extent, &scale)?,
            round_ratio(&latitude_extent, &scale)?,
        ];
        let longitude_rate = ExactRational::from_dyadic(longitude_extent).round()?;
        if unresolved_phase(longitude_rate) {
            return Err(numerical_failure());
        }
        let (longitude, _) = geodetic(frame, start);
        let (anchor_longitude, anchor_latitude) = geodetic(frame, anchor);
        Ok(Some(Self {
            scale,
            curve: Curve::Affine {
                latitude,
                longitude: longitude.to_radians(),
                longitude_rate,
                rates,
                anchor: [anchor_longitude.to_radians(), anchor_latitude.to_radians()],
                delta: angular_offset(frame, anchor, start)?,
            },
        }))
    }

    pub(super) fn sample(&self, parameter: f64) -> Sample {
        match &self.curve {
            Curve::Normal {
                arc,
                angle,
                start_offset,
            } => {
                let offset = (parameter - 0.5) * angle;
                let (normal, tangent) = arc.differential(offset);
                let [dx, dy, dz] = arc.displacement(-0.5 * angle, offset);
                let &[x, y, z] = start_offset;
                Sample {
                    normal,
                    tangent,
                    offset: [x + dx, y + dy, z + dz],
                }
            },
            Curve::Affine {
                latitude,
                longitude,
                longitude_rate,
                rates,
                anchor,
                delta,
            } => {
                let lambda = longitude + parameter * longitude_rate;
                let (sl, cl) = lambda.sin_cos();
                let (sp, cp) = latitude.sincos::<false>(parameter);
                let [dl, dp] = *rates;
                let &[delta_lon, delta_lat] = delta;
                Sample {
                    normal: [cp * cl, cp * sl, sp],
                    tangent: [
                        -sp * cl * dp - cp * sl * dl,
                        -sp * sl * dp + cp * cl * dl,
                        cp * dp,
                    ],
                    offset: offset_from_angles(
                        *anchor,
                        [
                            delta_lon + parameter * longitude_rate,
                            delta_lat + parameter * latitude.radians_rate(),
                        ],
                        [sp, cp],
                    ),
                }
            },
        }
    }
}

/// Signed angular travel of the original affine longitude branch.
pub(super) fn longitude_extent(
    frame: GeographicFrame,
    domain: TopologyDomain,
    records: &[Point; 2],
) -> Result<ExactDyadic> {
    let [start, end] = *records;
    let axis = frame.longitude();
    let extent = if matches!(domain, TopologyDomain::Chart(_)) {
        let retained = axis
            .chart_connection(start.x, end.x)
            .map_err(|error| GeometryErrorKind::message(error.to_string()))?
            .retained();
        let [first, last] = retained.endpoints();
        ExactDyadic::from_f64(last.get())
            .try_subtract(ExactDyadic::from_f64(first.get()))?
            .try_add(
                ExactDyadic::from_i64(retained.periods())
                    .try_product(&ExactDyadic::from_f64(axis.period()))?,
            )?
    } else {
        ExactDyadic::from_f64(end.x).try_subtract(ExactDyadic::from_f64(start.x))?
    };
    extent.try_product(&ExactDyadic::from_f64(
        axis.radians_per_unit() * frame.longitude_orientation_sign(),
    ))
}

/// Binary64 source parameters cannot resolve the oscillatory longitude phase
/// once their rounding alone spans a radian. Parallel integrals use endpoint
/// primitives instead; unresolved nonparallel sampling is a numerical failure.
pub(super) fn unresolved_phase(rate: f64) -> bool {
    !rate.is_finite() || rate.abs() * f64::EPSILON >= 1.0
}

fn angular_offset(frame: GeographicFrame, start: Point, end: Point) -> Result<[f64; 2]> {
    let axis = frame.longitude();
    let first = axis
        .canonicalize(start.x)
        .expect("admitted moment anchor longitude");
    let last = axis
        .canonicalize(end.x)
        .expect("admitted moment source longitude");
    let longitude = ExactDyadic::from_f64(last.get())
        .try_subtract(ExactDyadic::from_f64(first.get()))?
        .try_product(&ExactDyadic::from_f64(
            axis.radians_per_unit() * frame.longitude_orientation_sign(),
        ))?;
    let latitude = ExactDyadic::from_f64(end.y)
        .try_subtract(ExactDyadic::from_f64(start.y))?
        .try_product(&ExactDyadic::from_f64(
            frame.latitude_radians_per_unit() * frame.latitude_orientation_sign(),
        ))?;
    Ok([
        ExactRational::from_dyadic(longitude).round()?,
        ExactRational::from_dyadic(latitude).round()?,
    ])
}

fn normal_offset(frame: GeographicFrame, anchor: Point, point: Point) -> Result<[f64; 3]> {
    let (longitude, latitude) = geodetic(frame, anchor);
    let (_, point_latitude) = geodetic(frame, point);
    let latitude_sin_cos = super::super::sincos_degrees(point_latitude, 0.0);
    Ok(offset_from_angles(
        [longitude.to_radians(), latitude.to_radians()],
        angular_offset(frame, anchor, point)?,
        latitude_sin_cos.into(),
    ))
}

fn offset_from_angles(
    [longitude, latitude]: [f64; 2],
    [dl, dp]: [f64; 2],
    [_, cp]: [f64; 2],
) -> [f64; 3] {
    let (sl0, cl0) = longitude.sin_cos();
    let (slm, clm) = (longitude + 0.5 * dl).sin_cos();
    let (spm, cpm) = (latitude + 0.5 * dp).sin_cos();
    let dl_half = (0.5 * dl).sin();
    let dp_half = (0.5 * dp).sin();
    let cosine_delta = -2.0 * slm * dl_half;
    let sine_delta = 2.0 * clm * dl_half;
    let latitude_cosine_delta = -2.0 * spm * dp_half;
    [
        cp * cosine_delta + cl0 * latitude_cosine_delta,
        cp * sine_delta + sl0 * latitude_cosine_delta,
        2.0 * cpm * dp_half,
    ]
}
