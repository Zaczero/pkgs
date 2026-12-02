//! Finite-success and ordinary static/fixed-epoch native datum group bounds.
//!
//! The captured sequence and resolved native matrix own the transformation.
//! Angular containment survives an unavailable tight Cartesian inverse box.
//! Ordinary domain and bank facts additionally require the near-surface law
//! and its derivative. Heights come only from the actual horizontal execution
//! policy; original physical Z stays separate.

use super::projection_range::sin_cos_bounds;
use super::{Kernel, NativeWalk, Stage, StageProgram};
use crate::crs::StageEvent;
use crate::geometry::interval::Interval;

/// One complete captured datum group's kernel output and source-cover allowance.
pub(super) struct DatumRange {
    pub(super) image: [Interval; 3],
    /// Infinite allowances retain the whole input when only angular containment
    /// is available; a wrapped longitude is never a literal displacement.
    pub(super) displacement: [f64; 2],
    /// Ordinary numerical XY domain, independently of geometric bank regularity.
    pub(super) domain_admitted: bool,
    pub(super) regular: bool,
}

impl DatumRange {
    /// Native finite atan2/atan/pole outputs without a tight near-surface law.
    ///
    /// The Cartesian rectangle can contain origin even when the actual surface
    /// does not. This supplies no numerical-success, continuity or height claim.
    fn angular_containment() -> Self {
        let pi = std::f64::consts::PI;
        let pole = std::f64::consts::FRAC_PI_2;
        Self {
            image: [
                Interval::from_bounds(-pi, pi),
                Interval::from_bounds(-pole, pole),
                Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
            ],
            displacement: [f64::INFINITY; 2],
            domain_admitted: false,
            regular: false,
        }
    }
}

fn intersection(left: Interval, right: Interval) -> Option<Interval> {
    let lower = left.lower().max(right.lower());
    let upper = left.upper().min(right.upper());
    (lower <= upper).then(|| Interval::from_bounds(lower, upper))
}

/// Pull a native geodetic target through a bounded angular displacement.
///
/// Longitude displacement is on the circle. When multiple represented copies
/// meet the source bank, their rectangular hull is conservatively that bank;
/// a single copy retains ordinary local tightening. No inverse is executed.
pub(super) fn source_cover(
    input: [Interval; 2],
    target: [Interval; 2],
    displacement: [f64; 2],
) -> Option<[Interval; 2]> {
    let pi = std::f64::consts::PI;
    let pole = std::f64::consts::FRAC_PI_2;
    let longitude = intersection(target[0], Interval::from_bounds(-pi, pi))?;
    let latitude = intersection(target[1], Interval::from_bounds(-pole, pole))?;
    let latitude = if displacement[1].is_finite() {
        intersection(
            input[1],
            latitude.add(Interval::from_bounds(-displacement[1], displacement[1])),
        )?
    } else {
        input[1]
    };
    let longitude = if displacement[0].is_finite() {
        let expanded = longitude.add(Interval::from_bounds(-displacement[0], displacement[0]));
        let turns = input[0]
            .sub(expanded)
            .div(Interval::exact(std::f64::consts::TAU));
        let first = turns.lower().ceil();
        let last = turns.upper().floor();
        if first > last {
            return None;
        }
        if first.is_finite() && crate::geometry::same_topological_coordinate(first, last) {
            intersection(
                input[0],
                expanded.add(Interval::exact(first).mul(Interval::exact(std::f64::consts::TAU))),
            )?
        } else {
            input[0]
        }
    } else {
        input[0]
    };
    Some([longitude, latitude])
}

/// A resolved native three-coordinate affine at one admitted time, including direction.
struct Helmert {
    rows: [HelmertRow; 3],
}

#[derive(Clone, Copy)]
struct HelmertRow {
    coefficients: [Interval; 3],
    offset: Interval,
}

const fn identity_matrix() -> [[f64; 3]; 3] {
    [[1.0, 0.0, 0.0], [0.0, 1.0, 0.0], [0.0, 0.0, 1.0]]
}

const fn finite(value: Interval) -> bool {
    value.lower().is_finite() && value.upper().is_finite()
}

fn widen(value: Interval, absolute: f64) -> Interval {
    let margin = absolute + 512.0 * f64::EPSILON * (1.0 + value.abs_upper());
    Interval::from_bounds(
        (value.lower() - margin).next_down(),
        (value.upper() + margin).next_up(),
    )
}

fn absolute(value: Interval) -> Interval {
    Interval::from_bounds(
        if value.lower() <= 0.0 && value.upper() >= 0.0 {
            0.0
        } else {
            value.lower().abs().min(value.upper().abs())
        },
        value.abs_upper(),
    )
}

fn norm(values: &[Interval]) -> Interval {
    values
        .iter()
        .map(|&value| absolute(value))
        .fold(Interval::exact(0.0), |sum, value| sum.add(value.mul(value)))
        .sqrt()
}

fn angle(y: Interval, x: Interval) -> Option<Interval> {
    if !finite(x) || !finite(y) || x.lower() <= 0.0 && y.lower() <= 0.0 && y.upper() >= 0.0 {
        return None;
    }
    let corners = [
        y.lower().atan2(x.lower()),
        y.lower().atan2(x.upper()),
        y.upper().atan2(x.lower()),
        y.upper().atan2(x.upper()),
    ];
    Some(widen(
        Interval::from_bounds(
            corners.into_iter().fold(f64::INFINITY, f64::min),
            corners.into_iter().fold(f64::NEG_INFINITY, f64::max),
        ),
        1e-10,
    ))
}

impl Helmert {
    fn capture(stage: &Stage, time: Interval) -> Option<Self> {
        let Kernel::Helmert(parameters) = &stage.kernel else {
            return None;
        };
        Self::from_parameters(parameters, stage.key.direction, time)
    }

    /// Interpret the resolved native arithmetic branch in its actual direction.
    fn from_parameters(
        parameters: &proj_sys::GometryProjHelmert,
        direction: i32,
        time: Interval,
    ) -> Option<Self> {
        let time_dependent = parameters
            .translation_rate
            .iter()
            .chain(&parameters.rotation_rate)
            .chain(&parameters.scale[2..])
            .chain(&parameters.theta[2..])
            .any(|rate| *rate != 0.0);
        // Native updates the resolved xyz/rotation/matrix/scale cache before
        // execution at t_obs. A different or varying time cannot borrow it.
        let fixed_time = time.finite_singleton() == Some(parameters.observation_epoch);
        if parameters.flags & 4 != 0
            || time_dependent && !fixed_time
            || parameters
                .translation
                .iter()
                .chain(&parameters.reference)
                .chain(&parameters.matrix)
                .chain(&parameters.scale)
                .any(|value| !value.is_finite())
        {
            return None;
        }
        // Native bypasses reference subtraction/restoration in this exact
        // branch. In Molodensky-Badekas, the resolved translation already
        // contains that reference, so the generic affine formula is different.
        if parameters.flags & 1 != 0 && parameters.scale[1] == 0.0 {
            let matrix = identity_matrix().map(|row| row.map(Interval::exact));
            let offset = parameters
                .translation
                .map(|value| Interval::exact(if direction > 0 { value } else { -value }));
            let [x, y, z] = matrix;
            let [a, b, c] = offset;
            return Some(Self {
                rows: [(x, a), (y, b), (z, c)].map(|(coefficients, offset)| HelmertRow {
                    coefficients,
                    offset,
                }),
            });
        }
        let scale = Interval::exact(1.0)
            .add(Interval::exact(parameters.scale[1]).mul(Interval::exact(1e-6)));
        if scale.lower() <= 0.0 {
            return None;
        }
        let [a, b, c, d, e, f, g, h, i] = parameters.matrix;
        let rotation = if parameters.flags & 1 != 0 {
            identity_matrix()
        } else if direction > 0 {
            [[a, b, c], [d, e, f], [g, h, i]]
        } else {
            [[a, d, g], [b, e, h], [c, f, i]]
        };
        let [x, y, z] = rotation.map(|row| {
            row.map(|value| {
                if direction > 0 {
                    Interval::exact(value).mul(scale)
                } else {
                    Interval::exact(value).div(scale)
                }
            })
        });
        let ([a, b, c], displaced) = if direction > 0 {
            (parameters.translation, parameters.reference)
        } else {
            (parameters.reference, parameters.translation)
        };
        let rows = [(x, a), (y, b), (z, c)].map(|(coefficients, base)| {
            let offset = coefficients
                .iter()
                .zip(displaced)
                .fold(Interval::exact(base), |offset, (&coefficient, value)| {
                    offset.sub(coefficient.mul(Interval::exact(value)))
                });
            HelmertRow {
                coefficients,
                offset,
            }
        });
        Some(Self { rows })
    }

    fn image(&self, input: [Interval; 3]) -> [Interval; 3] {
        self.rows.map(|row| {
            widen(
                row.coefficients
                    .into_iter()
                    .zip(input)
                    .fold(row.offset, |sum, (coefficient, value)| {
                        sum.add(coefficient.mul(value))
                    }),
                0.0,
            )
        })
    }

    /// Bound the change in radius without treating the three input axes as
    /// independent positions on the ellipsoid.
    fn radial_change(&self, input: [Interval; 3]) -> f64 {
        let mut delta = [Interval::exact(0.0); 3];
        for (row, (record, out)) in self.rows.iter().zip(&mut delta).enumerate() {
            *out = record.coefficients.into_iter().zip(input).enumerate().fold(
                record.offset,
                |sum, (column, (coefficient, coordinate))| {
                    let identity = Interval::exact(if row == column { 1.0 } else { 0.0 });
                    sum.add(coefficient.sub(identity).mul(coordinate))
                },
            );
        }
        widen(norm(&delta), 0.0).upper()
    }

    fn derivative(&self, [[ax, ay], [bx, by], [cx, cy]]: [[Interval; 2]; 3]) -> [[Interval; 2]; 3] {
        self.rows.map(|row| {
            [[ax, bx, cx], [ay, by, cy]].map(|input| {
                row.coefficients
                    .into_iter()
                    .zip(input)
                    .fold(Interval::exact(0.0), |sum, (coefficient, derivative)| {
                        sum.add(coefficient.mul(derivative))
                    })
            })
        })
    }
}

/// Restrict this group to neutral Cartesian wrappers. Nonneutral preparation is
/// handled by other families rather than silently omitted from a group.
fn neutral(stage: &Stage) -> bool {
    let frame = stage.frame;
    frame.has_identity_phase == 0
        && frame.central_meridian == 0.0
        && frame.prime_meridian == 0.0
        && frame.false_x == 0.0
        && frame.false_y == 0.0
        && frame.false_z == 0.0
        && matches!(
            (
                frame.to_metre,
                frame.from_metre,
                frame.vertical_to_metre,
                frame.vertical_from_metre
            ),
            (1.0, 1.0, 1.0, 1.0)
        )
        && stage.flags & super::linear::GEOCENTRIC_LATITUDE == 0
}

/// Find a complete ordinary native group starting at its forward-cart Kernel.
/// No intervening step, omission or nested child is skipped.
fn group(events: NativeWalk<'_>) -> Option<(&Stage, &Stage, &Stage)> {
    let events = events.get_range(0..10)?;
    let cart = events.first()?;
    let first = cart.stage;
    let middle = events.get(3)?.stage;
    let last = events.get(7)?.stage;
    if !matches!(first.kernel, Kernel::Cartesian)
        || first.key.direction <= 0
        || !matches!(middle.kernel, Kernel::Helmert(_))
        || !matches!(last.kernel, Kernel::Cartesian)
        || last.key.direction >= 0
        || ![first, middle, last].into_iter().all(neutral)
    {
        return None;
    }
    let expected = [
        (first, StageEvent::Kernel),
        (first, StageEvent::KernelOutput),
        (first, StageEvent::Leave),
        (middle, StageEvent::Enter),
        (middle, StageEvent::Kernel),
        (middle, StageEvent::KernelOutput),
        (middle, StageEvent::Leave),
        (last, StageEvent::Enter),
        (last, StageEvent::Kernel),
        (last, StageEvent::KernelOutput),
    ];
    events
        .iter()
        .zip(expected)
        .all(|(event, (stage, phase))| {
            std::ptr::eq(event.stage, stage) && event.phase == phase && event.depth == cart.depth
        })
        .then_some((first, middle, last))
}

fn ellipsoid(stage: &Stage) -> Option<(Interval, Interval)> {
    let frame = stage.frame;
    (frame.semi_major.is_finite()
        && frame.semi_major > 0.0
        && (0.0..=0.02).contains(&frame.eccentricity_squared))
    .then(|| {
        (
            Interval::exact(frame.semi_major),
            Interval::exact(frame.eccentricity_squared),
        )
    })
}

/// Height-zero ellipsoid surface and its two coordinate derivatives.
fn cartesian(
    a: Interval,
    es: Interval,
    input: [Interval; 4],
) -> Option<([Interval; 3], [[Interval; 2]; 3])> {
    if input[2] != Interval::exact(0.0)
        || !finite(input[0])
        || !finite(input[1])
        || input[1].abs_upper() > std::f64::consts::FRAC_PI_2
    {
        return None;
    }
    let [sl, cl] = sin_cos_bounds(input[0])?;
    let [sp, cp] = sin_cos_bounds(input[1])?;
    let one = Interval::exact(1.0);
    let denominator = one.sub(es.mul(sp.mul(sp)));
    let n = a.div(denominator.sqrt());
    let dn = n.mul(es).mul(sp).mul(cp).div(denominator);
    let radial = n.mul(cp);
    let vertical = n.mul(one.sub(es));
    let image = [radial.mul(cl), radial.mul(sl), vertical.mul(sp)];
    let d_radial = dn.mul(cp).sub(n.mul(sp));
    Some((image.map(|axis| widen(axis, 0.0)), [
        [radial.mul(sl).neg(), d_radial.mul(cl)],
        [radial.mul(cl), d_radial.mul(sl)],
        [
            Interval::exact(0.0),
            one.sub(es).mul(dn.mul(sp).add(n.mul(cp))),
        ],
    ]))
}

/// Ordinary near-surface geodetic inverse enclosure and derivative.
///
/// The fixed-point interval encloses the geometric normal projection. Native
/// uses Bowring plus its height branch; a 1e-10-radian ordinary evaluation margin
/// covers that practical realization without turning it into a second executor.
fn geodetic(
    a: Interval,
    es: Interval,
    xyz: [Interval; 3],
    radial_shell: Interval,
) -> Option<([Interval; 3], [[Interval; 3]; 2])> {
    let p = norm(&xyz[..2]);
    let r = intersection(norm(&xyz), radial_shell)?;
    let b = a.mul(Interval::exact(1.0).sub(es).sqrt());
    // Signed distance in the near-surface normal band is bounded by
    // signed distance to the enclosing and inscribed balls, respectively.
    let height = Interval::from_bounds(
        (r.lower() - a.upper()).next_down(),
        (r.upper() - b.lower()).next_up(),
    );
    if p.lower() <= a.upper() / 4.0 || height.abs_upper() > a.lower() / 100.0 {
        return None;
    }
    let longitude = angle(xyz[1], xyz[0])?;
    let pole = std::f64::consts::FRAC_PI_2;
    let mut latitude = Interval::from_bounds(-pole, pole);
    loop {
        let [sin, _] = sin_cos_bounds(latitude)?;
        let n = a.div(Interval::exact(1.0).sub(es.mul(sin.mul(sin))).sqrt());
        let next = angle(xyz[2].add(es.mul(n).mul(sin)), p)?;
        let next = Interval::from_bounds(
            latitude.lower().max(next.lower()),
            latitude.upper().min(next.upper()),
        );
        if next.lower() > next.upper() {
            return None;
        }
        if next == latitude {
            break;
        }
        latitude = next;
    }
    let [sl, cl] = sin_cos_bounds(longitude)?;
    let [sp, cp] = sin_cos_bounds(latitude)?;
    let one = Interval::exact(1.0);
    let denominator = one.sub(es.mul(sp.mul(sp)));
    let n = a.div(denominator.sqrt());
    let m = n.mul(one.sub(es)).div(denominator);
    let parallel = n.add(height).mul(cp);
    let meridian = m.add(height);
    if parallel.lower() <= 0.0 || meridian.lower() <= 0.0 {
        return None;
    }
    Some(([longitude, latitude, height], [
        [
            sl.neg().div(parallel),
            cl.div(parallel),
            Interval::exact(0.0),
        ],
        [
            sp.mul(cl).neg().div(meridian),
            sp.mul(sl).neg().div(meridian),
            cp.div(meridian),
        ],
    ]))
}

impl StageProgram<'_, '_> {
    /// Bound the ten-occurrence datum group at the start of a complete capture subwalk.
    pub(super) fn datum_group(events: NativeWalk<'_>, input: [Interval; 4]) -> Option<DatumRange> {
        let (source, helmert, target) = group(events)?;
        let (a, es) = ellipsoid(source)?;
        let (target_a, target_es) = ellipsoid(target)?;
        let helmert = Helmert::capture(helmert, input[3])?;
        let (xyz, derivative) = cartesian(a, es, input)?;
        // The heightless source is between its polar and equatorial radii.
        // The reverse triangle inequality transports that shell through the
        // captured affine independently of the rectangular XYZ enclosure.
        let b = a.mul(Interval::exact(1.0).sub(es).sqrt());
        let radial_shell = widen(
            Interval::from_bounds(b.lower(), a.upper()),
            helmert.radial_change(xyz),
        );
        let Some((image, inverse)) =
            geodetic(target_a, target_es, helmert.image(xyz), radial_shell)
        else {
            return Some(DatumRange::angular_containment());
        };
        let derivative = helmert.derivative(derivative);
        let jacobian = inverse.map(|row| {
            row.into_iter().zip(derivative).fold(
                [Interval::exact(0.0); 2],
                |[x, y], (coefficient, [dx, dy])| {
                    [x.add(coefficient.mul(dx)), y.add(coefficient.mul(dy))]
                },
            )
        });
        let mut loss = 0.0_f64;
        let mut affine_loss = 0.0_f64;
        for (row, output) in jacobian.into_iter().enumerate() {
            loss = loss.max(
                output
                    .into_iter()
                    .enumerate()
                    .map(|(column, derivative)| {
                        derivative
                            .sub(Interval::exact(if row == column { 1.0 } else { 0.0 }))
                            .abs_upper()
                    })
                    .sum::<f64>(),
            );
        }
        for (row, record) in helmert.rows.iter().enumerate() {
            affine_loss = affine_loss.max(
                record
                    .coefficients
                    .iter()
                    .enumerate()
                    .map(|(column, coefficient)| {
                        coefficient
                            .sub(Interval::exact(if row == column { 1.0 } else { 0.0 }))
                            .abs_upper()
                    })
                    .sum::<f64>(),
            );
        }
        let translation = norm(&helmert.rows.map(|row| row.offset)).upper();
        // Compare with the target ellipsoid at the same source angles, then
        // bound its near-surface normal projection's angular displacement.
        let ellipsoid_difference = 3.0
            * (a.sub(target_a).abs_upper()
                + a.upper().max(target_a.upper()) * es.sub(target_es).abs_upper());
        let spatial = 3.0_f64.sqrt() * affine_loss * a.upper() + translation + ellipsoid_difference;
        let angular = (2.0 * spatial / target_a.lower()).next_up();
        let latitude_limit = input[1].abs_upper() + angular;
        if latitude_limit >= std::f64::consts::FRAC_PI_2 {
            return Some(DatumRange::angular_containment());
        }
        let displacement = [
            (angular / latitude_limit.cos() + 1e-10).next_up(),
            (angular + 1e-10).next_up(),
        ];
        Some(DatumRange {
            image,
            displacement,
            domain_admitted: true,
            regular: loss.is_finite() && loss + 512.0 * f64::EPSILON < 1.0,
        })
    }

    /// Requalify the complete common input bank through the same captured group.
    pub(super) fn datum_bank(&self, stage: &Stage, input: [Interval; 4]) -> bool {
        let Some(events) = self.conditional_walk(stage) else {
            return false;
        };
        let Some((index, _)) = events
            .stages_in_phase(StageEvent::Kernel)
            .find(|(_, other)| std::ptr::eq(*other, stage))
        else {
            return false;
        };
        Self::datum_group(events.split_at(index).1, input).is_some_and(|facts| facts.regular)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn datum_cover_keeps_both_closed_banks_and_tightens_a_single_copy() {
        let pi = std::f64::consts::PI;
        let latitude = Interval::from_bounds(-0.1, 0.1);
        for sign in [-1.0, 1.0] {
            let source = Interval::from_bounds(sign * pi - 1e-4, sign * pi + 1e-4);
            let target = Interval::exact(-sign * pi);
            let cover = source_cover([source, latitude], [target, Interval::exact(0.0)], [
                2e-5, 1e-5,
            ])
            .unwrap();
            assert!(cover[0].lower() <= sign * pi && sign * pi <= cover[0].upper());
            assert!(cover[0].upper() - cover[0].lower() < 5e-5);
            assert!(cover[1].lower() <= 0.0 && cover[1].upper() >= 0.0);
        }
        let cover = source_cover(
            [Interval::from_bounds(-pi, pi), latitude],
            [Interval::exact(pi), Interval::exact(0.0)],
            [2e-5, 1e-5],
        )
        .unwrap();
        assert_eq!(cover[0], Interval::from_bounds(-pi, pi));
        assert!(
            source_cover(
                [Interval::from_bounds(-pi, pi), latitude],
                [Interval::exact(2.0 * pi), Interval::exact(0.0)],
                [f64::INFINITY; 2],
            )
            .is_none(),
            "a periodic preimage does not make a nonnative target longitude attainable"
        );
    }

    #[test]
    fn native_translation_shortcut_ignores_the_resolved_nonzero_reference() {
        // Molodensky-Badekas incorporates its reference into resolved xyz.
        // Pinned helmert.cpp's no-rotation/zero-scale branch uses +/-xyz
        // directly rather than the general (input-reference) formula.
        let parameters = proj_sys::GometryProjHelmert {
            translation: [1_000_003.0, -1_999_996.0, 3_000_005.0],
            base_translation: [1_000_003.0, -1_999_996.0, 3_000_005.0],
            translation_rate: [0.0; 3],
            rotation: [0.0; 3],
            base_rotation: [0.0; 3],
            rotation_rate: [0.0; 3],
            reference: [1_000_000.0, -2_000_000.0, 3_000_000.0],
            matrix: [1.0, 0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 1.0],
            scale: [0.0; 3],
            theta: [0.0; 3],
            epoch: 0.0,
            observation_epoch: 0.0,
            flags: 1,
        };
        let input = [10.0, 20.0, 30.0].map(Interval::exact);
        for (direction, expected) in [
            (1, [1_000_013.0, -1_999_976.0, 3_000_035.0]),
            (-1, [-999_993.0, 2_000_016.0, -2_999_975.0]),
        ] {
            let map = Helmert::from_parameters(
                &parameters,
                direction,
                Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY),
            )
            .unwrap();
            for (range, expected) in map.image(input).iter().zip(expected) {
                assert!(range.lower() <= expected && expected <= range.upper());
                assert!(
                    range.upper() - range.lower() < 1e-4,
                    "the range must distinguish ignoring the reference from subtracting it",
                );
            }
        }
    }
}
