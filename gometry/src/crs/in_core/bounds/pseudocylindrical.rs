//! Native pseudocylindrical maps with linear latitude and latitude-dependent width.
//!
//! Constructor coefficients describe the actual Eckert/Putnins/Wagner/Kavrayskiy
//! callbacks. Native asqrt clamping and Eckert V's inverse multipliers remain
//! execution-profile facts, independent of an ordinary coordinate bank.

use super::latitude::{POLE, widen};
use super::{ProjectionImage, sin_cos_bounds};
use crate::geometry::interval::Interval;

/// Actual native width algorithm and inverse arithmetic.
#[derive(Clone, Copy)]
enum Width {
    SquareRoot {
        offset: f64,
        squared_latitude: f64,
    },
    LinearAbs {
        slope: f64,
    },
    Cosine {
        inverse: [f64; 2],
    },
    /// Actual unclamped 1-A*phi*phi width.
    Quadratic {
        squared_latitude: f64,
    },
    /// Actual A-B*sqrt(1+D*phi*phi), with plain sqrt and no asqrt clamp.
    RootDifference {
        offset: f64,
        multiplier: f64,
        squared_latitude: f64,
    },
    /// Native shifted cosine, with an explicit inverse numerator multiplier.
    ShiftedCosine {
        offset: f64,
        inverse_multiplier: f64,
    },
}

/// Constructor-backed X/Y scales and its native width profile.
#[derive(Clone, Copy)]
pub(in crate::crs) struct Pseudocylindrical {
    scale: [f64; 2],
    width: Width,
}

impl Pseudocylindrical {
    /// Decode only copied actual callback coefficients.
    pub(in crate::crs) fn capture(raw: proj_sys::GometryProjPseudocylindrical) -> Option<Self> {
        if !raw
            .scale
            .into_iter()
            .all(|value| value.is_finite() && value > 0.0)
        {
            return None;
        }
        let width = match raw.profile {
            0 if raw.parameters[0].is_finite()
                && raw.parameters[1].is_finite()
                && raw.parameters[1] >= 0.0 =>
            {
                Width::SquareRoot {
                    offset: raw.parameters[0],
                    squared_latitude: raw.parameters[1],
                }
            },
            1 if raw.parameters[0].is_finite() && raw.parameters[0] >= 0.0 => Width::LinearAbs {
                slope: raw.parameters[0],
            },
            2 if raw
                .parameters
                .iter()
                .take(2)
                .all(|value| value.is_finite() && *value > 0.0) =>
            {
                Width::Cosine {
                    inverse: [raw.parameters[0], raw.parameters[1]],
                }
            },
            3 if raw.parameters[0].is_finite() && raw.parameters[0] >= 0.0 => Width::Quadratic {
                squared_latitude: raw.parameters[0],
            },
            4 if raw
                .parameters
                .into_iter()
                .all(|value| value.is_finite() && value > 0.0) =>
            {
                Width::RootDifference {
                    offset: raw.parameters[0],
                    multiplier: raw.parameters[1],
                    squared_latitude: raw.parameters[2],
                }
            },
            5 if raw.parameters[0].is_finite()
                && raw.parameters[1].is_finite()
                && raw.parameters[1] > 0.0 =>
            {
                Width::ShiftedCosine {
                    offset: raw.parameters[0],
                    inverse_multiplier: raw.parameters[1],
                }
            },
            _ => return None,
        };
        Some(Self {
            scale: raw.scale,
            width,
        })
    }

    fn width(&self, phi: Interval) -> Option<Interval> {
        let absolute = Interval::from_bounds(
            if phi.contains_zero() {
                0.0
            } else {
                phi.lower().abs().min(phi.upper().abs())
            },
            phi.abs_upper(),
        );
        Some(widen(match self.width {
            Width::SquareRoot {
                offset,
                squared_latitude,
            } => {
                let argument = Interval::exact(1.0).sub(
                    Interval::exact(squared_latitude)
                        .mul(absolute)
                        .mul(absolute),
                );
                // Native asqrt returns zero for any nonpositive argument.
                Interval::exact(offset).add(
                    Interval::from_bounds(argument.lower().max(0.0), argument.upper().max(0.0))
                        .sqrt(),
                )
            },
            Width::LinearAbs { slope } => {
                Interval::exact(1.0).sub(absolute.mul(Interval::exact(slope)))
            },
            Width::Cosine { .. } => Interval::exact(1.0).add(sin_cos_bounds(phi)?[1]),
            Width::ShiftedCosine { offset, .. } => {
                Interval::exact(offset).add(sin_cos_bounds(phi)?[1])
            },
            Width::Quadratic { squared_latitude } => Interval::exact(1.0).sub(
                Interval::exact(squared_latitude)
                    .mul(absolute)
                    .mul(absolute),
            ),
            Width::RootDifference {
                offset,
                multiplier,
                squared_latitude,
            } => Interval::exact(offset).sub(
                Interval::exact(multiplier).mul(
                    Interval::exact(1.0)
                        .add(
                            Interval::exact(squared_latitude)
                                .mul(absolute)
                                .mul(absolute),
                        )
                        .sqrt(),
                ),
            ),
        }))
    }

    fn inverse_latitude(&self, y: Interval) -> Interval {
        match self.width {
            Width::Cosine { inverse } => y.mul(Interval::exact(inverse[1])),
            Width::SquareRoot { .. }
            | Width::LinearAbs { .. }
            | Width::Quadratic { .. }
            | Width::ShiftedCosine { .. }
            | Width::RootDifference { .. } => y.div(Interval::exact(self.scale[1])),
        }
    }

    /// Directional image, preserving denominator failure and finite native arithmetic.
    pub(in crate::crs) fn image(
        &self,
        direction: i32,
        input: [Interval; 4],
    ) -> Option<ProjectionImage> {
        if !finite([input[0], input[1]]) {
            return None;
        }
        let phi = if direction > 0 {
            input[1]
        } else {
            self.inverse_latitude(input[1])
        };
        if !phi.lower().is_finite() || !phi.upper().is_finite() {
            return None;
        }
        if direction > 0 && phi.abs_upper() > POLE {
            return None;
        }
        let width = self.width(phi)?;
        let x = if direction > 0 {
            match self.width {
                Width::Cosine { .. } => Interval::exact(self.scale[0]).mul(width).mul(input[0]),
                Width::SquareRoot { .. }
                | Width::LinearAbs { .. }
                | Width::Quadratic { .. }
                | Width::ShiftedCosine { .. }
                | Width::RootDifference { .. } => {
                    Interval::exact(self.scale[0]).mul(input[0]).mul(width)
                },
            }
        } else {
            match self.width {
                Width::Cosine { inverse } => Interval::exact(inverse[0]).mul(input[0]).div(width),
                Width::ShiftedCosine {
                    inverse_multiplier, ..
                } => Interval::exact(inverse_multiplier).mul(input[0]).div(width),
                Width::SquareRoot { .. }
                | Width::LinearAbs { .. }
                | Width::Quadratic { .. }
                | Width::RootDifference { .. } => {
                    input[0].div(Interval::exact(self.scale[0]).mul(width))
                },
            }
        };
        let xy = [
            widen(x),
            widen(if direction > 0 {
                Interval::exact(self.scale[1]).mul(phi)
            } else {
                phi
            }),
        ];
        let domain =
            finite(xy) && phi.abs_upper() <= POLE && (direction > 0 || !width.contains_zero());
        let longitude = if direction > 0 { input[0] } else { xy[0] };
        let bank = domain && phi.abs_upper() < POLE && longitude.abs_upper() < std::f64::consts::PI;
        let reversed = if width.lower() > 0.0 {
            Some(false)
        } else if width.upper() < 0.0 {
            Some(true)
        } else {
            None
        };
        Some(ProjectionImage {
            xy,
            reversed: reversed.filter(|_| bank),
            domain_admitted: domain,
        })
    }

    /// Restrict latitude first, then bound its actual longitudinal width.
    pub(in crate::crs) fn source_cover(
        &self,
        direction: i32,
        input: [Interval; 4],
        target: [Interval; 2],
    ) -> Option<[Interval; 2]> {
        if !finite([input[0], input[1]]) || !finite(target) {
            return None;
        }
        if direction > 0 {
            if input[1].abs_upper() > POLE {
                return None;
            }
            let phi = widen(widen(target[1]).div(Interval::exact(self.scale[1])));
            let low = phi.lower().max(input[1].lower());
            let high = phi.upper().min(input[1].upper());
            if low > high {
                return Some([input[0], phi]);
            }
            let width = self.width(Interval::from_bounds(low, high))?;
            let longitude = if width.contains_zero() {
                input[0]
            } else {
                widen(target[0]).div(Interval::exact(self.scale[0]).mul(width))
            };
            Some([widen(longitude), phi])
        } else {
            let phi = widen(target[1]);
            let width = self.width(phi)?;
            let xy = match self.width {
                Width::Cosine { inverse } => [
                    widen(target[0]).mul(width).div(Interval::exact(inverse[0])),
                    phi.div(Interval::exact(inverse[1])),
                ],
                Width::ShiftedCosine {
                    inverse_multiplier, ..
                } => [
                    widen(target[0])
                        .mul(width)
                        .div(Interval::exact(inverse_multiplier)),
                    phi.mul(Interval::exact(self.scale[1])),
                ],
                Width::SquareRoot { .. }
                | Width::LinearAbs { .. }
                | Width::Quadratic { .. }
                | Width::RootDifference { .. } => [
                    widen(target[0]).mul(Interval::exact(self.scale[0]).mul(width)),
                    phi.mul(Interval::exact(self.scale[1])),
                ],
            };
            Some(xy.map(widen))
        }
    }
}

fn finite(value: [Interval; 2]) -> bool {
    value
        .into_iter()
        .all(|axis| axis.lower().is_finite() && axis.upper().is_finite())
}
