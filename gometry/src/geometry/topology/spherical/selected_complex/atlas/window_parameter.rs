//! Prescribed parallel roots on an existing homogeneous computational carrier.
//!
//! Latitude contacts need only a quadratic, not a general algebraic coordinate
//! system. Keep its root for incidence and interval decisions; a rational
//! nomination is separately available for ordinary coordinate execution.

use std::cmp::Ordering;

use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::{ExactDyadic, ExactRational};

/// A prescribed contact's parameter on the raw homogeneous endpoint segment.
///
/// This is neither normalized-linear angular interpolation nor an original
/// field clock. Quadratic roots retain exact classification for the represented
/// trigonometric coefficients, even when their coordinate nomination rounds to
/// a computational endpoint. Query results admit these parameters to `[0, 1]`.
#[derive(Clone, Debug)]
pub(crate) struct SphericalWindowParameter {
    root: Root,
}

#[derive(Clone, Debug)]
/// Exact representation of the one linear or quadratic root being queried.
enum Root {
    Rational(ExactRational),
    Quadratic {
        /// Defining polynomial, with strictly positive quadratic coefficient.
        coefficients: [ExactDyadic; 3],
        /// Strictly positive discriminant; double roots become rational.
        discriminant: ExactDyadic,
        /// Select the larger rather than smaller real root.
        upper: bool,
    },
}

fn ordering(sign: ExactSign) -> Ordering {
    match sign {
        ExactSign::Negative => Ordering::Less,
        ExactSign::Zero => Ordering::Equal,
        ExactSign::Positive => Ordering::Greater,
    }
}

impl SphericalWindowParameter {
    /// A rational location supplied by the contact owner.
    pub(super) const fn rational(value: ExactRational) -> Self {
        Self {
            root: Root::Rational(value),
        }
    }

    /// Roots of `a*t² + b*t + c`; `None` means the entire carrier coincides.
    pub(super) fn roots(mut coefficients: [ExactDyadic; 3]) -> Result<Option<[Option<Self>; 2]>> {
        if coefficients[0].is_zero() {
            let [_, b, c] = coefficients;
            return if b.is_zero() {
                Ok(if c.is_zero() {
                    None
                } else {
                    Some([None, None])
                })
            } else {
                Ok(Some([
                    Some(Self::rational(ExactRational::new(c.neg(), b)?)),
                    None,
                ]))
            };
        }
        if coefficients[0].sign() == ExactSign::Negative {
            coefficients = coefficients.map(ExactDyadic::neg);
        }
        let [a, b, c] = &coefficients;
        let discriminant = b
            .try_product(b)?
            .try_subtract(a.try_product(c)?.try_product(&ExactDyadic::from_f64(4.0))?)?;
        Ok(Some(match discriminant.sign() {
            ExactSign::Negative => [None, None],
            ExactSign::Zero => [
                Some(Self::rational(ExactRational::new(
                    b.clone().neg(),
                    a.try_product(&ExactDyadic::from_f64(2.0))?,
                )?)),
                None,
            ],
            ExactSign::Positive => [false, true].map(|upper| {
                Some(Self {
                    root: Root::Quadratic {
                        coefficients: coefficients.clone(),
                        discriminant: discriminant.clone(),
                        upper,
                    },
                })
            }),
        }))
    }

    /// Compare the actual represented root with a rational carrier parameter.
    pub(crate) fn compare_rational(&self, value: &ExactRational) -> Result<Ordering> {
        let Root::Quadratic {
            coefficients: [a, b, _],
            discriminant,
            upper,
        } = &self.root
        else {
            let Root::Rational(parameter) = &self.root else {
                unreachable!()
            };
            return parameter.try_cmp(value);
        };
        let (numerator, denominator) = value.components();
        let translated = a
            .try_product(numerator)?
            .try_product(&ExactDyadic::from_f64(2.0))?
            .try_add(b.try_product(denominator)?)?;
        let sign = translated.sign();
        if *upper && sign != ExactSign::Positive {
            return Ok(Ordering::Greater);
        }
        if !*upper && sign != ExactSign::Negative {
            return Ok(Ordering::Less);
        }
        let squared = translated.try_product(&translated)?;
        let radical = discriminant.try_product(&denominator.try_product(denominator)?)?;
        let comparison = ordering(squared.try_subtract(radical)?.sign());
        Ok(if *upper {
            comparison.reverse()
        } else {
            comparison
        })
    }

    /// Sign of a linear expression evaluated at this actual contact.
    pub(super) fn linear_sign(
        &self,
        slope: &ExactDyadic,
        intercept: &ExactDyadic,
    ) -> Result<Ordering> {
        if slope.is_zero() {
            return Ok(ordering(intercept.sign()));
        }
        let comparison =
            self.compare_rational(&ExactRational::new(intercept.clone().neg(), slope.clone())?)?;
        Ok(if slope.sign() == ExactSign::Negative {
            comparison.reverse()
        } else {
            comparison
        })
    }

    /// Sign of another prescribed parallel's equation at this contact.
    pub(super) fn polynomial_sign(&self, [a, b, c]: &[ExactDyadic; 3]) -> Result<Ordering> {
        match &self.root {
            Root::Rational(value) => {
                let (n, d) = value.components();
                Ok(ordering(
                    a.try_product(n)?
                        .try_product(n)?
                        .try_add(b.try_product(n)?.try_product(d)?)?
                        .try_add(c.try_product(d)?.try_product(d)?)?
                        .sign(),
                ))
            },
            Root::Quadratic {
                coefficients: [own_a, own_b, own_c],
                ..
            } => {
                // Reducing modulo the defining quadratic leaves a linear
                // expression divided by the strictly positive own_a.
                let slope = b.try_product(own_a)?.try_subtract(a.try_product(own_b)?)?;
                let intercept = c.try_product(own_a)?.try_subtract(a.try_product(own_c)?)?;
                self.linear_sign(&slope, &intercept)
            },
        }
    }

    /// Exact order of two admitted contacts, independent of rounded nominations.
    pub(crate) fn try_cmp(&self, other: &Self) -> Result<Ordering> {
        if let Root::Rational(value) = &other.root {
            return self.compare_rational(value);
        }
        if let Root::Rational(value) = &self.root {
            return other.compare_rational(value).map(Ordering::reverse);
        }
        let Root::Quadratic {
            coefficients,
            upper,
            ..
        } = &other.root
        else {
            unreachable!()
        };
        let [a, b, _] = coefficients;
        let polynomial = self.polynomial_sign(coefficients)?;
        let derivative = self.linear_sign(&a.try_product(&ExactDyadic::from_f64(2.0))?, b)?;
        // A positive-leading quadratic is negative strictly between its roots.
        // Outside, the derivative distinguishes below both from above both.
        Ok(match polynomial {
            Ordering::Greater => {
                if derivative.is_lt() {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            },
            Ordering::Equal if derivative.is_gt() == *upper => Ordering::Equal,
            Ordering::Less | Ordering::Equal => {
                if *upper {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            },
        })
    }

    fn refine(&self, bracket: &mut [ExactRational; 2]) -> Result<()> {
        let middle = bracket[0].try_midpoint(&bracket[1])?;
        match self.compare_rational(&middle)? {
            Ordering::Less => bracket[1] = middle,
            Ordering::Equal => *bracket = [middle.clone(), middle],
            Ordering::Greater => bracket[0] = middle,
        }
        Ok(())
    }

    /// Rational coordinate nomination retaining strict interior classification.
    ///
    /// Incidence and ordering must use this root, not the returned approximation.
    /// The nomination is a point on the represented carrier, never a semantic
    /// Site and never proof of exact membership in a mathematical parallel.
    pub(crate) fn nominate(&self) -> Result<ExactRational> {
        if let Root::Rational(value) = &self.root {
            return Ok(value.clone());
        }
        let mut bracket = [ExactRational::zero(), ExactRational::one()];
        loop {
            self.refine(&mut bracket)?;
            let low = bracket[0].round()?;
            let high = bracket[1].round()?;
            if low.next_up() >= high {
                return bracket[0].try_midpoint(&bracket[1]);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn positive_root(coefficients: [f64; 3]) -> SphericalWindowParameter {
        SphericalWindowParameter::roots(coefficients.map(ExactDyadic::from_f64))
            .unwrap()
            .unwrap()
            .into_iter()
            .flatten()
            .last()
            .unwrap()
    }

    #[test]
    fn parallel_root_order_is_independent_of_coefficient_scale_and_nomination() {
        let root = positive_root([2.0, 0.0, -1.0]);
        assert_eq!(
            root.compare_rational(&ExactRational::from_f64(0.7))
                .unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            root.compare_rational(&ExactRational::from_f64(0.8))
                .unwrap(),
            Ordering::Less
        );
        assert_eq!(
            root.try_cmp(&positive_root([4.0, 0.0, -2.0])).unwrap(),
            Ordering::Equal
        );
        assert_eq!(
            root.try_cmp(&positive_root([3.0, 0.0, -1.0])).unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            root.try_cmp(&positive_root([4.0, 0.0, -3.0])).unwrap(),
            Ordering::Less
        );
    }

    #[test]
    fn a_parallel_contact_rounding_to_an_endpoint_remains_strictly_interior() {
        // sqrt(1 - 2^-100) is strictly below one but rounds to one in binary64.
        let below_one = ExactDyadic::one()
            .try_subtract(ExactDyadic::from_f64(2.0_f64.powi(-100)))
            .unwrap();
        let root = SphericalWindowParameter::roots([
            ExactDyadic::one(),
            ExactDyadic::zero(),
            below_one.neg(),
        ])
        .unwrap()
        .unwrap()
        .into_iter()
        .flatten()
        .last()
        .unwrap();
        assert_eq!(
            root.compare_rational(&ExactRational::zero()).unwrap(),
            Ordering::Greater
        );
        assert_eq!(
            root.compare_rational(&ExactRational::one()).unwrap(),
            Ordering::Less
        );
        let nomination = root.nominate().unwrap();
        assert_eq!(nomination.round().unwrap(), 1.0);
        assert!(nomination.try_cmp(&ExactRational::one()).unwrap().is_lt());
    }
}
