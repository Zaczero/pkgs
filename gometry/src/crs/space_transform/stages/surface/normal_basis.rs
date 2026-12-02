//! Equality-preserving normal forms for captured angular convention prefixes.
//!
//! Coefficients are composed from their actual binary64 leaves without rounding
//! products into a new independent normal vector. This is geometric prefix
//! algebra, not an angular station clock or a native coordinate evaluator.
//! Exact signs concern these captured leaves and supplied current rays; they
//! do not establish an original spherical root's incidence or carrier plane.

use crate::crs::in_core::bounds::latitude::ROUNDING;
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::ExactRational;

/// Actual source-normal basis carried to a prepared angular kernel.
///
/// Only angular unit/convention owners may update this matrix. Numerical
/// preparation, finite native guards and source-use completeness are separate.
pub(in crate::crs::space_transform::stages) struct NormalBasis {
    /// Exact composition of the captured geometric normal convention.
    rows: [[ExactRational; 3]; 3],
    /// Working angular publication/preparation error, separate from exact signs.
    roundoff: f64,
}

impl NormalBasis {
    /// Native angular-unit displacement within the typed convention owner's
    /// current longitude quantum. It is not a source-parameter fraction.
    pub(in crate::crs::space_transform::stages) fn shift_native_longitude(
        &mut self,
        offset: f64,
        quantum: f64,
    ) -> Result<()> {
        if offset == 0.0 {
            return Ok(());
        }
        let radians = if quantum.to_bits() == std::f64::consts::PI.to_bits() {
            offset
        } else {
            ExactRational::from_f64(offset)
                .try_product(&ExactRational::from_f64(std::f64::consts::PI))?
                .try_quotient(&ExactRational::from_f64(quantum))?
                .round()?
        };
        self.shift_longitude(radians)
    }

    /// Undo the source frame's physical east/north and prime-meridian convention.
    pub(in crate::crs::space_transform::stages) fn source(frame: GeographicFrame) -> Result<Self> {
        let mut basis = Self {
            rows: std::array::from_fn(|row| {
                std::array::from_fn(|column| {
                    if row == column {
                        ExactRational::one()
                    } else {
                        ExactRational::zero()
                    }
                })
            }),
            roundoff: 8.0 * ROUNDING,
        };
        if frame.prime_meridian_radians() != 0.0 {
            let (sine, cosine) = frame.prime_meridian_radians().sin_cos();
            let sine = ExactRational::from_f64(sine);
            let cosine = ExactRational::from_f64(cosine);
            let norm2 = sine
                .try_product(&sine)?
                .try_add(&cosine.try_product(&cosine)?)?;
            // Invert the captured two-row basis before source orientation.
            // A transpose would silently assume rounded sin²+cos² equals one.
            basis.rows[0][0] = cosine.try_quotient(&norm2)?;
            basis.rows[0][1] = sine.try_quotient(&norm2)?;
            basis.rows[1][0] = ExactRational::zero()
                .try_subtract(&sine)?
                .try_quotient(&norm2)?;
            basis.rows[1][1] = cosine.try_quotient(&norm2)?;
        }
        basis.reflect_longitude(!frame.orientation().longitude_east())?;
        basis.reflect_latitude(!frame.orientation().latitude_north())?;
        Ok(basis)
    }

    /// Rotate by one actual prefix shift, retaining its composed products.
    pub(in crate::crs::space_transform::stages) fn shift_longitude(
        &mut self,
        radians: f64,
    ) -> Result<()> {
        if radians == 0.0 {
            return Ok(());
        }
        let (sine, cosine) = radians.sin_cos();
        self.roundoff =
            (sine.abs() + cosine.abs()) * self.roundoff + 8.0 * ROUNDING * (1.0 + radians.abs());
        let sine = ExactRational::from_f64(sine);
        let cosine = ExactRational::from_f64(cosine);
        let mut x = std::array::from_fn(|_| ExactRational::zero());
        let mut y = std::array::from_fn(|_| ExactRational::zero());
        for ((x, y), (before_x, before_y)) in x
            .iter_mut()
            .zip(&mut y)
            .zip(self.rows[0].iter().zip(&self.rows[1]))
        {
            *x = cosine
                .try_product(before_x)?
                .try_subtract(&sine.try_product(before_y)?)?;
            *y = sine
                .try_product(before_x)?
                .try_add(&cosine.try_product(before_y)?)?;
        }
        self.rows[0] = x;
        self.rows[1] = y;
        Ok(())
    }

    /// Account for actual unit/reduction arithmetic without changing the
    /// geometric normal convention or creating an angular clock.
    pub(in crate::crs::space_transform::stages) fn arithmetic_roundoff(&mut self) {
        self.roundoff += 8.0 * ROUNDING;
    }

    pub(in crate::crs::space_transform::stages) const fn roundoff(&self) -> f64 {
        self.roundoff
    }

    /// The held geometric normal map, before numerical preparation.
    pub(in crate::crs::space_transform::stages) const fn rows(&self) -> &[[ExactRational; 3]; 3] {
        &self.rows
    }

    /// Reflect native longitude while retaining the other angular coordinate.
    pub(in crate::crs::space_transform::stages) fn reflect_longitude(
        &mut self,
        reflect: bool,
    ) -> Result<()> {
        if reflect {
            for value in &mut self.rows[1] {
                *value = ExactRational::zero().try_subtract(value)?;
            }
        }
        Ok(())
    }

    /// Reflect native latitude without treating an angular-axis swap as a rotation.
    pub(in crate::crs::space_transform::stages) fn reflect_latitude(
        &mut self,
        reflect: bool,
    ) -> Result<()> {
        if reflect {
            for value in &mut self.rows[2] {
                *value = ExactRational::zero().try_subtract(value)?;
            }
        }
        Ok(())
    }

    /// Compose the native view's X/Z normal form with this same prefix.
    ///
    /// Keeping these products exact preserves cancellation such as a current
    /// ray lying on a represented meridian horizon; a rounded three-vector need
    /// not preserve that equality.
    pub(in crate::crs::space_transform::stages) fn view_form(
        &self,
        center: [f64; 2],
    ) -> Result<[ExactRational; 3]> {
        self.linear_form([center[1], 0.0, center[0]].map(ExactRational::from_f64))
    }

    /// Compose a projection row without rounding its derived coefficients.
    pub(in crate::crs::space_transform::stages) fn linear_form(
        &self,
        coefficients: [ExactRational; 3],
    ) -> Result<[ExactRational; 3]> {
        let mut form = std::array::from_fn(|_| ExactRational::zero());
        for (coefficient, row) in coefficients.into_iter().zip(&self.rows) {
            for (value, original) in form.iter_mut().zip(row) {
                *value = value.try_add(&coefficient.try_product(original)?)?;
            }
        }
        Ok(form)
    }
}
