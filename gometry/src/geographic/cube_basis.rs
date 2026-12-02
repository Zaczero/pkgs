//! Signed orthogonal cube charts shared by normal-sphere geometry.
//!
//! Each chart names two projected numerators and its depth axis. Reflection
//! changes a numerator sign without changing the admitted depth hemisphere.

use std::ops::Neg;

use crate::geometry::ExactDyadic;

/// One signed Cartesian component of a three-dimensional direction.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SignedAxis {
    X,
    Y,
    Z,
    NegX,
    NegY,
    NegZ,
}

impl SignedAxis {
    const fn component(self) -> usize {
        match self {
            Self::X | Self::NegX => 0,
            Self::Y | Self::NegY => 1,
            Self::Z | Self::NegZ => 2,
        }
    }

    /// Whether two axes name the same unsigned component.
    pub(crate) const fn same_component(self, other: Self) -> bool {
        self.component() == other.component()
    }

    pub(crate) const fn is_vertical(self) -> bool {
        matches!(self, Self::Z | Self::NegZ)
    }

    pub(crate) const fn is_negative(self) -> bool {
        matches!(self, Self::NegX | Self::NegY | Self::NegZ)
    }

    const fn opposite(self) -> Self {
        match self {
            Self::X => Self::NegX,
            Self::Y => Self::NegY,
            Self::Z => Self::NegZ,
            Self::NegX => Self::X,
            Self::NegY => Self::Y,
            Self::NegZ => Self::Z,
        }
    }

    /// Borrow the underlying component without applying its sign.
    pub(crate) const fn select<T>(self, [x, y, z]: &[T; 3]) -> &T {
        match self {
            Self::X | Self::NegX => x,
            Self::Y | Self::NegY => y,
            Self::Z | Self::NegZ => z,
        }
    }

    /// Borrow the unsigned component for replacement.
    pub(crate) const fn select_mut<T>(self, [x, y, z]: &mut [T; 3]) -> &mut T {
        match self {
            Self::X | Self::NegX => x,
            Self::Y | Self::NegY => y,
            Self::Z | Self::NegZ => z,
        }
    }

    #[expect(
        clippy::arithmetic_side_effects,
        reason = "cube charts negate native floats or bounded unit-ray integers"
    )]
    fn apply_sign<T: Neg<Output = T>>(self, value: T) -> T {
        if self.is_negative() { -value } else { value }
    }

    /// Select and apply the sign to one directly negatable component.
    pub(crate) fn project<T: Copy + Neg<Output = T>>(self, world: &[T; 3]) -> T {
        self.apply_sign(*self.select(world))
    }
}

/// A signed permutation from Cartesian XYZ to homogeneous chart UVW.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CubeBasis([SignedAxis; 3]);

impl CubeBasis {
    /// Declare a basis using three distinct Cartesian components.
    pub(crate) const fn new(u: SignedAxis, v: SignedAxis, w: SignedAxis) -> Self {
        assert!(!u.same_component(v) && !u.same_component(w) && !v.same_component(w));
        Self([u, v, w])
    }

    /// Signed numerator axes followed by depth.
    pub(crate) const fn axes(self) -> [SignedAxis; 3] {
        self.0
    }

    /// Signed denominator axis identifying the admitted hemisphere.
    pub(crate) const fn depth(self) -> SignedAxis {
        let [_, _, depth] = self.0;
        depth
    }

    /// Reflect either numerator independently; depth is unchanged.
    pub(crate) const fn reflected(self, [u, v]: [bool; 2]) -> Self {
        let [x, y, depth] = self.0;
        Self([
            if u { x.opposite() } else { x },
            if v { y.opposite() } else { y },
            depth,
        ])
    }

    /// Project an exact homogeneous direction without dividing by depth.
    pub(crate) fn project_exact(self, world: &[ExactDyadic; 3]) -> [ExactDyadic; 3] {
        self.0.map(|axis| {
            let value = axis.select(world).clone();
            if axis.is_negative() {
                value.neg()
            } else {
                value
            }
        })
    }

    /// Apply the inverse signed permutation to a homogeneous chart direction.
    pub(crate) fn to_world<T: Copy + Neg<Output = T>>(self, local: [T; 3]) -> [T; 3] {
        let [first, _, _] = local;
        let mut world = [first; 3];
        for (axis, value) in self.0.into_iter().zip(local) {
            *axis.select_mut(&mut world) = axis.apply_sign(value);
        }
        world
    }
}

#[cfg(test)]
mod tests {
    use SignedAxis::{NegX, NegZ, Y};

    use super::{CubeBasis, SignedAxis};

    #[test]
    fn reflected_charts_round_trip_signed_zero_without_changing_depth() {
        const BASIS: CubeBasis = CubeBasis::new(NegZ, NegX, Y);
        let world = [0.0_f64, 1.0, -0.0];
        for reflections in [[false, false], [true, false], [false, true], [true, true]] {
            let chart = BASIS.reflected(reflections);
            let local = chart.axes().map(|axis| axis.project(&world));
            let [u, v, depth] = local;
            let [reverse_u, reverse_v] = reflections;
            assert_eq!(
                u.to_bits(),
                if reverse_u { -0.0_f64 } else { 0.0 }.to_bits()
            );
            assert_eq!(
                v.to_bits(),
                if reverse_v { 0.0_f64 } else { -0.0 }.to_bits()
            );
            assert_eq!(depth.to_bits(), 1.0_f64.to_bits());
            assert_eq!(
                chart.to_world(local).map(f64::to_bits),
                world.map(f64::to_bits)
            );
        }
    }
}
