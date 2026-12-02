//! Explicit measurement choices, independent of the coordinate Space and unit.

/// A positive finite spherical radius in metres.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct SphereRadius(f64);

impl SphereRadius {
    /// Admit an explicit radius; zero, negative and nonfinite values are invalid.
    pub(crate) fn new(value: f64) -> Option<Self> {
        (value.is_finite() && value > 0.0).then_some(Self(value))
    }

    /// Restore bits emitted from an already-admitted retained value.
    pub(in crate::crs) const fn from_retained_bits(bits: u64) -> Self {
        Self(f64::from_bits(bits))
    }

    /// Return the radius when an admitted geodesic describes a sphere.
    pub(crate) fn from_geodesic(geodesic: &geographiclib_rs::Geodesic) -> Option<Self> {
        (geodesic.f.abs().to_bits() == 0.0_f64.to_bits())
            .then(|| Self::new(geodesic.a))
            .flatten()
    }

    /// The radius in metres.
    pub(crate) const fn get(self) -> f64 {
        self.0
    }
}

/// Measuring surface requested independently of geometry and output units.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) enum MetricSelection {
    /// Resolve the ordinary metric from the coordinate reference system.
    #[default]
    Default,
    /// Measure a Planar value in its coordinate plane.
    Cartesian,
    /// Measure geographic coordinates on a sphere, using the CRS's authalic
    /// radius when no explicit radius is supplied.
    Sphere(Option<SphereRadius>),
}
