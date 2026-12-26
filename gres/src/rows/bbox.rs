//! PostGIS `box2d` and `box3d`, the extents `ST_Extent` and `ST_3DExtent` return. PostGIS has no
//! binary form for either type: values travel as `BOX(xmin ymin,xmax ymax)` and
//! `BOX3D(xmin ymin zmin,xmax ymax zmax)`. Python sees a float tuple in that order, the order of
//! GeoJSON `bbox`, Gometry `bounds` and GeoArrow `geoarrow.box`.
use std::fmt::Write as _;

use pyo3::prelude::*;
use pyo3::types::PyTuple;

use crate::failure::Failure;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Box2d,
    Box3d,
}
impl Kind {
    /// Number of bounds: a minimum and a maximum per axis.
    pub(crate) const fn width(self) -> usize {
        match self {
            Self::Box2d => 4,
            Self::Box3d => 6,
        }
    }
    /// GeoArrow `geoarrow.box` child names, in tuple order.
    pub(crate) const fn fields(self) -> &'static [&'static str] {
        match self {
            Self::Box2d => &["xmin", "ymin", "xmax", "ymax"],
            Self::Box3d => &["xmin", "ymin", "zmin", "xmax", "ymax", "zmax"],
        }
    }
    const fn prefix(self) -> &'static str {
        match self {
            Self::Box2d => "BOX(",
            Self::Box3d => "BOX3D(",
        }
    }
    pub(crate) const fn expected(self) -> &'static str {
        match self {
            Self::Box2d => "box2d parameter requires (xmin, ymin, xmax, ymax) or str",
            Self::Box3d => "box3d parameter requires (xmin, ymin, zmin, xmax, ymax, zmax) or str",
        }
    }
    /// Parse PostGIS output text: two corners separated by a comma, axes by spaces.
    pub(crate) fn parse(self, text: &[u8]) -> Result<Bounds, Failure> {
        let bad = || Failure::Protocol("invalid PostGIS box output text");
        let text = std::str::from_utf8(text).map_err(|_| bad())?;
        let inner = text.strip_circumfix(self.prefix(), ')').ok_or_else(bad)?;
        let (min, max) = inner.split_once(',').ok_or_else(bad)?;
        let mut bounds = self.zeroed();
        let (lower, upper) = bounds.values_mut().split_at_mut(self.width() / 2);
        for (corner, slots) in [(min, lower), (max, upper)] {
            let mut axes = corner.split_ascii_whitespace();
            for slot in slots {
                *slot = axes.next().ok_or_else(bad)?.parse().map_err(|_| bad())?;
            }
            if axes.next().is_some() {
                return Err(bad());
            }
        }
        Ok(bounds)
    }
    /// Admit a sized iterable of real numbers in tuple order, such as Gometry `bounds`.
    pub(crate) fn bind(self, value: &Bound<'_, PyAny>) -> PyResult<Bounds> {
        let wrong = || Failure::Encoding(self.expected()).python(false, false);
        if value.len().map_err(|_| wrong())? != self.width() {
            return Err(wrong());
        }
        let mut bounds = self.zeroed();
        for (slot, item) in bounds
            .values_mut()
            .iter_mut()
            .zip(value.try_iter().map_err(|_| wrong())?)
        {
            *slot = item?.extract().map_err(|_| wrong())?;
        }
        Ok(bounds)
    }
    const fn zeroed(self) -> Bounds {
        match self {
            Self::Box2d => Bounds::Box2d([0.0; 4]),
            Self::Box3d => Bounds::Box3d([0.0; 6]),
        }
    }
}

/// One box's bounds, sized by its kind.
#[derive(Clone, Copy)]
pub(crate) enum Bounds {
    Box2d([f64; 4]),
    Box3d([f64; 6]),
}
impl Bounds {
    const fn kind(&self) -> Kind {
        match self {
            Self::Box2d(_) => Kind::Box2d,
            Self::Box3d(_) => Kind::Box3d,
        }
    }
    pub(crate) const fn values(&self) -> &[f64] {
        match self {
            Self::Box2d(v) => v,
            Self::Box3d(v) => v,
        }
    }
    const fn values_mut(&mut self) -> &mut [f64] {
        match self {
            Self::Box2d(v) => v,
            Self::Box3d(v) => v,
        }
    }
    /// PostGIS input text. Shortest round-trip digits keep every bound exact.
    pub(crate) fn text(&self, out: &mut String) {
        let (low, high) = self.values().split_at(self.kind().width() / 2);
        out.push_str(self.kind().prefix());
        for (corner, separator) in [(low, ","), (high, ")")] {
            for (i, v) in corner.iter().enumerate() {
                if i > 0 {
                    out.push(' ');
                }
                write!(out, "{v:?}").expect("writing to a String cannot fail");
            }
            out.push_str(separator);
        }
    }
}
impl<'py> IntoPyObject<'py> for Bounds {
    type Target = PyTuple;
    type Output = Bound<'py, PyTuple>;
    type Error = PyErr;
    fn into_pyobject(self, py: Python<'py>) -> PyResult<Self::Output> {
        PyTuple::new(py, self.values())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn parses_and_renders_postgis_text() {
        let b = Kind::Box2d
            .parse(b"BOX(0.1 -1e-300,123456789.12345679 0.3)")
            .unwrap();
        assert_eq!(b.values(), [0.1, -1e-300, 123_456_789.123_456_79, 0.3]);
        let mut text = String::new();
        b.text(&mut text);
        assert_eq!(text, "BOX(0.1 -1e-300,123456789.12345679 0.3)");
        let b = Kind::Box3d.parse(b"BOX3D(1 2 3,4 5 6)").unwrap();
        assert_eq!(b.values(), [1.0, 2.0, 3.0, 4.0, 5.0, 6.0]);
        text.clear();
        b.text(&mut text);
        assert_eq!(text, "BOX3D(1.0 2.0 3.0,4.0 5.0 6.0)");
    }
    #[test]
    fn rejects_text_of_the_other_dimension() {
        assert!(Kind::Box2d.parse(b"BOX3D(1 2 3,4 5 6)").is_err());
        assert!(Kind::Box3d.parse(b"BOX(1 2,3 4)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2 3,4 5)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2,3)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2,3 4,5 6)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2,3 4,)").is_err());
        assert!(Kind::Box2d.parse(b"BOX(1 2,3 4,  )").is_err());
        assert!(Kind::Box3d.parse(b"BOX3D(1 2 3,4 5 6,)").is_err());
        assert!(Kind::Box3d.parse(b"BOX3D(1 2 3,4 5 6,  )").is_err());
    }
}
