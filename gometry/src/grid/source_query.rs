//! One selected source query for rectangular grids and S2.
//!
//! Grid admission supplies the source model and canonical CRS84 coordinates.
//! The owner composes the complete source once; its operation-local query
//! borrows that owner for candidate, rectangle, and point facts.

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{
    Bounds, ExactGeographicRectangleLocation, Loc, NativeChartQuery, NativeChartSource,
    PlanarImageQuery, PlanarImageSource, Point, SelectedSphericalComplex, Shape, TopologyDomain,
};
use crate::grid::coverer::RectClass;

/// A complete admitted source retained for one grid-cover operation.
#[expect(
    clippy::large_enum_variant,
    reason = "one inline owner per operation, never per grid cell; boxing the model would add an allocation"
)]
pub(crate) enum GridSourceOwner {
    /// Literal Planar support and its periodic physical image.
    Planar(PlanarImageSource),
    /// Selected source support in its retained Chart frame.
    Chart(NativeChartSource),
    /// The native selected spherical complex, which owns its coordinate frame.
    Spherical(SelectedSphericalComplex),
}

impl GridSourceOwner {
    /// Build the existing model-specific selected source over the complete
    /// source value, including all collection members.
    pub(crate) fn build(source: &Shape, domain: TopologyDomain) -> Result<Self> {
        match domain {
            TopologyDomain::Cartesian => Ok(Self::Planar(PlanarImageSource::build(
                source,
                GeographicFrame::crs84(),
            )?)),
            TopologyDomain::Chart(frame) => {
                Ok(Self::Chart(NativeChartSource::build(source, frame)?))
            },
            TopologyDomain::Spherical(frame) => Ok(Self::Spherical(
                SelectedSphericalComplex::build(source, frame)?,
            )),
        }
    }

    /// Borrow the selected query while this source owner remains in scope.
    pub(crate) fn query(&self) -> Result<GridSourceQuery<'_>> {
        match self {
            Self::Planar(source) => Ok(GridSourceQuery::Planar(source.query()?)),
            Self::Chart(source) => Ok(GridSourceQuery::Chart(source.query()?)),
            Self::Spherical(source) => Ok(GridSourceQuery::Spherical {
                complex: source,
                query: source.selected_query()?,
            }),
        }
    }
}

/// Borrowed predicates over one operation's complete selected source.
pub(crate) enum GridSourceQuery<'a> {
    /// Physical-image point and rectangle predicates for Planar support.
    Planar(PlanarImageQuery<'a>),
    /// Native Chart membership and rectangle classification.
    Chart(NativeChartQuery<'a>),
    /// Native selected support and its spherical rectangle query.
    Spherical {
        /// Same source owner whose rays the native query borrows.
        complex: &'a SelectedSphericalComplex,
        /// Operation-local query index over `complex`.
        query: gometry_spherical_sys::SelectedQuery<'a>,
    },
}

impl GridSourceQuery<'_> {
    /// Whether the selected source contains areal support.
    pub(crate) fn has_area(&self) -> bool {
        match self {
            Self::Planar(query) => query.has_area(),
            Self::Chart(query) => query.has_area(),
            Self::Spherical { complex, .. } => {
                (0..complex.face_count()).any(|face| complex.face_selected(face as u32))
            },
        }
    }

    /// Test closed selected-support membership at one CRS84 point.
    pub(crate) fn covers_point(&mut self, point: Point) -> Result<bool> {
        match self {
            Self::Planar(query) => query.covers(point),
            Self::Chart(query) => query.covers(point),
            Self::Spherical { complex, query } => {
                let point = complex
                    .spherical_frame()
                    .point_from_geodesic(point)
                    .map_err(|error| {
                        crate::geometry::GeometryErrorKind::message(error.to_string())
                    })?;
                let point = complex.site_ray(point)?;
                // SAFETY: frame admission and the owning complex's site codec
                // produce the finite canonical unit ray required by the query.
                unsafe { query.covers_point(gometry_spherical_sys::Ray { coordinates: point }) }
                    .map_err(crate::geometry::GeometryErrorKind::native_message)
            },
        }
    }

    /// Positive whole-rectangle area certificate; false retains the candidate.
    pub(crate) fn covers_area_bounds(&mut self, bounds: Bounds) -> Result<bool> {
        if bounds.minx() >= bounds.maxx() || bounds.miny() >= bounds.maxy() {
            return Ok(false);
        }
        let center = Point::new_raw_xy(
            f64::midpoint(bounds.minx(), bounds.maxx()),
            f64::midpoint(bounds.miny(), bounds.maxy()),
        );
        if self
            .area_location(center)?
            .is_some_and(|location| location == Loc::Exterior)
        {
            return Ok(false);
        }
        match self {
            Self::Planar(query) => query.covers_bounds(bounds),
            Self::Chart(query) => query.area_covers_bounds(bounds),
            Self::Spherical { query, .. } => {
                let bounds = spherical_rectangle(bounds, true)?;
                // SAFETY: `spherical_rectangle` admits finite, positive-area
                // Greenwich/north-positive degree bounds for this native API.
                unsafe { query.covers_rectangle(bounds) }
                    .map_err(crate::geometry::GeometryErrorKind::native_message)
            },
        }
    }

    /// Area-only point location where the selected source model exposes it.
    pub(crate) fn area_location(&self, point: Point) -> Result<Option<Loc>> {
        match self {
            Self::Planar(query) => Ok(Some(query.area_location(point)?)),
            Self::Chart(query) => Ok(Some(query.area_location(point)?)),
            Self::Spherical { .. } => Ok(None),
        }
    }

    /// Conservative admission of complete closed support, including curves
    /// and isolated points. True results remain candidates for refinement.
    pub(crate) fn may_intersect_bounds(&mut self, bounds: Bounds) -> Result<bool> {
        match self {
            Self::Planar(query) => query.may_intersect_bounds(bounds),
            Self::Chart(query) => query.support_may_intersect(bounds),
            Self::Spherical { query, .. } => {
                let bounds = spherical_rectangle(bounds, false)?;
                // SAFETY: `spherical_rectangle` admits finite ordered degree
                // bounds, including degenerate rectangles for closed contact.
                unsafe { query.intersects_rectangle(bounds) }
                    .map_err(crate::geometry::GeometryErrorKind::native_message)
            },
        }
    }

    /// Exact rectangle classification where the selected model provides it;
    /// otherwise retain candidates between its positive and negative proofs.
    pub(crate) fn classify_bounds(&mut self, bounds: Bounds) -> Result<RectClass> {
        match self {
            Self::Planar(query) => Ok(match query.classify_bounds(bounds)? {
                ExactGeographicRectangleLocation::Interior => RectClass::Interior,
                ExactGeographicRectangleLocation::Outside => RectClass::Outside,
                ExactGeographicRectangleLocation::Boundary => RectClass::Boundary,
            }),
            Self::Chart(query) => Ok(match query.classify_bounds(bounds)? {
                Some(ExactGeographicRectangleLocation::Interior) => RectClass::Interior,
                Some(ExactGeographicRectangleLocation::Outside) => RectClass::Outside,
                None if query.area_covers_bounds(bounds)? => RectClass::Interior,
                None if !query.support_may_intersect(bounds)? => RectClass::Outside,
                Some(ExactGeographicRectangleLocation::Boundary) | None => RectClass::Boundary,
            }),
            Self::Spherical { query, .. } => {
                let rectangle = spherical_rectangle(bounds, false)?;
                // SAFETY: the rectangle has finite ordered degree bounds in
                // the native selected-query domain.
                let intersects = unsafe { query.intersects_rectangle(rectangle) }
                    .map_err(crate::geometry::GeometryErrorKind::native_message)?;
                if !intersects {
                    return Ok(RectClass::Outside);
                }
                if bounds.minx() < bounds.maxx() && bounds.miny() < bounds.maxy() && {
                    // SAFETY: this branch establishes positive area.
                    unsafe { query.covers_rectangle(rectangle) }
                        .map_err(crate::geometry::GeometryErrorKind::native_message)?
                } {
                    Ok(RectClass::Interior)
                } else {
                    Ok(RectClass::Boundary)
                }
            },
        }
    }
}

/// Admit a rectangle for the native Spherical query's finite ordered
/// Greenwich/north-positive degree contract.
fn spherical_rectangle(bounds: Bounds, positive_area: bool) -> Result<[f64; 4]> {
    let valid = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
        .into_iter()
        .all(f64::is_finite)
        && -180.0 <= bounds.minx()
        && bounds.minx() <= bounds.maxx()
        && bounds.maxx() <= 180.0
        && -90.0 <= bounds.miny()
        && bounds.miny() <= bounds.maxy()
        && bounds.maxy() <= 90.0
        && (!positive_area || (bounds.minx() < bounds.maxx() && bounds.miny() < bounds.maxy()));
    if !valid {
        return Err(crate::geometry::GeometryErrorKind::message(
            "rectangular grid candidate is outside the admitted Spherical degree domain",
        ));
    }
    Ok([bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()])
}
