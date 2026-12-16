//! One selected source query for rectangular grids and S2.
//!
//! Grid admission supplies the source model and canonical CRS84 coordinates.
//! The owner composes the complete source once; its operation-local query
//! borrows that owner for candidate, rectangle, and point facts.

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::{
    Bounds, ExactGeographicRectangleLocation, Loc, NativeChartQuery, NativeChartSource,
    PlanarImageQuery, PlanarImageSource, Point, Shape, SphericalRectangleQuery,
    SphericalRectangleSource, TopologyDomain,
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
    Spherical(SphericalRectangleSource),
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
                SphericalRectangleSource::build(source, frame)?,
            )),
        }
    }

    /// Borrow the selected query while this source owner remains in scope.
    pub(crate) fn query(&self) -> Result<GridSourceQuery<'_>> {
        match self {
            Self::Planar(source) => Ok(GridSourceQuery::Planar(source.query()?)),
            Self::Chart(source) => Ok(GridSourceQuery::Chart(source.query()?)),
            Self::Spherical(source) => Ok(GridSourceQuery::Spherical(source.query())),
        }
    }
}

/// Borrowed predicates over one operation's complete selected source.
pub(crate) enum GridSourceQuery<'a> {
    /// Physical-image point and rectangle predicates for Planar support.
    Planar(PlanarImageQuery<'a>),
    /// Native Chart membership and rectangle classification.
    Chart(NativeChartQuery<'a>),
    /// Indexed original angular support and shared point locator.
    Spherical(SphericalRectangleQuery<'a>),
}

impl GridSourceQuery<'_> {
    /// Whether the selected source contains areal support.
    pub(crate) fn has_area(&self) -> bool {
        match self {
            Self::Planar(query) => query.has_area(),
            Self::Chart(query) => query.has_area(),
            Self::Spherical(query) => query.has_area(),
        }
    }

    /// Test closed selected-support membership at one CRS84 point.
    pub(crate) fn covers_point(&mut self, point: Point) -> Result<bool> {
        match self {
            Self::Planar(query) => query.covers(point),
            Self::Chart(query) => query.covers(point),
            Self::Spherical(query) => query.covers_point(point),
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
            Self::Spherical(query) => {
                Ok(query.classify(bounds)? == ExactGeographicRectangleLocation::Interior)
            },
        }
    }

    /// Area-only point location where the selected source model exposes it.
    pub(crate) fn area_location(&self, point: Point) -> Result<Option<Loc>> {
        match self {
            Self::Planar(query) => Ok(Some(query.area_location(point)?)),
            Self::Chart(query) => Ok(Some(query.area_location(point)?)),
            Self::Spherical(_) => Ok(None),
        }
    }

    /// Conservative admission of complete closed support, including curves
    /// and isolated points. True results remain candidates for refinement.
    pub(crate) fn may_intersect_bounds(&mut self, bounds: Bounds) -> Result<bool> {
        match self {
            Self::Planar(query) => query.may_intersect_bounds(bounds),
            Self::Chart(query) => query.support_may_intersect(bounds),
            Self::Spherical(query) => {
                Ok(query.classify(bounds)? != ExactGeographicRectangleLocation::Outside)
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
            Self::Spherical(query) => Ok(match query.classify(bounds)? {
                ExactGeographicRectangleLocation::Outside => RectClass::Outside,
                ExactGeographicRectangleLocation::Boundary => RectClass::Boundary,
                ExactGeographicRectangleLocation::Interior => RectClass::Interior,
            }),
        }
    }
}
