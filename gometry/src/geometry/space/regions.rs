//! Polygon-region conversion over immutable source payloads.
//!
//! Raw coordinate construction and Planar-to-geographic reinterpretation give
//! previously planar rings their first selected side. Existing geographic sides
//! and Full remain authoritative. Admitted geographic-to-Planar reinterpretation
//! drops selected-side metadata after preserving bounded shell/hole regions.
//! Collection sharing survives both metadata conversions.

use std::collections::{BTreeMap, BTreeSet};

use super::{GeometryModel, Space, WireConvention};
use crate::crs::CrsError;
use crate::geographic::GeographicFrame;
use crate::geometry::space::postgis_geography_writer_shape;
use crate::geometry::storage::ShapeRow;
use crate::geometry::topology::spherical_valid_ring_smaller_side;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    ChartMetric, GeometryErrorKind, Polygon, Ring, Shape, ShapeOwnerKey, compare_point_slices,
    constructive,
};

impl Space {
    /// Extended curves require the coordinate plane even when empty or nested.
    pub(crate) fn check_coordinate_kind(&self, shape: &Shape) -> crate::error::Result<()> {
        if self.model() != GeometryModel::Planar
            && let Some(kind) = shape.extended_kind()
        {
            return Err(GeometryErrorKind::planar_only(kind));
        }
        Ok(())
    }

    /// Assign directed-left sides to coordinate-only polygon rings. Native
    /// members already carrying a geographic side keep it.
    pub(crate) fn admit_coordinates(&self, shape: Shape) -> crate::error::Result<Shape> {
        if self.model() == GeometryModel::Planar {
            return Ok(shape);
        }
        self.check_coordinate_kind(&shape)?;
        Ok(DirectedRegionAdmission::default()
            .admit(&shape)
            .unwrap_or(shape))
    }
}

/// Operation-local admission of directed-Left polygon boundaries.
///
/// Only changed payload headers are rebuilt; coordinate columns remain shared.
/// Completed shared collection owners are memoized, including unchanged ones,
/// so nested aliases do not expand into occurrence-sized work or storage.
#[derive(Default)]
pub(crate) struct DirectedRegionAdmission {
    collections: BTreeMap<ShapeOwnerKey, Option<Shape>>,
}

impl DirectedRegionAdmission {
    /// Return a replacement only when a planar polygon needs selected sides.
    pub(crate) fn admit(&mut self, shape: &Shape) -> Option<Shape> {
        match shape {
            Shape::Polygon(polygon) if !polygon.is_surface() => {
                Some(Shape::Polygon(polygon.clone().into_directed_surface()))
            },
            Shape::MultiPolygon(polygons)
                if polygons.iter().any(|polygon| !polygon.is_surface()) =>
            {
                Some(Shape::MultiPolygon(
                    polygons.with_values(
                        polygons
                            .iter()
                            .cloned()
                            .map(crate::geometry::Polygon::into_directed_surface)
                            .collect(),
                    ),
                ))
            },
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(result) = owner.and_then(|owner| self.collections.get(&owner)) {
                    return result.clone();
                }
                let result = self
                    .admit_shapes(collection.as_slice(), |_| true)
                    .map(|members| {
                        Shape::GeometryCollection(
                            collection.try_rebuild_members(members).expect(
                                "region admission preserves collection structure and depth",
                            ),
                        )
                    });
                if let Some(owner) = owner {
                    self.collections.insert(owner, result.clone());
                }
                result
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::Empty(..)
            | crate::geometry::Shape::Extended(_) => None,
        }
    }

    /// Map included collection members or mixed rows, retaining excluded
    /// placeholders. Allocate the member vector only at the first replacement.
    pub(crate) fn admit_shapes(
        &mut self,
        shapes: &[Shape],
        include: impl Fn(usize) -> bool,
    ) -> Option<Vec<Shape>> {
        let mut members = shapes.iter().enumerate();
        let (index, replacement) = members.find_map(|(index, shape)| {
            include(index)
                .then(|| self.admit(shape))
                .flatten()
                .map(|replacement| (index, replacement))
        })?;
        let mut result = Vec::with_capacity(shapes.len());
        result.extend(
            shapes
                .get(..index)
                .expect("visited member prefix belongs to source")
                .iter()
                .cloned(),
        );
        result.push(replacement);
        result.extend(members.map(|(index, shape)| {
            if include(index) {
                self.admit(shape).unwrap_or_else(|| shape.clone())
            } else {
                shape.clone()
            }
        }));
        Some(result)
    }
}

/// Operation-local conversion of admitted bounded regions to Planar storage.
///
/// The caller admits selected sides before dropping them. Shared collection
/// owners are memoized so nested aliases do not expand into occurrence-sized
/// work or storage.
#[derive(Default)]
pub(crate) struct PlanarRegionAdmission {
    collections: BTreeMap<ShapeOwnerKey, Option<Shape>>,
}

impl PlanarRegionAdmission {
    /// Return a replacement only when a polygon carries geographic side metadata.
    pub(crate) fn admit(&mut self, shape: &Shape) -> crate::error::Result<Option<Shape>> {
        match shape {
            Shape::Polygon(polygon) if polygon.is_surface() => {
                Ok(Some(Shape::Polygon(polygon.clone().into_planar()?)))
            },
            Shape::MultiPolygon(polygons)
                if polygons.iter().any(crate::geometry::Polygon::is_surface) =>
            {
                Ok(Some(Shape::MultiPolygon(
                    polygons.with_values(
                        polygons
                            .iter()
                            .cloned()
                            .map(crate::geometry::Polygon::into_planar)
                            .collect::<crate::error::Result<Vec<_>>>()?,
                    ),
                )))
            },
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(result) = owner.and_then(|owner| self.collections.get(&owner)) {
                    return Ok(result.clone());
                }
                let result =
                    if let Some(members) = self.admit_shapes(collection.as_slice(), |_| true)? {
                        Some(Shape::GeometryCollection(
                            collection.try_rebuild_members(members)?,
                        ))
                    } else {
                        None
                    };
                if let Some(owner) = owner {
                    self.collections.insert(owner, result.clone());
                }
                Ok(result)
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Polygon(_)
            | Shape::MultiPolygon(_)
            | Shape::Empty(..)
            | Shape::Extended(_) => Ok(None),
        }
    }

    /// Convert included collection members or mixed rows, retaining excluded
    /// placeholders. Allocate the member vector only at the first replacement.
    pub(crate) fn admit_shapes(
        &mut self,
        shapes: &[Shape],
        include: impl Fn(usize) -> bool,
    ) -> crate::error::Result<Option<Vec<Shape>>> {
        let mut members = shapes.iter().enumerate();
        let mut first = None;
        for (index, shape) in members.by_ref() {
            if include(index)
                && let Some(replacement) = self.admit(shape)?
            {
                first = Some((index, replacement));
                break;
            }
        }
        let Some((index, replacement)) = first else {
            return Ok(None);
        };
        let mut result = Vec::with_capacity(shapes.len());
        result.extend(
            shapes
                .get(..index)
                .expect("visited member prefix belongs to source")
                .iter()
                .cloned(),
        );
        result.push(replacement);
        for (index, shape) in members {
            if include(index) {
                result.push(self.admit(shape)?.unwrap_or_else(|| shape.clone()));
            } else {
                result.push(shape.clone());
            }
        }
        Ok(Some(result))
    }
}

/// Select smaller geographic ring regions independently before shell/hole
/// composition. Completed collection owners are reused within this admission.
pub(crate) struct SmallerRegionAdmission<'metric, M: ChartMetric> {
    frame: GeographicFrame,
    model: GeometryModel,
    metric: &'metric M,
    collections: BTreeMap<ShapeOwnerKey, Shape>,
    checked_collections: BTreeSet<ShapeOwnerKey>,
}

impl<'metric, M: ChartMetric> SmallerRegionAdmission<'metric, M> {
    /// Score only valid selected ring regions in the target geographic model.
    pub(crate) const fn new(
        model: GeometryModel,
        frame: GeographicFrame,
        metric: &'metric M,
    ) -> Self {
        Self {
            frame,
            model,
            metric,
            collections: BTreeMap::new(),
            checked_collections: BTreeSet::new(),
        }
    }

    /// Coordinate and side admission share the same resolved frame, including
    /// when the PROJ runtime is replaced concurrently. Check one complete row
    /// before examining the next to preserve logical failure order.
    pub(crate) fn check_input(
        &self,
        input: super::RegionInput,
        row: ShapeRow<'_>,
    ) -> crate::error::Result<()> {
        if input == super::RegionInput::Wire {
            return Ok(());
        }
        match self.model {
            GeometryModel::Chart => super::ReinterpretationAdmission::Chart(self.frame),
            GeometryModel::Spherical => super::ReinterpretationAdmission::Spherical(self.frame),
            GeometryModel::Planar => unreachable!("ranking requires a geographic target"),
        }
        .row(row)
    }

    /// Interpret coordinate-only polygons under the smaller-region convention.
    pub(crate) fn admit(&mut self, shape: &Shape) -> crate::error::Result<Shape> {
        match shape {
            Shape::Polygon(polygon) => Ok(Shape::Polygon(self.admit_polygon(polygon)?)),
            Shape::MultiPolygon(polygons) => Ok(Shape::MultiPolygon(
                polygons.with_values(
                    polygons
                        .iter()
                        .map(|polygon| self.admit_polygon(polygon))
                        .collect::<crate::error::Result<Vec<_>>>()?,
                ),
            )),
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(admitted) = owner.and_then(|owner| self.collections.get(&owner)) {
                    return Ok(admitted.clone());
                }
                let admitted = Shape::GeometryCollection(
                    collection.try_map_members(|member| self.admit(member))?,
                );
                if let Some(owner) = owner {
                    self.collections.insert(owner, admitted.clone());
                }
                Ok(admitted)
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => Ok(shape.clone()),
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::planar_only(extended.kind()),
            ),
        }
    }

    fn admit_polygon(&self, polygon: &Polygon) -> crate::error::Result<Polygon> {
        let mut sides = Vec::with_capacity(polygon.rings().len());
        self.append_sides(polygon, &mut sides)?;
        polygon.clone().with_surface_sides(sides)
    }

    /// Append shell and excluded-hole sides in stored ring order. Scalar
    /// polygons and packed columns use the same interpretation of each ring.
    pub(crate) fn append_sides(
        &self,
        polygon: &Polygon,
        sides: &mut Vec<SurfaceSide>,
    ) -> crate::error::Result<()> {
        if polygon.is_full() {
            return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
        }
        if polygon.is_surface() {
            return Err(GeometryErrorKind::message(
                "the smaller input convention requires coordinate-only polygon rings",
            ));
        }
        for (index, ring) in polygon.rings().enumerate() {
            let selected = self.smaller_side(ring)?;
            sides.push(if index == 0 {
                selected
            } else {
                selected.reversed()
            });
        }
        Ok(())
    }

    fn smaller_side(&self, ring: &Ring) -> crate::error::Result<SurfaceSide> {
        self.valid_smaller_side(ring)?.ok_or_else(|| {
            GeometryErrorKind::Invalid(
                "the smaller ring convention requires valid geographic ring regions".into(),
            )
            .into()
        })
    }

    /// Rank the two sides of an original ring; an invalid ring selects neither.
    pub(in crate::geometry) fn valid_smaller_side(
        &self,
        ring: &Ring,
    ) -> crate::error::Result<Option<SurfaceSide>> {
        let (canonical, reversed) = canonical_ring(ring)?;
        let half_surface = self.metric.chart_surface_area() * 0.5;
        let polygon = Polygon::surface(SurfaceRing::new(canonical, SurfaceSide::Left), Vec::new());
        let selected = match self.model {
            GeometryModel::Chart => {
                let shape = Shape::Polygon(polygon.clone());
                if crate::geometry::validate_shape_in_frame(
                    &shape,
                    crate::geometry::TopologyDomain::Chart(self.frame),
                )?
                .is_some()
                {
                    return Ok(None);
                }
                let left = crate::geometry::geographic_polygon_area(
                    self.metric,
                    &polygon,
                    self.frame,
                    crate::geometry::GeographicAreaCurve::Chart,
                )?
                .abs();
                if !left.is_finite() || !half_surface.is_finite() || half_surface <= 0.0 {
                    return Err(GeometryErrorKind::message(
                        "the smaller ring convention could not rank the selected surface areas",
                    ));
                }
                if left > half_surface {
                    SurfaceSide::Right
                } else {
                    SurfaceSide::Left
                }
            },
            GeometryModel::Spherical => {
                let Some(side) = spherical_valid_ring_smaller_side(
                    self.metric,
                    polygon,
                    self.frame,
                    half_surface,
                )?
                else {
                    return Ok(None);
                };
                side
            },
            GeometryModel::Planar => {
                return Err(GeometryErrorKind::message(
                    "the smaller ring convention requires a geographic model",
                ));
            },
        };
        // Canonical traversal resolves hemisphere ties independently of input direction.
        Ok(Some(if reversed {
            selected.reversed()
        } else {
            selected
        }))
    }

    /// Admit an existing geographic value only when the smaller convention
    /// decodes to its retained shell and hole regions.
    pub(crate) fn check_output(&mut self, shape: &Shape) -> crate::error::Result<()> {
        match shape {
            Shape::Polygon(polygon) => self.check_polygon_output(polygon),
            Shape::MultiPolygon(polygons) => {
                for polygon in polygons.iter() {
                    self.check_polygon_output(polygon)?;
                }
                Ok(())
            },
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if owner.is_some_and(|owner| !self.checked_collections.insert(owner)) {
                    return Ok(());
                }
                for member in collection {
                    self.check_output(member)?;
                }
                Ok(())
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => Ok(()),
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::planar_only(extended.kind()),
            ),
        }
    }

    fn check_polygon_output(&self, polygon: &Polygon) -> crate::error::Result<()> {
        if polygon.is_full() {
            return Ok(());
        }
        if !polygon.is_surface() {
            return Err(GeometryErrorKind::message(
                "geographic ring conventions do not reinterpret Planar polygons",
            ));
        }
        for (index, ring) in polygon.rings().enumerate() {
            let smaller = self.smaller_side(ring)?;
            let mut selected = polygon
                .ring_interior(index)
                .expect("a Surface polygon ring retains its interior side");
            if index != 0 {
                selected = selected.reversed();
            }
            if selected != smaller {
                return Err(GeometryErrorKind::message(
                    "the selected polygon region cannot be encoded with convention='smaller'",
                ));
            }
        }
        Ok(())
    }
}

/// Reorient selected geographic boundaries so each polygon interior lies left.
pub(crate) fn directed_left_output(shape: &Shape) -> crate::error::Result<Shape> {
    fn visit(
        shape: &Shape,
        collections: &mut BTreeMap<ShapeOwnerKey, Shape>,
    ) -> crate::error::Result<Shape> {
        match shape {
            Shape::Polygon(polygon) => Ok(Shape::Polygon(polygon.directed_left()?)),
            Shape::MultiPolygon(polygons) => Ok(Shape::MultiPolygon(
                polygons.with_values(
                    polygons
                        .iter()
                        .map(Polygon::directed_left)
                        .collect::<crate::error::Result<Vec<_>>>()?,
                ),
            )),
            Shape::GeometryCollection(collection) => {
                let owner = collection
                    .members_are_shared()
                    .then(|| ShapeOwnerKey::new(collection.as_slice()));
                if let Some(output) = owner.and_then(|owner| collections.get(&owner)) {
                    return Ok(output.clone());
                }
                let output = Shape::GeometryCollection(
                    collection.try_map_members(|member| visit(member, collections))?,
                );
                if let Some(owner) = owner {
                    collections.insert(owner, output.clone());
                }
                Ok(output)
            },
            Shape::Point(_)
            | Shape::LineString(_)
            | Shape::MultiPoint(_)
            | Shape::MultiLineString(_)
            | Shape::Empty(..) => Ok(shape.clone()),
            crate::geometry::Shape::Extended(extended) => Err(
                crate::geometry::GeometryErrorKind::planar_only(extended.kind()),
            ),
        }
    }

    visit(shape, &mut BTreeMap::new())
}

/// Validate a writer convention against its complete source Space once before
/// scalar or array publication begins.
pub(crate) fn validate_wire_convention_space(
    space: &Space,
    convention: WireConvention,
) -> crate::error::Result<()> {
    if space.model() == GeometryModel::Planar {
        return Err(GeometryErrorKind::message(
            "geographic ring conventions do not reinterpret a Planar value",
        ));
    }
    if convention == WireConvention::PostgisGeography {
        if space.model() != GeometryModel::Spherical {
            return Err(GeometryErrorKind::message(
                "PostGIS geography encoding requires Spherical Space",
            ));
        }
        let crs = space.crs_str().expect("Spherical Space has a CRS");
        if !crate::crs::is_degree_geography_payload_crs(crs)? {
            return Err(CrsError::message(
                "PostGIS geography encoding requires degree-based payload axes",
            ));
        }
    }
    Ok(())
}

/// Prepare one shape after [`validate_wire_convention_space`] admitted its
/// Space. Array writers reuse that admission for every present row.
pub(crate) fn prepare_admitted_wire_shape(
    shape: &Shape,
    space: &Space,
    convention: WireConvention,
) -> crate::error::Result<Shape> {
    let mut scratch = crate::dispatch::MetricScratch::default();
    let (domain, metric) = crate::dispatch::MetricResolver::GeographicCarry
        .resolve_topology_ctx(space, &mut scratch)?;
    let frame = match domain {
        crate::geometry::TopologyDomain::Chart(frame)
        | crate::geometry::TopologyDomain::Spherical(frame) => frame,
        crate::geometry::TopologyDomain::Cartesian => {
            return Err(GeometryErrorKind::message(
                "geographic ring conventions require a geographic CRS",
            ));
        },
    };
    match convention {
        WireConvention::Left => directed_left_output(shape),
        WireConvention::Smaller => {
            let metric = metric.geographic_chart_metric()?.ok_or_else(|| {
                GeometryErrorKind::message(
                    "the smaller ring convention requires a geographic CRS metric",
                )
            })?;
            let mut admission = SmallerRegionAdmission::new(space.model(), frame, metric);
            admission.check_output(shape)?;
            Ok(shape.clone())
        },
        WireConvention::PostgisGeography => postgis_geography_writer_shape(shape, frame),
    }
}

pub(super) fn canonical_ring(ring: &Ring) -> crate::error::Result<(Ring, bool)> {
    // Tie direction belongs to the surface path; Z/M must not decide it.
    let coordinates = crate::geometry::CoordSeq::try_from_vecs(
        ring.coords().xs().to_vec(),
        ring.coords().ys().to_vec(),
        None,
        None,
    )?;
    let ring = Ring::try_from_closed(coordinates)?;
    let (forward, forward_reversed) = constructive::canonical_ring_seq(ring.coords(), false)?;
    let reversed_ring = ring.reversed()?;
    let (backward, backward_reversed) =
        constructive::canonical_ring_seq(reversed_ring.coords(), false)?;
    if compare_point_slices(&forward, &backward).is_le() {
        Ok((Ring::try_from_closed(forward)?, forward_reversed))
    } else {
        Ok((Ring::try_from_closed(backward)?, !backward_reversed))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directed_admission_retains_shared_nested_collection_owners() {
        let mut source = crate::io::parse_wkt("POLYGON ((0 0, 0 10, 10 10, 10 0, 0 0))").unwrap();
        for _ in 0..64 {
            source = Shape::geometry_collection(vec![source.clone(), source]).unwrap();
        }
        let mapped = DirectedRegionAdmission::default().admit(&source).unwrap();
        let mut current = &mapped;
        for _ in 0..64 {
            let Shape::GeometryCollection(collection) = current else {
                panic!("admission retains collection nesting");
            };
            let [first, second] = collection.as_slice() else {
                panic!("admission retains member layout");
            };
            if let (Shape::GeometryCollection(first), Shape::GeometryCollection(second)) =
                (first, second)
            {
                assert_eq!(first.as_slice().as_ptr(), second.as_slice().as_ptr());
            }
            current = first;
        }
        let Shape::Polygon(polygon) = current else {
            panic!("admission retains polygon member");
        };
        assert_eq!(polygon.ring_interior(0), Some(SurfaceSide::Left));
    }

    #[test]
    fn planar_admission_drops_sides_and_retains_shared_collection_owners() {
        let Shape::Polygon(polygon) =
            crate::io::parse_wkt("POLYGON ((0 0, 10 0, 10 10, 0 10, 0 0))").unwrap()
        else {
            panic!("fixture is a polygon");
        };
        let mut source = Shape::Polygon(polygon.into_directed_surface());
        for _ in 0..64 {
            source = Shape::geometry_collection(vec![source.clone(), source]).unwrap();
        }
        let mut admission = PlanarRegionAdmission::default();
        let mapped = admission.admit(&source).unwrap().unwrap();
        let mut current = &mapped;
        for _ in 0..64 {
            let Shape::GeometryCollection(collection) = current else {
                panic!("admission retains collection nesting");
            };
            let [first, second] = collection.as_slice() else {
                panic!("admission retains member layout");
            };
            if let (Shape::GeometryCollection(first), Shape::GeometryCollection(second)) =
                (first, second)
            {
                assert_eq!(first.as_slice().as_ptr(), second.as_slice().as_ptr());
            }
            current = first;
        }
        let Shape::Polygon(polygon) = current else {
            panic!("admission retains polygon member");
        };
        assert!(!polygon.is_surface());
    }
}
