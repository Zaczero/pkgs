//! Bounded repair of snapped members without promoting collapsed remnants.

use super::{PlanarGrid, dedup_ring};
use crate::error::Result;
use crate::geographic::admit_coordinates;
use crate::geographic::lonlat::geographic_admission_error;
use crate::geometry::overlay::cartesian_grid::snap_polygon;
use crate::geometry::space::{GeometryModel, SmallerRegionAdmission};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordinateAxes, Coordinates as _, Dimension, GeometryErrorKind, GeometryKind, MultiMember,
    MultiPolygon, Polygon, RepairMethod, Ring, Shape, SourceArcContext, TopologyDomain,
    repair_shape_in_frame, same_point, topology, validate_shape_in_frame,
};

impl Shape {
    /// Quantize original members, then try bounded linework repair without
    /// keeping support below its original dimension. A stalled or exhausted
    /// attempt is an unresolved construction, not a lattice incompatibility.
    pub(crate) fn snap_to_grid_repaired(
        &self,
        grid: PlanarGrid,
        domain: TopologyDomain,
        context: &SourceArcContext<'_, '_>,
    ) -> Result<Self> {
        GridCleanup {
            grid,
            domain,
            context,
        }
        .clean(self)
    }
}

/// One admitted grid and model for the entire standalone cleanup.
struct GridCleanup<'a, 'access, 'metric> {
    grid: PlanarGrid,
    domain: TopologyDomain,
    context: &'a SourceArcContext<'access, 'metric>,
}

/// A quantized candidate cannot be published until whole-shape validation.
enum Quantized {
    Valid(Shape),
    Invalid(Shape),
}

/// Source boundary authority for a quantization. Reconstruction may generate
/// new rings; it does not supply a correspondence to the original ring sides.
#[derive(Clone, Copy)]
enum GridInput<'a> {
    Original(&'a Shape),
    Reconstructed(&'a Shape),
}

impl GridCleanup<'_, '_, '_> {
    fn clean(&self, source: &Shape) -> Result<Shape> {
        if let Shape::GeometryCollection(members) = source {
            // Do not mix an original curve with a polygon's failed areal
            // reconstruction: the original members own the dimension floors.
            return members.clone().try_filter_map_owned_members(|member| {
                let cleaned = self.clean(&member)?;
                Ok((!cleaned.is_empty()).then_some(cleaned))
            });
        }
        self.repair_candidates(source)
    }

    fn repair_candidates(&self, source: &Shape) -> Result<Shape> {
        const MAX_REPAIRS: usize = 8;
        let mut state = self.quantize(GridInput::Original(source))?;
        for _ in 0..MAX_REPAIRS {
            let candidate = match state {
                Quantized::Valid(shape) => return Ok(shape),
                Quantized::Invalid(shape) => shape,
            };
            let Some(repaired) =
                self.repair_candidate(&candidate, source.topological_dimension())?
            else {
                return Ok(candidate);
            };
            let repaired = retain_dimension(repaired, source)?;
            state = self.quantize(GridInput::Reconstructed(&repaired))?;
            if matches!(&state, Quantized::Invalid(next) if next == &candidate) {
                return self.recover_pinch(source);
            }
        }
        match state {
            Quantized::Valid(shape) => Ok(shape),
            Quantized::Invalid(_) => self.recover_pinch(source),
        }
    }

    /// Repeatedly repairing a rounded crossing can move it along a thin
    /// spike one cell at a time. Only after linework stalls or exhausts its
    /// attempts, ask the original polygon for a bounded, source-backed draw.
    fn recover_pinch(&self, source: &Shape) -> Result<Shape> {
        if self.domain == TopologyDomain::Cartesian
            && matches!(source, Shape::Polygon(_))
            && source.axes() == CoordinateAxes::XY
            && validate_shape_in_frame(source, self.domain)?.is_none()
            && let Some(shape) = snap_polygon(source, self.grid)?
            && matches!(shape, Shape::Polygon(_) | Shape::MultiPolygon(_))
            && !shape.is_empty()
            && shape.axes() == source.axes()
            && shape.snap_to_grid(self.grid)? == shape
            && validate_shape_in_frame(&shape, self.domain)?.is_none()
        {
            Ok(shape)
        } else {
            Err(unresolved())
        }
    }

    fn repair_candidate(&self, candidate: &Shape, dimension: Dimension) -> Result<Option<Shape>> {
        if matches!(self.domain, TopologyDomain::Spherical(_)) {
            if validate_shape_in_frame(candidate, self.domain)?.is_none() {
                return Ok(None);
            }
            return topology::spherical_repair_with_dimension(
                candidate,
                RepairMethod::Linework,
                self.context,
                Some(dimension),
            )
            .map(Some);
        }
        repair_shape_in_frame(candidate, self.domain, RepairMethod::Linework, self.context)
    }

    fn quantize(&self, input: GridInput<'_>) -> Result<Quantized> {
        let (source, original) = match input {
            GridInput::Original(source) => (source, Some(source)),
            GridInput::Reconstructed(source) => (source, None),
        };
        if let Shape::GeometryCollection(members) = source {
            // Only ordinary repair can return a collection here; original
            // collection children enter clean independently before repair.
            let mut valid = true;
            let shape = members.clone().try_filter_map_owned_members(|member| {
                let member = match self.quantize(GridInput::Reconstructed(&member))? {
                    Quantized::Valid(shape) => shape,
                    Quantized::Invalid(shape) => {
                        valid = false;
                        shape
                    },
                };
                Ok((!member.is_empty()).then_some(member))
            })?;
            return Ok(if valid {
                Quantized::Valid(shape)
            } else {
                Quantized::Invalid(shape)
            });
        }
        let rounded = source.snapped_to_grid(self.grid)?;
        let frame = match self.domain {
            TopologyDomain::Cartesian => return self.validate(rounded.collapse_snapped()?),
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => frame,
        };
        // A coordinate outside the model cannot disappear as a side effect of
        // structural collapse. Raw snapping intentionally does not do this.
        admit_coordinates(frame, &rounded).map_err(|issue| geographic_admission_error(&issue))?;
        if !matches!(rounded, Shape::Polygon(_) | Shape::MultiPolygon(_)) {
            return self.validate(rounded.collapse_snapped()?);
        }

        // Remove duplicate records, but never erase a ring slot before it is
        // checked: a vanished hole can change selection even though the larger
        // polygon would validate without it. Both model validators check every
        // retained ring. No separate ring arrangements are needed on success.
        let mut short_ring = false;
        let mut coalesce = |polygon: &Polygon| {
            // Some Chart repair routes yield planar rings without an
            // admitted selected side. Their coordinates alone are insufficient
            // authority for publishing a geographic polygon.
            if !polygon.is_surface() {
                return Err(unresolved());
            }
            polygon.try_map_ring_seqs(|ring| {
                if !ring.segment_pairs().any(|[a, b]| same_point(a, b)) {
                    return Ok(ring.clone());
                }
                let deduped = dedup_ring(ring)?.expect("deduplication retains closed records");
                if deduped.len() < Ring::MIN_VERTICES_CLOSED {
                    short_ring = true;
                    Ok(ring.clone())
                } else {
                    Ok(deduped)
                }
            })
        };
        let staged = match rounded {
            Shape::Polygon(polygon) => Shape::Polygon(coalesce(&polygon)?),
            Shape::MultiPolygon(polygons) => Shape::MultiPolygon(
                polygons.with_values(polygons.iter().map(coalesce).collect::<Result<Vec<_>>>()?),
            ),
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("non-polygon shapes already validated"),
            crate::geometry::Shape::Extended(extended) => {
                return Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ));
            },
        };
        if !short_ring && validate_shape_in_frame(&staged, self.domain)?.is_none() {
            return Ok(Quantized::Valid(staged));
        }
        let resolved = self.resolve_collapsed_rings(&staged, original)?;
        if !short_ring && resolved == staged {
            Ok(Quantized::Invalid(staged))
        } else {
            self.validate(resolved)
        }
    }

    fn validate(&self, shape: Shape) -> Result<Quantized> {
        if validate_shape_in_frame(&shape, self.domain)?.is_none() {
            Ok(Quantized::Valid(shape))
        } else {
            Ok(Quantized::Invalid(shape))
        }
    }

    fn resolve_collapsed_rings(&self, rounded: &Shape, original: Option<&Shape>) -> Result<Shape> {
        match rounded {
            Shape::Polygon(polygon) => {
                let original = original.map(|source| {
                    let Shape::Polygon(original) = source else {
                        unreachable!("quantization retains polygon kind")
                    };
                    original
                });
                Ok(self.quantized_polygon(polygon, original)?.map_or_else(
                    || Shape::typed_empty(GeometryKind::Polygon, rounded.axes()),
                    Shape::Polygon,
                ))
            },
            Shape::MultiPolygon(polygons) => {
                let source_members = original.map(|source| {
                    let Shape::MultiPolygon(original) = source else {
                        unreachable!("quantization retains multipart kind")
                    };
                    original.members_with_values()
                });
                let mut source_members = source_members.into_iter().flatten();
                let mut members = Vec::with_capacity(polygons.member_count());
                for polygon in polygons.members_with_values() {
                    let source = source_members.next();
                    let member = match polygon {
                        MultiMember::Value(polygon) => {
                            let source = source.map(|member| {
                                let MultiMember::Value(original) = member else {
                                    unreachable!("quantization retains multipart positions")
                                };
                                original
                            });
                            match self.quantized_polygon(polygon, source)? {
                                Some(polygon) if polygon.is_full() => {
                                    return Ok(Shape::Polygon(polygon));
                                },
                                Some(polygon) => MultiMember::Value(polygon),
                                None => MultiMember::Empty,
                            }
                        },
                        MultiMember::Empty => MultiMember::Empty,
                    };
                    members.push(member);
                }
                Ok(Shape::MultiPolygon(MultiPolygon::try_new(
                    polygons.axes(),
                    members,
                )?))
            },
            Shape::Point(_)
            | Shape::MultiPoint(_)
            | Shape::LineString(_)
            | Shape::MultiLineString(_)
            | Shape::GeometryCollection(_)
            | Shape::Empty(..) => unreachable!("collapsed ring resolution is only for polygons"),
            crate::geometry::Shape::Extended(extended) => {
                Err(crate::geometry::GeometryErrorKind::curve_or_surface(
                    "this operation",
                    extended.kind(),
                ))
            },
        }
    }

    /// Resolve collapsed ring backgrounds from the corresponding unrounded
    /// records, while their shell/hole roles are still available.
    fn quantized_polygon(
        &self,
        rounded: &Polygon,
        original: Option<&Polygon>,
    ) -> Result<Option<Polygon>> {
        if rounded.is_full() {
            return Ok(Some(rounded.clone()));
        }
        let mut shell = None;
        let mut holes = Vec::new();
        let mut originals = original.into_iter().flat_map(Polygon::rings);
        for (index, rounded_ring) in rounded.rings().enumerate() {
            let original_ring = originals.next();
            let side = rounded
                .ring_interior(index)
                .expect("surface ring carries a side");
            let rounded_ring = dedup_ring(rounded_ring.coords())?.and_then(Ring::from_closed);
            if let Some(ring) = rounded_ring
                && self.has_areal_support(&ring, side)?
            {
                let boundary = SurfaceRing::new(ring, side);
                if index == 0 {
                    shell = Some(boundary);
                } else {
                    holes.push(boundary);
                }
                continue;
            }
            // A newly collapsed boundary needs an original side judgement.
            // A generic repair result does not carry that correspondence.
            let occupied = self.background(original_ring.ok_or_else(unresolved)?, side)?;
            // Hole sides stored on Polygon describe occupied polygon interior,
            // not the excluded side. If an invalid hole has no established
            // background, compact repair contributes no exclusion.
            if occupied.unwrap_or(index != 0) {
                continue;
            }
            return Ok(None);
        }
        Ok(Some(match shell {
            Some(shell) => Polygon::surface(shell, holes),
            None if holes.is_empty() => Polygon::full(),
            None => {
                let shell = holes.remove(0);
                Polygon::surface(shell, holes)
            },
        }))
    }

    fn background(&self, ring: &Ring, selected: SurfaceSide) -> Result<Option<bool>> {
        let (model, frame) = match self.domain {
            TopologyDomain::Chart(frame) => (GeometryModel::Chart, frame),
            TopologyDomain::Spherical(frame) => (GeometryModel::Spherical, frame),
            TopologyDomain::Cartesian => unreachable!("only a surface ring has a background"),
        };
        let access = self.context.metric_access().ok_or_else(|| {
            GeometryErrorKind::message(
                "geographic grid cleanup requires the source CRS surface metric",
            )
        })?;
        let metric = access()?;
        if model == GeometryModel::Spherical {
            let polygon = Polygon::surface(SurfaceRing::new(ring.clone(), selected), Vec::new());
            return topology::spherical_valid_ring_background(metric, polygon, frame);
        }
        Ok(SmallerRegionAdmission::new(model, frame, metric)
            .valid_smaller_side(ring)?
            .map(|small| selected != small))
    }

    /// Ask the existing model repair for dimensional support of an invalid
    /// rounded ring. XY-only probing must not request fields from remnants.
    fn has_areal_support(&self, ring: &Ring, side: SurfaceSide) -> Result<bool> {
        let ring = Ring::try_from_closed(ring.coords().force_2d()?)?;
        let shape = Shape::Polygon(Polygon::surface(SurfaceRing::new(ring, side), Vec::new()));
        Ok(self
            .repair_candidate(&shape, Dimension::Surface)?
            .is_none_or(|geometry| {
                !geometry.is_empty() && geometry.topological_dimension() == Dimension::Surface
            }))
    }
}

fn unresolved() -> crate::error::Error {
    GeometryErrorKind::repair_failed(
        "snap_to_grid(repair=True) could not establish a valid grid-aligned result",
    )
}

/// Ordinary repair can emit lower-dimensional remnants. Drop them at the
/// original homogeneous source boundary, before they can become a new input
/// to quantization or be confused with an independent collection member.
fn retain_dimension(repaired: Shape, source: &Shape) -> Result<Shape> {
    fn visit(shape: Shape, dimension: Dimension) -> Result<Option<Shape>> {
        if let Shape::GeometryCollection(members) = shape {
            let cleaned =
                members.try_filter_map_owned_members(|member| visit(member, dimension))?;
            return Ok((!cleaned.is_empty()).then_some(cleaned));
        }
        Ok((!shape.is_empty() && shape.topological_dimension() == dimension).then_some(shape))
    }
    Ok(
        visit(repaired, GeometryKind::of(source).topological_dimension())?
            .unwrap_or_else(|| Shape::typed_empty(GeometryKind::of(source), source.axes())),
    )
}
