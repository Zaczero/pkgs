//! Coordinate and primitive admission when stored records acquire a new Space.
//!
//! This checks representation, not polygon validity. Physical measurement's
//! coordinate-only admission stays independent of the source edge model.

use super::{GeometryModel, Space};
use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geographic::retained_exact::sites::split_rational_native_site_with_work;
use crate::geometry::storage::areal::PolygonRegionRow;
use crate::geometry::storage::{PackedRow, ShapeRow};
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    Component, CoordSeq, CoordWindow, Coordinates, ExactRational, GeographicPrepared,
    GeometryErrorKind, Polygon, PreparedPlan, Ring, RingKind, RingWinding, RunIdentity, Shape,
    graph_relate_data_geographic, ring_kind_columns, ring_winding, same_topological_coordinate,
};
use crate::work::Unmetered;

/// Target representation checks resolved once for scalar or array input.
#[derive(Clone)]
pub(crate) enum ReinterpretationAdmission {
    /// A geographic source must have bounded planar polygon interiors.
    Planar {
        source: Space,
        frame: GeographicFrame,
    },
    /// Periodic chart coordinates, without spherical edge restrictions.
    Chart(GeographicFrame),
    /// Geographic coordinates and defined minor normal-sphere arcs.
    Spherical(GeographicFrame),
}

impl ReinterpretationAdmission {
    /// Resolve the target's already-required geographic CRS without inspecting
    /// coordinates or choosing a polygon interior.
    ///
    /// Planar-to-Planar changes need no representation checks. A geographic
    /// source acquiring Planar interpretation checks selected support in the
    /// source model before dropping ring-side metadata.
    pub(crate) fn new(source: &Space, target: &Space) -> Result<Option<Self>> {
        Self::new_at(source, target, None)
    }

    /// Resolve admission against the same runtime snapshot as a transform.
    pub(crate) fn new_with_state(
        source: &Space,
        target: &Space,
        state: &crate::crs::RuntimeState,
    ) -> Result<Option<Self>> {
        Self::new_at(source, target, Some(state))
    }

    fn new_at(
        source: &Space,
        target: &Space,
        state: Option<&crate::crs::RuntimeState>,
    ) -> Result<Option<Self>> {
        if target.model() == GeometryModel::Planar {
            if source.model() == GeometryModel::Planar {
                return Ok(None);
            }
            let crs = source.crs_str().expect("geographic Space has a CRS");
            let info = match state {
                Some(state) => crate::crs::info_with_state(crs, state)?,
                None => crate::crs::info(crs)?,
            };
            let frame = info
                .geographic_frame()
                .expect("geographic Space admission established its CRS domain");
            return Ok(Some(Self::Planar {
                source: source.clone(),
                frame,
            }));
        }
        let crs = target.crs_str().expect("geographic Space has a CRS");
        let info = match state {
            Some(state) => crate::crs::info_with_state(crs, state)?,
            None => crate::crs::info(crs)?,
        };
        let frame = info
            .geographic_frame()
            .expect("geographic Space admission established its CRS domain");
        Ok(Some(match target.model() {
            GeometryModel::Chart => Self::Chart(frame),
            GeometryModel::Spherical => Self::Spherical(frame),
            GeometryModel::Planar => unreachable!("handled before resolving a geographic CRS"),
        }))
    }

    /// Admit a present row directly from its borrowed storage. Missing rows are
    /// excluded by the caller before reaching this operation.
    pub(crate) fn row(&self, row: ShapeRow<'_>) -> Result<()> {
        let frame = match self {
            Self::Planar { source, frame } => return admit_planar_row(row, source, *frame),
            Self::Chart(frame) | Self::Spherical(frame) => *frame,
        };
        let curve = match row {
            ShapeRow::Shape(shape) => shape.extended_kind(),
            ShapeRow::Handle(handle) => handle.shape().extended_kind(),
            ShapeRow::Point(_) | ShapeRow::Packed(_) => None,
        };
        if let Some(kind) = curve {
            return Err(crate::geometry::GeometryErrorKind::planar_only(kind));
        }
        crate::crs::ensure_geographic_row_in_frame(frame, row)?;
        if matches!(self, Self::Chart(_)) {
            return Ok(());
        }
        match row {
            ShapeRow::Shape(shape) => admit_spherical_shape(frame, shape),
            ShapeRow::Handle(handle) => admit_spherical_shape(frame, handle.shape()),
            ShapeRow::Point(_) | ShapeRow::Packed(PackedRow::Points { .. }) => Ok(()),
            ShapeRow::Packed(PackedRow::Lines { .. }) => admit_spherical_chain(
                frame,
                row.line_coords()
                    .expect("line row has coordinates")
                    .columns(),
            ),
            ShapeRow::Packed(PackedRow::Polygons { .. }) => {
                for ring in row.polygon_rings().expect("polygon row has stored rings") {
                    admit_spherical_chain(frame, ring.columns())?;
                }
                Ok(())
            },
        }
    }
}

fn admit_planar_row(
    row: ShapeRow<'_>,
    source_space: &Space,
    source_frame: GeographicFrame,
) -> Result<()> {
    match row {
        ShapeRow::Shape(shape) => admit_planar_shape(shape, source_space, source_frame),
        ShapeRow::Handle(handle) => admit_planar_shape(handle.shape(), source_space, source_frame),
        ShapeRow::Packed(packed) => admit_planar_packed_row(packed, source_space, source_frame),
        ShapeRow::Point(_) => Ok(()),
    }
}

fn admit_planar_shape(
    shape: &Shape,
    source_space: &Space,
    source_frame: GeographicFrame,
) -> Result<()> {
    if shape.has_full_polygon() {
        return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
    }
    shape.try_for_each_first_component(&mut |component| match component {
        Component::Polygon(polygon) => admit_planar_polygon(polygon, source_space, source_frame),
        Component::Point(_) | Component::LineString(_) => Ok(()),
    })
}

fn admit_planar_packed_row(
    row: PackedRow<'_>,
    source_space: &Space,
    source_frame: GeographicFrame,
) -> Result<()> {
    let Some(region) = row.polygon_region() else {
        return Ok(());
    };
    match region {
        PolygonRegionRow::Empty | PolygonRegionRow::Planar => Ok(()),
        PolygonRegionRow::Full => Err(GeometryErrorKind::FullRequiresGeographicSpace.into()),
        PolygonRegionRow::Surface(sides) => {
            let PackedRow::Polygons {
                coords,
                ring_offsets,
                rings_start,
                rings_end,
                ..
            } = row
            else {
                unreachable!("only packed polygons carry selected ring sides")
            };
            debug_assert_eq!(sides.len(), rings_end.wrapping_sub(rings_start));
            for (index, (ring_index, &side)) in
                (rings_start..rings_end).zip(sides.iter()).enumerate()
            {
                let vertices = crate::geometry::storage::packed_polygon_vertex_window!(
                    ring_offsets.as_slice(),
                    ring_index..ring_index.wrapping_add(1),
                );
                let coordinates = coords.view(CoordWindow::from_range(vertices, coords.len()));
                admit_planar_ring(&coordinates, side, index != 0, source_space, source_frame)?;
            }
            Ok(())
        },
    }
}

fn admit_planar_polygon(
    polygon: &Polygon,
    source_space: &Space,
    source_frame: GeographicFrame,
) -> Result<()> {
    if polygon.is_full() {
        return Err(GeometryErrorKind::FullRequiresGeographicSpace.into());
    }
    for (index, ring) in polygon.rings().enumerate() {
        if let Some(side) = polygon.ring_interior(index) {
            admit_planar_ring(ring.coords(), side, index != 0, source_space, source_frame)?;
        }
    }
    Ok(())
}

fn admit_planar_ring(
    ring: &impl Coordinates,
    polygon_interior_side: SurfaceSide,
    hole: bool,
    source_space: &Space,
    source_frame: GeographicFrame,
) -> Result<()> {
    let selected_region_side = if hole {
        polygon_interior_side.reversed()
    } else {
        polygon_interior_side
    };
    let kind = ring
        .xy_columns()
        .map_or(RingKind::Winding, |(xs, ys)| ring_kind_columns(xs, ys));
    if kind == RingKind::Collapsed {
        // A collinear surface ring has collapsed support in both models; its
        // selected side does not name an unbounded exterior.
        return Ok(());
    }
    // Normalize to XY before classifying support; Z/M do not decide whether
    // both geographic sides retain the same collapsed trace.
    let (xs, ys) = ring.xy_columns().map_or_else(
        || {
            let points = ring.iter_coords().collect::<Vec<_>>();
            (
                points.iter().map(|point| point.x).collect(),
                points.iter().map(|point| point.y).collect(),
            )
        },
        |(xs, ys)| (xs.to_vec(), ys.to_vec()),
    );
    let xy_ring = Ring::try_from_closed(CoordSeq::try_from_vecs(xs, ys, None, None)?)?;
    if ring_winding(&xy_ring) == RingWinding::Degenerate
        && ring_has_collapsed_selected_support(&xy_ring, source_space.model(), source_frame)?
    {
        return Err(GeometryErrorKind::SelectedRingSupportRequiresGeographicSpace.into());
    }
    // Normalize traversal before checking the selected side. Nonzero winding
    // supplies the direction; zero-winding invalid loops use canonical XY.
    let (_, canonical_reversed) = super::regions::canonical_ring(&xy_ring)?;
    let axes = source_frame.orientation();
    let frame_reverses_orientation = axes.longitude_east() != axes.latitude_north();
    let canonical_side = if canonical_reversed ^ frame_reverses_orientation {
        selected_region_side.reversed()
    } else {
        selected_region_side
    };
    if canonical_side == SurfaceSide::Left {
        Ok(())
    } else {
        Err(GeometryErrorKind::SelectedExteriorRequiresGeographicSpace.into())
    }
}

fn ring_has_collapsed_selected_support(
    ring: &Ring,
    source_model: GeometryModel,
    frame: GeographicFrame,
) -> Result<bool> {
    let surface = |side| {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring.clone(), side),
            Vec::new(),
        ))
    };
    let left = surface(SurfaceSide::Left);
    let right = surface(SurfaceSide::Right);
    let relation = match source_model {
        GeometryModel::Planar => {
            unreachable!("Planar reinterpretation admission requires a geographic source")
        },
        GeometryModel::Chart => {
            let left_plan = PreparedPlan::transient(&left);
            let right_plan = PreparedPlan::transient(&right);
            let left_cache = crate::geometry::FrameDependentCaches::default();
            let right_cache = crate::geometry::FrameDependentCaches::default();
            let left = GeographicPrepared::try_new(&left_plan, &left_cache, frame)?;
            let right = GeographicPrepared::try_new(&right_plan, &right_cache, frame)?;
            graph_relate_data_geographic(left, right)?
        },
        GeometryModel::Spherical => crate::geometry::spherical_relate(&left, &right, frame)?,
    };
    Ok(relation.is_equal_topo() && !relation.is_disjoint())
}

fn admit_spherical_shape(frame: GeographicFrame, shape: &Shape) -> Result<()> {
    shape.try_for_each_first_segment_chain(RunIdentity::XY, |chain| {
        admit_spherical_chain(frame, (chain.xs(), chain.ys()))
    })
}

/// A spherical edge is undefined only at exact antipodes. Scan aligned XY
/// columns after geographic ingress; longitudes matter only for opposite
/// latitudes, and coincident chart-pole spellings are handled before them.
fn admit_spherical_chain(frame: GeographicFrame, (xs, ys): (&[f64], &[f64])) -> Result<()> {
    debug_assert_eq!(xs.len(), ys.len());
    let pole = frame.pole();
    for (&longitudes, &[start, end]) in xs.array_windows::<2>().zip(ys.array_windows::<2>()) {
        // Ingress admits just one exterior ULP, interpreted as the pole.
        // Elsewhere latitude is the original value (apart from signed zero).
        if start.abs() >= pole && end.abs() >= pole {
            if start.is_sign_negative() != end.is_sign_negative() {
                return Err(GeometryErrorKind::AntipodalSphericalEdge.into());
            }
            continue;
        }
        if same_topological_coordinate(start, -end) {
            admit_opposite_latitude_longitudes(frame, longitudes)?;
        }
    }
    Ok(())
}

/// Reject a mathematical half-turn between nonpolar opposite latitudes.
fn admit_opposite_latitude_longitudes(
    frame: GeographicFrame,
    [start, end]: [f64; 2],
) -> Result<()> {
    let axis = frame.longitude();
    // Held-factor coordinates are rational radians, so their rounded
    // binary64 half-period is not the mathematical half-turn.
    if axis.unit().recognized_period().is_none() {
        return Ok(());
    }
    let difference = ExactRational::from_f64(end)
        .try_subtract_with_work(&ExactRational::from_f64(start), &mut Unmetered)?;
    let (residual, _) = split_rational_native_site_with_work(
        &difference,
        axis.period(),
        axis.half_period(),
        &mut Unmetered,
    )?;
    if residual
        .try_cmp_with_work(
            &ExactRational::from_f64(-axis.half_period()),
            &mut Unmetered,
        )?
        .is_eq()
    {
        Err(GeometryErrorKind::AntipodalSphericalEdge.into())
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::frame::Frame;
    use crate::geometry::Point;

    fn ring(points: &[[f64; 2]]) -> Ring {
        Ring::closed(
            points
                .iter()
                .map(|[x, y]| Point::new_raw_xy(*x, *y))
                .collect(),
        )
        .unwrap()
    }

    fn surface_polygon(
        shell: &[[f64; 2]],
        shell_side: SurfaceSide,
        holes: &[(&[[f64; 2]], SurfaceSide)],
    ) -> Shape {
        Shape::Polygon(Polygon::surface(
            SurfaceRing::new(ring(shell), shell_side),
            holes
                .iter()
                .map(|(coordinates, side)| SurfaceRing::new(ring(coordinates), *side))
                .collect(),
        ))
    }

    fn planar_admission() -> ReinterpretationAdmission {
        let source = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let target = Space::planar(source.frame().clone());
        ReinterpretationAdmission::new(&source, &target)
            .unwrap()
            .unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn planar_reinterpretation_uses_geographic_axis_handedness() {
        const WEST_POSITIVE: &str = concat!(
            "GEOGCRS[\"WGS 84 west\",",
            "DATUM[\"World Geodetic System 1984\",",
            "ELLIPSOID[\"WGS 84\",6378137,298.257223563]],",
            "PRIMEM[\"Greenwich\",0,ANGLEUNIT[\"degree\",0.017453292519943295]],",
            "CS[ellipsoidal,2],AXIS[\"Longitude\",west,ORDER[1]],",
            "AXIS[\"Latitude\",north,ORDER[2]],",
            "ANGLEUNIT[\"degree\",0.017453292519943295]]"
        );
        let shell = [[0.0, 0.0], [-1.0, 0.0], [-1.0, 1.0], [0.0, 1.0], [0.0, 0.0]];
        let bounded_west = surface_polygon(&shell, SurfaceSide::Left, &[]);
        let west_source = Space::new(
            crate::Frame::new(Some(WEST_POSITIVE.into()), None).unwrap(),
            GeometryModel::Spherical,
        )
        .unwrap();
        let west_admission = ReinterpretationAdmission::new(
            &west_source,
            &Space::planar(west_source.frame().clone()),
        )
        .unwrap()
        .unwrap();
        west_admission.row(ShapeRow::Shape(&bounded_west)).unwrap();

        let east_source = Space::new(
            crate::Frame::new(Some("OGC:CRS84".into()), None).unwrap(),
            GeometryModel::Spherical,
        )
        .unwrap();
        let east_admission = ReinterpretationAdmission::new(
            &east_source,
            &Space::planar(east_source.frame().clone()),
        )
        .unwrap()
        .unwrap();
        assert!(matches!(
            east_admission
                .row(ShapeRow::Shape(&bounded_west))
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                GeometryErrorKind::SelectedExteriorRequiresGeographicSpace
            )
        ));
    }

    #[rstest::rstest]
    #[case::scalar(false)]
    #[case::packed(true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn target_model_admission_distinguishes_chart_and_spherical_edges(#[case] packed: bool) {
        let source = crate::io::parse_wkt("LINESTRING (15 30, 195 -30)").unwrap();
        let storage = packed.then(|| {
            crate::array::PyGeometryArray::storage_from_shapes(vec![source.clone()]).unwrap()
        });
        let row = storage
            .as_ref()
            .map_or(ShapeRow::Shape(&source), |storage| storage.row(0));
        let frame = Frame::Crs("OGC:CRS84".into());
        ReinterpretationAdmission::new(
            &Space::default(),
            &Space::new(frame.clone(), GeometryModel::Chart).unwrap(),
        )
        .unwrap()
        .unwrap()
        .row(row)
        .unwrap();
        let error = ReinterpretationAdmission::new(
            &Space::default(),
            &Space::new(frame, GeometryModel::Spherical).unwrap(),
        )
        .unwrap()
        .unwrap()
        .row(row)
        .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
        ));
    }

    #[rstest::rstest]
    #[case::scalar(false, false)]
    #[case::packed(true, false)]
    #[case::collection(false, true)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native PROJ FFI")]
    fn planar_reinterpretation_rejects_full_without_reading_coordinates(
        #[case] packed: bool,
        #[case] nested: bool,
    ) {
        let full = Shape::Polygon(crate::geometry::Polygon::full());
        let source = if nested {
            Shape::geometry_collection(vec![Shape::Point(Point::new_raw_xy(1.0, 2.0)), full])
                .unwrap()
        } else {
            full
        };
        let storage = packed.then(|| {
            crate::array::PyGeometryArray::storage_from_shapes(vec![source.clone()]).unwrap()
        });
        let row = storage
            .as_ref()
            .map_or(ShapeRow::Shape(&source), |storage| storage.row(0));
        for model in [GeometryModel::Chart, GeometryModel::Spherical] {
            let space = Space::new(Frame::Crs("OGC:CRS84".into()), model).unwrap();
            let admission = ReinterpretationAdmission::new(&space, &Space::default())
                .unwrap()
                .unwrap();
            let error = admission.row(row).unwrap_err();
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(GeometryErrorKind::FullRequiresGeographicSpace)
            ));
            // The same target accepts a finite point: it does not reject the
            // model change itself or apply geographic coordinate validation.
            admission
                .row(ShapeRow::Point(Point::new_raw_xy(1.0, 2.0)))
                .unwrap();
        }
    }

    #[test]
    fn planar_reinterpretation_rejects_selected_exteriors_across_storage_forms() {
        const CCW: &[[f64; 2]] = &[[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [0.0, 2.0], [0.0, 0.0]];
        let exterior = surface_polygon(CCW, SurfaceSide::Right, &[]);
        let packed =
            crate::array::PyGeometryArray::storage_from_shapes(vec![exterior.clone()]).unwrap();
        let collection = Shape::geometry_collection(vec![exterior.clone()]).unwrap();
        let admission = planar_admission();

        let scalar_error = admission.row(ShapeRow::Shape(&exterior)).unwrap_err();
        let packed_error = admission.row(packed.row(0)).unwrap_err();
        let collection_error = admission.row(ShapeRow::Shape(&collection)).unwrap_err();
        for error in [scalar_error, packed_error, collection_error] {
            assert!(matches!(
                error.kind(),
                crate::error::ErrorKind::Geometry(
                    GeometryErrorKind::SelectedExteriorRequiresGeographicSpace
                )
            ));
        }
    }

    #[test]
    fn planar_reinterpretation_keeps_bounded_clockwise_shells_and_holes() {
        const CCW: &[[f64; 2]] = &[[0.0, 0.0], [2.0, 0.0], [2.0, 2.0], [0.0, 2.0], [0.0, 0.0]];
        const CW: &[[f64; 2]] = &[[0.0, 0.0], [0.0, 2.0], [2.0, 2.0], [2.0, 0.0], [0.0, 0.0]];
        let admission = planar_admission();

        let clockwise_shell = surface_polygon(CW, SurfaceSide::Right, &[]);
        admission.row(ShapeRow::Shape(&clockwise_shell)).unwrap();
        let bounded_hole = surface_polygon(CCW, SurfaceSide::Left, &[(CW, SurfaceSide::Left)]);
        admission.row(ShapeRow::Shape(&bounded_hole)).unwrap();

        let exterior_hole = surface_polygon(CCW, SurfaceSide::Left, &[(CW, SurfaceSide::Right)]);
        assert!(matches!(
            admission
                .row(ShapeRow::Shape(&exterior_hole))
                .unwrap_err()
                .kind(),
            crate::error::ErrorKind::Geometry(
                GeometryErrorKind::SelectedExteriorRequiresGeographicSpace
            )
        ));
    }

    #[rstest::rstest]
    #[case::equatorial([0.0, 0.0], [180.0, 0.0])]
    #[case::oblique([15.0, 30.0], [195.0, -30.0])]
    #[case::poles([17.0, 90.0], [-8.0, -90.0])]
    #[case::exterior_pole_neighbor([17.0, 90.0_f64.next_up()], [-8.0, -90.0])]
    fn antipodal_spherical_endpoints_require_a_waypoint(
        #[case] start: [f64; 2],
        #[case] end: [f64; 2],
    ) {
        let error = admit_spherical_chain(
            GeographicFrame::crs84(),
            (&[start[0], end[0]], &[start[1], end[1]]),
        )
        .unwrap_err();
        assert!(matches!(
            error.kind(),
            crate::error::ErrorKind::Geometry(GeometryErrorKind::AntipodalSphericalEdge)
        ));
    }

    #[rstest::rstest]
    #[case::longitude_neighbor([0.0, 0.0], [180.0_f64.next_down(), 0.0])]
    #[case::latitude_neighbor([0.0, 30.0], [180.0, (-30.0_f64).next_up()])]
    #[case::coincident_alias([0.0, 0.0], [360.0, 0.0])]
    #[case::same_pole([17.0, 90.0], [-8.0, 90.0])]
    #[case::same_pole_with_exterior_spelling([17.0, 90.0], [-8.0, 90.0_f64.next_up()])]
    #[case::interior_pole_neighbor([17.0, 90.0_f64.next_down()], [-8.0, -90.0])]
    fn defined_spherical_endpoint_pairs_are_not_rejected_by_rounded_angle(
        #[case] start: [f64; 2],
        #[case] end: [f64; 2],
    ) {
        admit_spherical_chain(
            GeographicFrame::crs84(),
            (&[start[0], end[0]], &[start[1], end[1]]),
        )
        .unwrap();
    }
}
