//! Selected original spherical support lent to metric morphology.
//!
//! One original native construction lends normalized polygon-union boundaries,
//! residual lines and isolated sites. Independent input lines and points stay
//! with their own positive primitive owner; raw ring records remain bindings.

use std::collections::BTreeMap;
use std::ops::Range;

use crate::crs::{
    GeodesicMetric, NormalDistanceCurve, NormalDistanceSection, NormalSectionEndpoint,
};
use crate::error::Result;
use crate::geometry::graph::{ArealLayout, CellWalk, SelectedLayout, selected_layout};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::tessellation::exact::incidence::determinant3;
use crate::geometry::topology::SelectedSphericalComplex;
use crate::geometry::{ExactDyadic, GeometryErrorKind, Point, Polygon, Shape};

/// A boundary-free answer or one unchanged native source ready for footprints.
pub(super) enum Preparation<'source> {
    Complete(Shape),
    Native(NativeRegion<'source>),
}

/// Normalized polygon support and directed carrier indices in one native namespace.
pub(super) struct NativeRegion<'source> {
    pub(super) source: &'source SelectedSphericalComplex,
    /// Every boundary/residual-path dart in construction traversal order.
    pub(super) darts: Vec<u32>,
    /// Directed source ranges and their actual native closure.
    pub(super) paths: Vec<(Range<usize>, bool)>,
    /// Already-selected areal component labels and their oriented cycle ranges.
    pub(super) cycles: Vec<(usize, Range<usize>)>,
    /// Selected isolated original support; buffers synthesize XY only.
    pub(super) points: Vec<Point>,
}

/// Select polygon-origin support before sampling any metric primitive.
///
/// A positive Empty selection keeps its source loan so the composing owner can
/// still prepare independent original lines and points from that catalogue.
pub(super) fn prepare(source: &SelectedSphericalComplex, erosion: bool) -> Result<Preparation<'_>> {
    let polygons = source.conversion_polygon_support().ok_or_else(|| {
        GeometryErrorKind::message("buffer: normalized polygon support was not prepared")
    })?;
    let SelectedLayout {
        areal,
        lines,
        points,
    } = selected_layout(source, &polygons.union_selection());
    let cycles = match areal {
        ArealLayout::Full => {
            return Ok(Preparation::Complete(Shape::Polygon(Polygon::full())));
        },
        ArealLayout::Empty if erosion => {
            return Ok(Preparation::Complete(Shape::empty_polygon()));
        },
        ArealLayout::Empty => Vec::new(),
        ArealLayout::Boundaries(cycles) => cycles,
    };
    let capacity = cycles.iter().fold(0_usize, |count, (_, walk)| {
        count.saturating_add(walk.darts().len())
    });
    let capacity = if erosion {
        capacity
    } else {
        lines.iter().fold(capacity, |count, walk| {
            count.saturating_add(walk.darts().len())
        })
    };
    let mut result = NativeRegion {
        source,
        darts: Vec::with_capacity(capacity),
        paths: Vec::with_capacity(cycles.len().saturating_add(if erosion {
            0
        } else {
            lines.len()
        })),
        cycles: Vec::with_capacity(cycles.len()),
        points: Vec::with_capacity(if erosion { 0 } else { points.len() }),
    };
    for (component, walk) in cycles {
        let range = result.append_walk(&walk, true)?;
        result.cycles.push((component, range));
    }
    if !erosion {
        // Relatively lower-dimensional selected support contributes to positive
        // expansion, but cannot survive regularized erosion as an areal result.
        for walk in lines {
            let first = result
                .source
                .span(*walk.darts().first().expect("a source walk is nonempty"))
                .nodes()[0];
            let last = result
                .source
                .span(*walk.darts().last().expect("a source walk is nonempty"))
                .nodes()[1];
            result.append_walk(&walk, first == last)?;
        }
        for node in points {
            let ([x, y], _) = result.source.node(node);
            result.points.push(Point::new_raw_xy(x, y));
        }
    }
    Ok(Preparation::Native(result))
}

impl NativeRegion<'_> {
    /// Directed carrier in this region's concatenated walk census.
    #[expect(
        clippy::indexing_slicing,
        reason = "walk and section ranges are issued in this native region's dart column"
    )]
    fn dart(&self, carrier: usize) -> u32 {
        self.darts[carrier]
    }

    /// Geometric carriers of one normalized polygon-origin support.
    ///
    /// Only adjacent continuing pieces of one canonical walk coalesce. Original
    /// bindings can prove a conditioning continuation, but cannot join disjoint
    /// occupied branches or create additional positive supplies.
    pub(super) fn carrier_classes(&self) -> Result<Vec<usize>> {
        let mut groups = crate::collections::UnionFind::new(self.darts.len());
        for (path, cyclic) in &self.paths {
            for incoming in path.clone().take(path.len().saturating_sub(1)) {
                let outgoing = incoming.wrapping_add(1);
                if self.continues(incoming, outgoing)? {
                    groups.union(incoming, outgoing);
                }
            }
            if *cyclic
                && let Some(last) = path.clone().last()
                && self.continues(last, path.start)?
            {
                groups.union(last, path.start);
            }
        }
        (0..self.darts.len())
            .map(|source| groups.find_with_work(source, &mut crate::work::Unmetered))
            .collect()
    }

    /// Whether adjacent pieces continue one directed geometric carrier.
    ///
    /// Shared original bindings prove conditioning continuations. Exact native
    /// incidence also recognizes collinear authored subdivisions; neither creates
    /// a styled corner or an additional positive supply.
    pub(super) fn continues(&self, incoming: usize, outgoing: usize) -> Result<bool> {
        const fn cyclic_pairs([x, y, z]: &[ExactDyadic; 3]) -> [[&ExactDyadic; 2]; 3] {
            [[y, z], [z, x], [x, y]]
        }

        let incoming = self.source.span(self.dart(incoming));
        let outgoing = self.source.span(self.dart(outgoing));
        let mut roots: Vec<_> = incoming
            .source_bindings()
            .map(|(binding, forward)| (binding.root(), forward))
            .collect();
        roots.sort_unstable();
        roots.dedup();
        if outgoing
            .source_bindings()
            .any(|(binding, forward)| roots.binary_search(&(binding.root(), forward)).is_ok())
        {
            return Ok(true);
        }
        // Authored subdivisions of the same represented great circle are
        // geometric continuations too. Raw record identity is not the test.
        let [first, middle] = incoming.nodes();
        let [_, last] = outgoing.nodes();
        let [a, b, c] =
            [first, middle, last].map(|node| self.source.node(node).1.map(ExactDyadic::from_f64));
        let zero = ExactSign::Zero;
        if determinant3(&a, &b, &c)?.sign() != zero {
            return Ok(false);
        }
        for (([ax, ay], [bx, by]), [cx, cy]) in cyclic_pairs(&a)
            .into_iter()
            .zip(cyclic_pairs(&b))
            .zip(cyclic_pairs(&c))
        {
            let before = ax.try_product(by)?.try_subtract(ay.try_product(bx)?)?;
            if before.sign() != zero {
                let after = bx.try_product(cy)?.try_subtract(by.try_product(cx)?)?;
                return Ok(before.sign() == after.sign());
            }
        }
        Ok(false)
    }

    /// Lend prepared actual native sections while their original providers live.
    ///
    /// Reuse one numerical original-curve provider per eligible original root;
    /// native span endpoints and rays define each restricted geometry. Projected
    /// endpoint metadata never refits or trims a native carrier. No original
    /// field inverse executes during this XY-only preparation.
    pub(super) fn with_sections<T>(
        &self,
        metric: &GeodesicMetric,
        run: impl FnOnce(&[NormalDistanceSection<'_>]) -> Result<T>,
    ) -> Result<T> {
        let mut roots = BTreeMap::new();
        let mut curves =
            Vec::with_capacity(self.darts.len().min(self.source.sources().edge_count()));
        for &dart in &self.darts {
            let binding = self
                .source
                .span(dart)
                .source_bindings()
                .next()
                .expect("prepared native spans have original bindings")
                .0;
            let root = binding.root();
            if let std::collections::btree_map::Entry::Vacant(entry) = roots.entry(root) {
                let Some(RootSourceData::SphericalEdge { frame, points }) =
                    binding.sources().source_root(root)
                else {
                    return Err(GeometryErrorKind::message(
                        "selected native buffer span has no original spherical edge",
                    ));
                };
                let curve = NormalDistanceCurve::new(*frame, points)?.ok_or_else(|| {
                    GeometryErrorKind::message(
                        "a nonconstant native buffer span has a constant original carrier",
                    )
                })?;
                entry.insert(curves.len());
                curves.push(curve);
            }
        }
        let mut sections = Vec::with_capacity(self.darts.len());
        for &dart in &self.darts {
            let span = self.source.span(dart);
            let binding = span
                .source_bindings()
                .next()
                .expect("prepared native spans have original bindings")
                .0;
            let nodes = span.nodes();
            let rays = nodes.map(|node| self.source.node(node).1);
            let [first, last] = nodes;
            let [first_ray, last_ray] = rays;
            let endpoints = [(first, first_ray), (last, last_ray)]
                .map(|(node, ray)| NormalSectionEndpoint::Projected { node, ray });
            #[expect(
                clippy::indexing_slicing,
                reason = "the first pass enrolled the same directed span bindings in the root and provider columns"
            )]
            let curve = &curves[roots[&binding.root()]];
            sections.push(NormalDistanceSection::native(
                curve,
                endpoints,
                rays,
                &metric.geodesic,
            )?);
        }
        run(&sections)
    }

    /// Retain actual directed native carriers with original bindings.
    fn append_walk(&mut self, walk: &CellWalk, cyclic: bool) -> Result<Range<usize>> {
        let begin = self.darts.len();
        for &dart in walk.darts() {
            if self.source.span(dart).source_bindings().next().is_none() {
                return Err(GeometryErrorKind::message(
                    "selected spherical buffer support has no original carrier binding",
                ));
            }
            self.darts.push(dart);
        }
        let range = begin..self.darts.len();
        self.paths.push((range.clone(), cyclic));
        Ok(range)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::space::DirectedRegionAdmission;

    fn original(shape: Shape) -> SelectedSphericalComplex {
        let shape = DirectedRegionAdmission::default()
            .admit(&shape)
            .unwrap_or(shape);
        SelectedSphericalComplex::build_original_rows(&[shape], GeographicFrame::crs84()).unwrap()
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn independent_original_lines_do_not_enter_normalized_polygon_primitives() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON EMPTY,LINESTRING(-30 0,30 0),LINESTRING(-10 0,60 0))",
        )
        .unwrap();
        let source = original(shape);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("positive preparation retains the original source loan");
        };
        assert!(region.darts.is_empty());
        assert!(region.points.is_empty());
        assert!(region.paths.is_empty());
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn cancelled_coincident_member_does_not_supply_a_miter_channel() {
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(LINESTRING(-30 0,0 0,0 30),\
             POLYGON((-30 0,0 0,0 30,-30 0),(-30 0,0 30,0 0,-30 0)))",
        )
        .unwrap();
        let source = original(shape);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("positive preparation retains the original source loan");
        };
        assert!(region.darts.is_empty());
        assert!(region.points.is_empty());
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn cancelled_spur_roots_do_not_multiply_normalized_geometric_supply() {
        let shape =
            crate::io::parse_wkt("POLYGON((-20 -80,0 -80,0 85,0 -80,0 80,-20 -80))").unwrap();
        let source = original(shape);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("the polygon retains its ordinary selected triangle");
        };
        let classes = region.carrier_classes().unwrap();
        let mut meridian = None;
        let mut saw_multiple = false;
        for (index, &dart) in region.darts.iter().enumerate() {
            let points = region
                .source
                .span(dart)
                .nodes()
                .map(|node| source.node(node).0);
            if points.iter().all(|point| point[0] == 0.0) {
                let class = *meridian.get_or_insert(classes[index]);
                assert_eq!(classes[index], class);
                saw_multiple |= source.span(dart).source_bindings().count() > 1;
            }
        }
        assert!(meridian.is_some());
        assert!(
            saw_multiple,
            "actual canceled occurrences remain field bindings"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn cancelled_original_support_and_boundary_free_full_remain_distinct() {
        let cancelled =
            crate::io::parse_wkt("POLYGON((0 0,10 0,10 10,0 10,0 0),(0 0,0 10,10 10,10 0,0 0))")
                .unwrap();
        for erosion in [false, true] {
            let source = original(cancelled.clone());
            match prepare(&source, erosion).unwrap() {
                Preparation::Complete(empty) => assert!(empty.is_empty()),
                Preparation::Native(empty) => {
                    assert!(empty.darts.is_empty());
                    assert!(empty.points.is_empty());
                },
            }
            let source = original(Shape::Polygon(Polygon::full()));
            let Preparation::Complete(full) = prepare(&source, erosion).unwrap() else {
                panic!("Full has no fabricated boundary");
            };
            assert!(matches!(full, Shape::Polygon(polygon) if polygon.is_full()));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn selected_shell_and_hole_lend_one_original_areal_component() {
        let source = crate::io::parse_wkt(
            "POLYGON((-20 -10,20 -10,20 10,-20 10,-20 -10),(-5 -5,-5 5,5 5,5 -5,-5 -5))",
        )
        .unwrap();
        let source = original(source);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("the original annulus has proper selected area");
        };
        assert_eq!(region.cycles.len(), 2);
        assert_eq!(region.cycles[0].0, region.cycles[1].0);
        assert!(region.paths.iter().all(|(_, cyclic)| *cyclic));
        assert!(region.points.is_empty());
        for (range, _) in &region.paths {
            for &dart in &region.darts[range.clone()] {
                assert!(region.source.span(dart).source_bindings().next().is_some());
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical construction")]
    fn collapsed_areal_line_support_expands_but_does_not_survive_erosion() {
        let source = crate::io::parse_wkt("POLYGON((0 0,10 0,20 0,0 0))").unwrap();
        let source = original(source);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("collapsed selected line support has a positive neighborhood");
        };
        assert!(region.cycles.is_empty());
        assert!(!region.darts.is_empty());
        let Preparation::Complete(empty) = prepare(&source, true).unwrap() else {
            panic!("regularized areal erosion discards lower-dimensional support");
        };
        assert!(empty.is_empty());
    }

    #[rstest::rstest]
    #[case::flat(crate::geometry::BufferCapStyle::Flat, false)]
    #[case::round(crate::geometry::BufferCapStyle::Round, true)]
    #[cfg_attr(miri, ignore = "native spherical and PROJ construction")]
    fn original_retrace_neighborhood_keeps_independent_line_caps(
        #[case] cap: crate::geometry::BufferCapStyle,
        #[case] line_end: bool,
    ) {
        use crate::crs::ResolvedMetric;
        use crate::crs::frame::Frame;
        use crate::geometry::space::{GeometryModel, Space};
        use crate::geometry::topology::{SphericalCoverage, spherical_site};
        use crate::geometry::{BufferJoinStyle, BufferSide, ExpansionBudget, TopologyDomain};
        let frame = GeographicFrame::crs84();
        let resolved = ResolvedMetric::Geodesic(
            GeodesicMetric::from_retained("OGC:CRS84", frame, 1e6, 0.0, None).unwrap(),
        );
        let space = Space::new(Frame::Crs("OGC:CRS84".into()), GeometryModel::Spherical).unwrap();
        let shape = crate::io::parse_wkt(
            "GEOMETRYCOLLECTION(POLYGON((190 0,200 0,195 0,190 0)),LINESTRING(1000 0,1000 10))",
        )
        .unwrap();
        let shape = DirectedRegionAdmission::default().admit(&shape).unwrap();
        let buffered = super::super::geographic_buffer(
            &shape,
            &resolved,
            &space,
            super::super::GeographicBufferOptions {
                distance: 10000.0,
                cap,
                join: BufferJoinStyle::Round,
                miter_limit: 5.0,
                side: BufferSide::Both,
                tolerance: Some(2.0),
            },
            &mut ExpansionBudget::new("buffer", "tolerance"),
        )
        .unwrap()
        .expect("a local spherical neighborhood is representable");
        let coverage =
            SphericalCoverage::build(&[buffered], TopologyDomain::Spherical(frame)).unwrap();
        let mut query = coverage.union_support().selected_query().unwrap();
        let ray = |x, y| gometry_spherical_sys::Ray {
            coordinates: spherical_site(frame, Point::new_raw_xy(x, y)).unwrap().ray,
        };
        // SAFETY: the source publication owner admits these finite query rays.
        unsafe {
            assert!(query.covers_point(ray(200.4, 0.0)).unwrap());
            assert_eq!(query.covers_point(ray(1000.0, 10.3)).unwrap(), line_end);
            assert!(!query.covers_point(ray(0.0, 60.0)).unwrap());
            assert!(!query.covers_point(ray(0.0, -60.0)).unwrap());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "native spherical and PROJ construction")]
    fn native_sections_restrict_geometry_before_any_original_inverse() {
        let source =
            crate::io::parse_wkt("POLYGON((-20 -10,20 -10,20 10,-20 10,-20 -10))").unwrap();
        let source = original(source);
        let Preparation::Native(region) = prepare(&source, false).unwrap() else {
            panic!("the source has a proper selected boundary");
        };
        let model = crate::crs::metric_model(Some("OGC:CRS84")).unwrap();
        let metric = GeodesicMetric::from_model(&model).unwrap().unit_surface();
        region
            .with_sections(&metric, |sections| {
                assert_eq!(sections.len(), region.darts.len());
                for (&dart, section) in region.darts.iter().zip(sections) {
                    for parameter in [0.0, 0.5, 1.0] {
                        let expected = region.source.span(dart).sample_xy(parameter)?;
                        let actual = section.source_point(parameter)?;
                        // Normalized-linear and angular parameters share their
                        // endpoints and midpoint, even on a restricted fragment.
                        assert!((actual.x - expected.x).abs() <= 2.0e-12);
                        assert!((actual.y - expected.y).abs() <= 2.0e-12);
                    }
                }
                Ok(())
            })
            .unwrap();
    }
}
