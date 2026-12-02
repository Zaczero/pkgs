//! Selected-complex incidence and source-record controls before serialization.

use super::*;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{Polygon, Ring};

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn full_patches_share_twins_without_manufacturing_source_constraints() {
    let complex =
        SelectedSphericalComplex::build(&Shape::Polygon(Polygon::full()), GeographicFrame::crs84())
            .unwrap();
    assert!(matches!(complex.selected_layout().areal, ArealLayout::Full));
    assert_eq!(complex.sources().edge_count(), 0);
    assert!(complex.sources().points.is_empty());
    assert_eq!(complex.isolated_sites().count(), 0);
    assert_eq!(complex.node_count(), 0);
    assert_eq!(complex.span_count(), 0);
    let atlas = complex.computational_atlas();
    assert!(std::ptr::eq(atlas.original_source(), &raw const complex));
    assert!(
        atlas.span_count() > 0,
        "proof consumers retain computational guards"
    );
    for span in 0..atlas.span_count() {
        let span = atlas.span((span as u32).wrapping_mul(2));
        assert!(span.is_shared_cut());
        assert!(span.semantic_dart().is_none());
        assert!(span.projective_nominations().is_none());
        for node in span.nodes() {
            let location = atlas.node(node);
            assert_eq!(location.id(), node);
            assert!(matches!(
                location.origin(),
                SphericalPatchOrigin::Structural
            ));
            assert!(location.direction().iter().any(|lane| !lane.is_zero()));
        }
    }
    for face in 0..atlas.face_count() {
        assert!(complex.face_selected(atlas.original_face(face as u32)));
    }
    for node in 0..atlas.node_count() {
        let node = atlas.node(node as u32);
        assert!(node.source_location().unwrap().is_none());
        let point = node.sample_xy().unwrap();
        assert!(
            point.z().is_none() && point.m().is_none(),
            "pure computational corners have coordinates but no invented original field donors"
        );
    }
    let mut darts = Vec::new();
    for span in 0..atlas.span_count() {
        for dart in [
            (span as u32).wrapping_mul(2),
            (span as u32).wrapping_mul(2) | 1,
        ] {
            let span = atlas.span(dart);
            assert!(!span.is_constraint());
            assert!(span.is_shared_cut());
            assert_eq!(span.eligible_sources().count(), 0);
            let nodes = span.nodes().map(|node| atlas.node(node).id());
            assert_eq!(nodes, span.nodes());
            darts.push((span.cut_dart(), nodes));
        }
    }
    assert!(!darts.is_empty());
    darts.sort_unstable_by_key(|&(dart, _)| dart);
    assert_eq!(darts.len() % 2, 0);
    for &[(forward, nodes), (reverse, [to, from])] in darts.as_chunks::<2>().0 {
        assert_eq!(forward ^ 1, reverse);
        assert_eq!(nodes, [from, to]);
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn full_atlas_window_contacts_and_hosts_retain_computational_identity() {
    let frame = GeographicFrame::crs84();
    let complex = SelectedSphericalComplex::build(&Shape::Polygon(Polygon::full()), frame).unwrap();
    let atlas = complex.computational_atlas();
    let contacts = atlas
        .window_query()
        .unwrap()
        .contacts_in_frame(frame, [40.0, -10.0, 50.0, 10.0])
        .unwrap();
    let mut touched = 0;
    for contact in contacts {
        assert!(matches!(
            contact.site,
            SphericalAtlasWindowSite::Interior(_)
        ));
        assert!(contact.carrier().is_shared_cut());
        assert!(contact.carrier().semantic_dart().is_none());
        assert!(contact.source_location().unwrap().is_none());
        assert!((contact.coordinates[0] - 45.0).abs() < 1.0e-12);
        touched |= contact.sides;
    }
    assert_eq!(
        touched & 0b1010,
        0b1010,
        "the actual cube wall meets both requested parallels"
    );
    let points =
        [[0.0, 0.0], [90.0, 0.0], [0.0, 90.0], [0.0, 0.0]].map(|[x, y]| Point::new_raw_xy(x, y));
    let hosts = atlas.face_germs_at_points(points).unwrap();
    assert_eq!(
        hosts[0], hosts[3],
        "duplicate guard directions preserve input alignment"
    );
    assert!(
        hosts[..3].iter().any(|&face| face != hosts[0]),
        "different computational cubes cannot all borrow one semantic face ID"
    );
    assert_eq!(
        hosts
            .into_iter()
            .map(|face| atlas.original_face(face))
            .collect::<Vec<_>>(),
        complex.face_germs_at_points(points).unwrap(),
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn window_contacts_reuse_transparent_meridian_cuts_without_semantic_site_aliases() {
    let frame = GeographicFrame::crs84();
    let shape = crate::io::parse_wkt("LINESTRING(0 -80,0 80)").unwrap();
    let complex = SelectedSphericalComplex::build(&shape, frame).unwrap();
    let atlas = complex.computational_atlas();
    let contacts = atlas
        .window_query()
        .unwrap()
        .contacts_in_frame(frame, [0.0, -89.0, 10.0, 89.0])
        .unwrap();
    let mut private_nodes = std::collections::BTreeMap::<u32, usize>::new();
    for contact in contacts {
        if contact.coincident_sides & 1 == 0 || contact.carrier().semantic_dart().is_none() {
            continue;
        }
        assert_ne!(contact.sides & 1, 0);
        assert!(contact.source_location().unwrap().is_some());
        if let SphericalAtlasWindowSite::Node(node) = contact.site
            && matches!(
                atlas.node(node).origin(),
                SphericalPatchOrigin::Carrier { .. }
            )
        {
            *private_nodes.entry(node).or_default() += 1;
        }
    }
    assert!(
        !private_nodes.is_empty(),
        "the retained meridian crosses a real computational cube wall"
    );
    assert!(
        private_nodes.values().all(|&uses| uses >= 2),
        "adjacent computational carriers reuse the same cut endpoint identity"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn a_raw_computational_station_recovers_the_actual_semantic_carrier_clock() {
    use crate::geometry::topology::SphericalSourceLocation;

    let shape = crate::io::parse_wkt("LINESTRING(0 0,90 0)").unwrap();
    let complex = SelectedSphericalComplex::build(&shape, GeographicFrame::crs84()).unwrap();
    let atlas = complex.computational_atlas();
    let side = (0..atlas.span_count())
        .map(|span| atlas.span((span as u32) * 2))
        .find(|span| {
            span.nodes().into_iter().any(|node| {
                matches!(atlas.node(node).origin(), SphericalPatchOrigin::Semantic(original)
                if complex.node(original).0 == [0.0, 0.0])
            }) && span.semantic_dart().is_some()
        })
        .expect("the equatorial arc retains the computational piece incident to longitude zero");
    let location = side
        .strict_source_location_at(&ExactRational::from_f64(0.5))
        .unwrap()
        .unwrap();
    let SphericalSourceLocation::SpanInterior(location) = location else {
        panic!("a computational midpoint remains a strict source interior");
    };
    // Raw endpoints (1,0,0) and (1,1,0) give direction (2,1,0).
    // Its normalized-linear semantic parameter is 1/3, not the interval mean 1/4.
    let zero_first = complex.node(location.span().nodes()[0]).0 == [0.0, 0.0];
    let expected = ExactRational::new(
        ExactDyadic::from_f64(if zero_first { 1.0 } else { 2.0 }),
        ExactDyadic::from_f64(3.0),
    )
    .unwrap();
    assert_eq!(location.coordinate(), &expected);
    let [from, to] = side.projective_nominations().unwrap();
    assert_ne!(location.coordinate(), &from.try_midpoint(to).unwrap());
    assert_eq!(
        atlas.span(side.cut_dart() ^ 1).projective_nominations(),
        Some([to, from]),
        "the twin reverses traversal on the same retained carrier clock",
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn window_endpoint_ownership_requires_the_same_represented_contact() {
    let frame = GeographicFrame::crs84();
    for (shape, longitude, expected_endpoint) in [
        (
            "GEOMETRYCOLLECTION(LINESTRING(-45 0,0 10),LINESTRING(0 10,45 0))",
            0.0,
            true,
        ),
        (
            "GEOMETRYCOLLECTION(LINESTRING(0 0,45 10),LINESTRING(45 10,90 0))",
            45.0,
            false,
        ),
    ] {
        let shape = crate::io::parse_wkt(shape).unwrap();
        let complex = SelectedSphericalComplex::build(&shape, frame).unwrap();
        let original = (0..complex.node_count())
            .find(|&node| {
                let [x, y] = complex.node(node as u32).0;
                crate::geometry::same_point(
                    crate::geometry::XY::new(x, y),
                    crate::geometry::XY::new(longitude, 10.0),
                )
            })
            .expect("the literal semantic endpoint remains an original record")
            as u32;
        let atlas = complex.computational_atlas();
        let contacts = atlas
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [longitude, 9.0, longitude + 1.0, 11.0])
            .unwrap();
        let contacts = contacts
            .iter()
            .filter(|contact| {
                contact.sides & 1 != 0
                    && contact
                        .carrier()
                        .semantic_dart()
                        .is_some_and(|dart| complex.span(dart).nodes().contains(&original))
            })
            .collect::<Vec<_>>();
        assert!(
            !contacts.is_empty(),
            "the two incident arcs straddle the requested meridian"
        );
        for contact in contacts {
            if expected_endpoint {
                let SphericalAtlasWindowSite::Node(node) = &contact.site else {
                    panic!(
                        "the zero meridian and literal zero-longitude endpoint have identical represented incidence"
                    );
                };
                assert!(
                    matches!(atlas.node(*node).origin(), SphericalPatchOrigin::Semantic(found) if found == original)
                );
            } else {
                // Scaling the distinct binary64 sin/cos lanes at latitude ten
                // rounds them independently. The meridian's unscaled ratio
                // and the endpoint's represented ratio differ. A side spelling
                // of 45 therefore cannot absorb the nearby strict contact.
                assert!(matches!(
                    &contact.site,
                    SphericalAtlasWindowSite::Interior(_)
                ));
                assert_eq!(contact.coordinates[0], longitude);
                assert!((contact.coordinates[1] - 10.0).abs() < 1.0e-8);
            }
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn window_contacts_distinguish_authored_poles_transparent_poles_and_seam_ports() {
    let frame = GeographicFrame::crs84();
    for (source, semantic_pole) in [
        ("LINESTRING(0 80,0 90)", true),
        ("LINESTRING(0 70,180 80)", false),
    ] {
        let source = crate::io::parse_wkt(source).unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let atlas = complex.computational_atlas();
        let contacts = atlas
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [-10.0, 85.0, 10.0, 90.0])
            .unwrap();
        let poles = contacts
            .iter()
            .filter(|contact| contact.sides & 8 != 0)
            .collect::<Vec<_>>();
        assert!(!poles.is_empty());
        for contact in poles {
            let SphericalAtlasWindowSite::Node(node) = &contact.site else {
                panic!("an already represented pole is an existing computational endpoint");
            };
            assert_eq!(
                matches!(
                    atlas.node(*node).origin(),
                    SphericalPatchOrigin::Semantic(_)
                ),
                semantic_pole
            );
            assert!(contact.source_location().unwrap().is_some());
        }
    }
    let source = crate::io::parse_wkt("LINESTRING(0 80,0 89)").unwrap();
    let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
    assert!(
        complex
            .computational_atlas()
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [-10.0, 85.0, 10.0, 90.0])
            .unwrap()
            .iter()
            .all(|contact| contact.sides & 8 == 0),
        "a meridian approaching the pole does not acquire the missing pole"
    );

    for (source, authored) in [
        ("LINESTRING(170 70,180 70)", true),
        ("LINESTRING(170 70,-170 70)", false),
    ] {
        let source = crate::io::parse_wkt(source).unwrap();
        let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
        let atlas = complex.computational_atlas();
        let contacts = atlas
            .window_query()
            .unwrap()
            .contacts_in_frame(frame, [175.0, 65.0, 185.0, 85.0])
            .unwrap();
        let seam = contacts
            .iter()
            .filter(|contact| contact.native_seam)
            .collect::<Vec<_>>();
        assert!(!seam.is_empty());
        for contact in seam {
            assert_eq!(
                contact.sides & 0b0101,
                0,
                "normal seam splitting does not become a requested longitude side"
            );
            if authored {
                let SphericalAtlasWindowSite::Node(node) = &contact.site else {
                    panic!("the authored seam record keeps its computational endpoint identity");
                };
                assert!(matches!(
                    atlas.node(*node).origin(),
                    SphericalPatchOrigin::Semantic(_)
                ));
            } else {
                assert!(matches!(
                    &contact.site,
                    SphericalAtlasWindowSite::Interior(_)
                ));
            }
        }
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn whole_meridian_coincidence_does_not_cross_the_opposite_polar_branch() {
    use crate::geometry::numerics::product::ExactSign;

    let frame = GeographicFrame::crs84();
    let source = crate::io::parse_wkt("LINESTRING(0 70,180 80)").unwrap();
    let complex = SelectedSphericalComplex::build(&source, frame).unwrap();
    let atlas = complex.computational_atlas();
    let contacts = atlas
        .window_query()
        .unwrap()
        .contacts_in_frame(frame, [0.0, 85.0, 10.0, 90.0])
        .unwrap();
    let mut branches = [false; 2];
    for contact in contacts
        .iter()
        .filter(|contact| contact.carrier().semantic_dart().is_some())
    {
        let SphericalAtlasWindowSite::Node(pole) = &contact.site else {
            continue;
        };
        if !matches!(contact.coordinates[1], 90.0) {
            continue;
        }
        let other = contact
            .nodes()
            .into_iter()
            .find(|node| node != pole)
            .unwrap();
        let opposite = atlas.node(other).direction()[0].sign() == ExactSign::Negative;
        branches[usize::from(opposite)] = true;
        assert_eq!(
            contact.coincident_sides & 1 != 0,
            !opposite,
            "the zero-longitude branch coincides; the 180-degree branch only touches at the pole"
        );
    }
    assert_eq!(
        branches,
        [true, true],
        "both actual carrier branches reuse the same represented pole"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn named_span_bounds_cover_the_curved_native_subset_without_unrelated_linework() {
    let input = crate::io::parse_wkt(
        "GEOMETRYCOLLECTION(LINESTRING(-60 30,60 30),LINESTRING(170 -10,175 -10))",
    )
    .unwrap();
    let complex = SelectedSphericalComplex::build(&input, GeographicFrame::crs84()).unwrap();
    let spans = (0..complex.span_count())
        .filter(|&span| {
            complex
                .span((span as u32).wrapping_mul(2))
                .eligible_sources()
                .any(|(source, ..)| source == 0)
        })
        .collect::<Vec<_>>();
    assert!(!spans.is_empty() && spans.len() < complex.span_count());
    let mut query = complex.cells.span_query(spans.iter().copied()).unwrap();
    let [west, south, east, north] = query.bounds_radians().unwrap();
    assert!(west <= (-60.0_f64).to_radians() && east >= 60.0_f64.to_radians());
    assert!(south <= 30.0_f64.to_radians() && north > 40.0_f64.to_radians());
    // The index's covering rectangle can extend beyond its selected edges.
    // Query the unrelated arc itself, with a positive control, instead of
    // requiring a particular tightness from that conservative rectangle.
    let window = [171.0, -11.0, 174.0, -9.0];
    assert!(query.contacts(window).unwrap().is_empty());
    let unrelated = (0..complex.span_count())
        .filter(|&span| {
            complex
                .span((span as u32).wrapping_mul(2))
                .eligible_sources()
                .any(|(source, ..)| source == 1)
        })
        .collect::<Vec<_>>();
    assert!(!unrelated.is_empty());
    assert!(
        !complex
            .cells
            .span_query(unrelated.iter().copied())
            .unwrap()
            .contacts(window)
            .unwrap()
            .is_empty()
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn actual_selected_boundary_remains_a_constraint_across_shared_chart_cuts() {
    // The equator crosses actual X/Y cube walls. A literal 45-degree
    // meridian need not have equal independently rounded x/y ray lanes,
    // so angular spelling alone cannot establish whole-wall coincidence.
    let points = [(-60.0, 0.0), (60.0, 0.0), (0.0, 30.0), (-60.0, 0.0)]
        .map(|(x, y)| Point::new_raw_xy(x, y))
        .to_vec();
    let source = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(Ring::closed(points).unwrap(), SurfaceSide::Right),
        Vec::new(),
    ));
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let mut constraints = 0_usize;
    let mut cut_constraints = 0_usize;
    let mut interior_cuts = 0_usize;
    let atlas = complex.computational_atlas();
    // A selected patch boundary is a semantic wall or a shared chart cut,
    // traversed with selected support on its left.
    for span in 0..atlas.span_count() {
        for dart in [
            (span as u32).wrapping_mul(2),
            (span as u32).wrapping_mul(2) | 1,
        ] {
            if !complex.face_selected(atlas.original_face(atlas.left_face(dart))) {
                continue;
            }
            let span = atlas.span(dart);
            if span.is_constraint() {
                constraints += 1;
                cut_constraints += usize::from(span.nodes().into_iter().any(|node| {
                    matches!(
                        atlas.node(node).origin(),
                        SphericalPatchOrigin::Carrier { .. }
                    )
                }));
                assert!(span.eligible_sources().next().is_some());
            } else if span.is_shared_cut() {
                interior_cuts += 1;
            }
        }
    }
    assert!(constraints > 0);
    assert!(cut_constraints > 0);
    assert!(interior_cuts > 0);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn closed_support_absence_retains_only_original_unselected_faces() {
    let surface = |points: &[(f64, f64)], side| {
        SurfaceRing::new(
            Ring::closed(
                points
                    .iter()
                    .map(|&(x, y)| Point::new_raw_xy(x, y))
                    .collect(),
            )
            .unwrap(),
            side,
        )
    };
    let polygon = Shape::Polygon(Polygon::surface(
        surface(
            &[(0.0, 0.0), (90.0, 0.0), (0.0, 90.0), (0.0, 0.0)],
            SurfaceSide::Left,
        ),
        vec![surface(
            &[(20.0, 20.0), (40.0, 20.0), (20.0, 40.0), (20.0, 20.0)],
            SurfaceSide::Right,
        )],
    ));
    let line = crate::io::parse_wkt("LINESTRING (-60 0,-30 0)").unwrap();
    let source = Shape::geometry_collection(vec![
        polygon,
        line,
        Shape::Point(Point::new_raw_xy(-70.0, -30.0)),
    ])
    .unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    for point in [
        Point::new_raw_xy(60.0, 30.0),   // Selected area.
        Point::new_raw_xy(45.0, 0.0),    // Selected boundary.
        Point::new_raw_xy(-45.0, 0.0),   // Residual curve interior.
        Point::new_raw_xy(-70.0, -30.0), // Isolated selected site.
    ] {
        assert_eq!(complex.unoccupied_face_at(point).unwrap(), None);
    }
    let hole = complex
        .unoccupied_face_at(Point::new_raw_xy(25.0, 25.0))
        .unwrap()
        .unwrap();
    let outside = complex
        .unoccupied_face_at(Point::new_raw_xy(-100.0, -20.0))
        .unwrap()
        .unwrap();
    assert!(!complex.face_selected(hole));
    assert!(!complex.face_selected(outside));
    assert_ne!(hole, outside);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn source_face_queries_keep_octant_membership_across_cube_banks() {
    let source = Shape::Polygon(Polygon::surface(
        SurfaceRing::new(
            Ring::closed(vec![
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(90.0, 0.0),
                Point::new_raw_xy(0.0, 90.0),
                Point::new_raw_xy(0.0, 0.0),
            ])
            .unwrap(),
            SurfaceSide::Left,
        ),
        Vec::new(),
    ));
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    // Cardinal great circles bound the positive octant. These queries stay
    // off its boundary while exercising cube interiors, shared cuts and corners.
    let cases = [
        ([1.0, 1.0, 1.0], true),
        ([1.0, 1.0, 0.5], true),
        ([0.5, 1.0, 1.0], true),
        ([1.0, 0.5, 1.0], true),
        ([1.0, 0.5, 0.25], true),
        ([-1.0, 1.0, 1.0], false),
        ([1.0, -1.0, 1.0], false),
        ([1.0, 1.0, -1.0], false),
        ([-1.0, -1.0, -1.0], false),
        ([1.0, 1.0, 1.0], true),
        ([1.0, -1.0, 1.0], false),
    ];
    let rays = cases.map(|(coordinates, _)| gometry_spherical_sys::Ray { coordinates });
    let faces = complex.face_germs_at_rays(&rays).unwrap();
    assert_eq!(faces.len(), cases.len());
    for ((coordinates, selected), batch_face) in cases.into_iter().zip(&faces) {
        let face = complex
            .face_germ_at_ray(gometry_spherical_sys::Ray { coordinates })
            .unwrap();
        assert_eq!(complex.face_selected(face), selected, "{coordinates:?}");
        assert_eq!(
            complex.face_selected(*batch_face),
            selected,
            "{coordinates:?}"
        );
        assert_eq!(
            face, *batch_face,
            "batching preserves the same source face germ"
        );
    }
    assert_eq!(faces[0], faces[9]);
    assert_eq!(faces[6], faces[10]);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn native_subcarriers_keep_small_endpoint_distances_after_global_fraction_rounding() {
    let shape = crate::io::parse_wkt("LINESTRING (20 0,0 0)").unwrap();
    let complex = SelectedSphericalComplex::build(&shape, GeographicFrame::crs84()).unwrap();
    let dart = (0..complex.span_count())
        .find_map(|span| {
            let dart = u32::try_from(span.wrapping_mul(2)).unwrap();
            let native = complex.span(dart);
            native.eligible_sources().next()?;
            let [a, b] = native.nodes().map(|node| complex.node(node).0);
            if b == [0.0, 0.0] && a[0] > 0.0 {
                Some(dart)
            } else if a == [0.0, 0.0] && b[0] > 0.0 {
                Some(dart ^ 1)
            } else {
                None
            }
        })
        .expect("the original equatorial curve reaches its literal origin");
    let end = crate::geometry::ExactRational::one();
    let start = end
        .try_subtract(&crate::geometry::ExactRational::from_f64(1e-20))
        .unwrap();
    assert_eq!(start.round().unwrap(), 1.0);
    let middle = complex
        .span(dart)
        .sample_interval_xy([&start, &end], 0.5)
        .unwrap();
    assert!(middle.x > 0.0 && middle.x < 1e-16);
    assert_eq!(middle.y, 0.0);
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn residual_sites_keep_original_collapsed_records_and_isolated_hosts() {
    let source = crate::io::parse_wkt(concat!(
        "GEOMETRYCOLLECTION(",
        "LINESTRING(-20 0,20 0),",
        "LINESTRING ZM(35 10 0 10,35 10 100 100),",
        "POINT(80 20))"
    ))
    .unwrap();
    let complex = SelectedSphericalComplex::build(&source, GeographicFrame::crs84()).unwrap();
    let layout = complex.selected_layout();
    assert!(matches!(layout.areal, ArealLayout::Empty));
    assert_eq!(layout.lines.len(), 1);
    assert_eq!(layout.points.len(), 2);
    let hosts = complex.isolated_sites().collect::<Vec<_>>();
    assert_eq!(hosts.len(), 2);
    assert!(hosts.iter().all(|&(_, _, selected)| !selected));
    let root = RootId::from_index(1);
    let images = complex.original_images(root).unwrap();
    assert_eq!(images[0], images[1]);
    assert!(layout.points.contains(&images[0]));
    let mut scratch = Vec::new();
    let bindings = complex
        .node_bindings(images[0], &mut scratch)
        .collect::<Vec<_>>();
    assert!(
        bindings
            .iter()
            .any(|binding| { binding.root() == root && binding.input_images() == images })
    );
    let (_, path) = complex.sources().original_edge_path(root.index()).unwrap();
    let endpoints = path.edge_points(root.index());
    assert_eq!(endpoints[0].z(), Some(0.0));
    assert_eq!(endpoints[1].z(), Some(100.0));
    assert_eq!(endpoints[0].m(), Some(10.0));
    assert_eq!(endpoints[1].m(), Some(100.0));
}
