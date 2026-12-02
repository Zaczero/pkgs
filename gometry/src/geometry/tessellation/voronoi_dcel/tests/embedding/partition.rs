fn coincident_frame_fixture() -> (Vec<Site>, Polygon) {
    (
        sites_xy(&[(0.0, -1.0), (0.0, 1.0), (2.0, 0.5)]),
        Polygon::new(rectangle(-1.0, 0.0, 0.5, 2.0), Vec::new()),
    )
}

#[test]
fn canonical_separator_emitter_keeps_one_sorted_directed_edge_per_dual() {
    let (sites, polygon) = separator_fixture();
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    let rect = clip_rectangle(&clip).unwrap();
    let mesh = certified_delaunay(&sites).unwrap();
    let complex = delaunay_complex(&mesh, &sites).unwrap();
    let primal_edges = mesh.primal_edges();
    let separators = emit_clipped_separators(&sites, &primal_edges, &complex, &rect).unwrap();
    let expected = primal_edges
        .iter()
        .filter(|edge| match edge {
            CertifiedPrimalEdge::Interior { faces, .. } => {
                complex.component_of_face(faces[0]) != complex.component_of_face(faces[1])
            },
            CertifiedPrimalEdge::Hull { .. } => true,
        })
        .count();
    assert_eq!(separators.len(), expected);
    for separator in &separators {
        assert!(separator.pair[0] < separator.pair[1]);
        let left = exact::ExactPoint::from_xy(sites[separator.pair[0].0 as usize].point.xy());
        assert_eq!(
            exact::incidence::orient_points(&separator.start, &separator.end, &left).unwrap(),
            ExactSign::Positive
        );
    }
}

#[test]
fn hull_center_outside_clip_aabb_keeps_the_enter_exit_chord() {
    let (sites, polygon) = coincident_frame_fixture();
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    let rect = clip_rectangle(&clip).unwrap();
    let mesh = certified_delaunay(&sites).unwrap();
    let complex = delaunay_complex(&mesh, &sites).unwrap();
    let separators =
        emit_clipped_separators(&sites, &mesh.primal_edges(), &complex, &rect).unwrap();
    let pair = [SiteId(0), SiteId(1)];
    let chord = separators
        .iter()
        .find(|separator| separator.pair == pair)
        .expect("A-B hull ray clips to R");
    let bottom = [
        exact::ExactPoint::from_xy(XY::new(-1.0, 0.0)),
        exact::ExactPoint::from_xy(XY::new(0.5, 0.0)),
    ];
    assert!(
        chord.start.same_position(&bottom[0]).unwrap()
            && chord.end.same_position(&bottom[1]).unwrap()
            || chord.start.same_position(&bottom[1]).unwrap()
                && chord.end.same_position(&bottom[0]).unwrap()
    );
    let center = complex.center(0);
    assert!(!in_rectangle(&rect, center).unwrap());
    let adjacency = certified_site_adjacency(&mesh.primal_edges(), sites.len()).unwrap();
    let scaffold = build_scaffold(&rect, &clip).unwrap();
    let atoms =
        node_scaffold_and_separators(scaffold, separators, &sites, &adjacency, &clip, &rect)
            .unwrap();
    assert!(
        !atoms
            .vertices
            .iter()
            .any(|vertex| vertex.point.same_position(center).unwrap())
    );
}

#[test]
fn coincident_frame_separator_seeds_inside_owner_without_nearest_tie() {
    let (sites, polygon) = coincident_frame_fixture();
    let atoms = node_polygon(&sites, &polygon);
    let coincident: Vec<_> = atoms
        .edges
        .iter()
        .filter(|edge| edge.separator == Some([SiteId(0), SiteId(1)]) && edge.frame_side.is_some())
        .collect();
    assert!(!coincident.is_empty());
    for edge in &coincident {
        let OwnerTransition::Boundary { left, right } = edge.forward.owner else {
            panic!("coincident frame owner is not a boundary");
        };
        assert!(
            matches!(
                (left, right),
                (Some(SiteId(1)), None) | (None, Some(SiteId(1)))
            ),
            "coincident frame owner has wrong sites: {left:?}, {right:?}"
        );
        let midpoint = atoms.vertices[edge.endpoints[0].0 as usize]
            .point
            .midpoint(&atoms.vertices[edge.endpoints[1].0 as usize].point)
            .unwrap();
        nearest_site(&midpoint, &sites).unwrap_err();
    }
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    let rect = clip_rectangle(&clip).unwrap();
    let mesh = certified_delaunay(&sites).unwrap();
    let adjacency = certified_site_adjacency(&mesh.primal_edges(), sites.len()).unwrap();
    let scaffold = build_scaffold(&rect, &clip).unwrap();
    assert!(
        node_scaffold_and_separators(scaffold, Vec::new(), &sites, &adjacency, &clip, &rect,)
            .is_err()
    );
}

#[test]
#[expect(
    clippy::float_cmp,
    reason = "certified Voronoi topology classifies exact frame and vertex identity before rounding"
)]
fn coincident_frame_separator_and_frame_only_support_are_not_emitted() {
    let (sites, polygon) = coincident_frame_fixture();
    let mut budget = ExpansionBudget::new("test", "coincident packed");
    let lines = build_planar_region_product(
        &sites,
        Some(std::slice::from_ref(&polygon)),
        &mut budget,
        &certified_delaunay(&sites).unwrap(),
        VoronoiProduct::Edges,
    )
    .unwrap()
    .into_edges()
    .into_line_seqs()
    .unwrap();
    assert!(
        lines
            .iter()
            .all(|line| (0..line.len().saturating_sub(1)).all(|index| {
                let a = line.point_at(index).xy();
                let b = line.point_at(index + 1).xy();
                !(a.y == 0.0 && b.y == 0.0
                    || a.y == 2.0 && b.y == 2.0
                    || a.x == -1.0 && b.x == -1.0
                    || a.x == 0.5 && b.x == 0.5)
            })),
        "clip frame support must not be emitted as a separator"
    );
}

#[test]
fn edges_only_embedding_publishes_certified_chains_with_colliding_nearest_vertices() {
    let offset = 1e16;
    let sites: Vec<_> = [
        (0.0, 0.0),
        (10.0, 0.0),
        (10.0, 10.0),
        (0.0, 10.0),
        (5.0, 5.0),
        (2.0, 8.0),
    ]
    .into_iter()
    .enumerate()
    .map(|(id, (x, y))| Site::raw(id, Point::new_raw_xy(offset + x, offset + y), id))
    .collect();
    let clip = Polygon::new(
        rectangle(offset - 1.0, offset - 1.0, offset + 11.0, offset + 11.0),
        Vec::new(),
    );
    let mut budget = ExpansionBudget::new("test", "edges-only collision");
    let lines = build_planar_region_product(
        &sites,
        Some(std::slice::from_ref(&clip)),
        &mut budget,
        &certified_delaunay(&sites).unwrap(),
        VoronoiProduct::Edges,
    )
    .expect("the emitted separator chains have a certified binary64 embedding")
    .into_edges()
    .into_line_seqs()
    .unwrap();
    assert_eq!(lines.len(), 7);
    let clip = Shape::Polygon(clip);
    assert!(
        lines.iter().all(|line| {
            line.len() == 2
                && line.point_at(0).xy() != line.point_at(1).xy()
                && clip.covers(&Shape::LineString(line.clone())).unwrap()
        }),
        "every output chain is a nondegenerate segment contained by the clip"
    );
}

fn assert_separator_chains_covered_by_cells(
    coordinates: &CoordSeq,
    offsets: &[i32],
    cells: &[Shape],
) {
    let cells_union = Shape::union_all(cells, Strictness::Lenient).unwrap();
    for &[start, end] in offsets.array_windows::<2>() {
        let points: Vec<_> = (usize::try_from(start).unwrap()..usize::try_from(end).unwrap())
            .map(|index| coordinates.point_at(index))
            .collect();
        let line = Shape::LineString(
            LineSeq::try_new(CoordSeq::try_from_points(&points).unwrap()).unwrap(),
        );
        assert!(
            cells_union.covers(&line).unwrap(),
            "the published cell union does not cover separator {points:?}"
        );
    }

    let mut polygon_vertices = Vec::new();
    for cell in cells {
        let polygons: &[Polygon] = match cell {
            Shape::Polygon(polygon) => std::slice::from_ref(polygon),
            Shape::MultiPolygon(polygons) => polygons,
            Shape::Empty(..) => &[],
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::LineString(_) | Shape::MultiLineString(_) | Shape::GeometryCollection(_) => panic!("Voronoi cells are polygonal or empty"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        };
        for polygon in polygons {
            for ring in polygon.rings() {
                polygon_vertices.extend(ring.iter().map(|point| {
                    let point = point.xy();
                    (point.x.to_bits(), point.y.to_bits())
                }));
            }
        }
    }
    for index in 0..coordinates.len() {
        let point = coordinates.point_at(index).xy();
        assert!(
            polygon_vertices.contains(&(point.x.to_bits(), point.y.to_bits())),
            "edge coordinate {point:?} differs from the polygon product's shared vertex"
        );
    }
}

fn assign_published_ring(
    subdivision: &ExactSubdivision,
    exact: &ExactSimpleRing,
    published: &Ring,
    coordinates: &mut [Option<XY>],
) {
    let (_, vertices) = exact.vertices.split_last().unwrap();
    let points: Vec<_> = published
        .iter()
        .take(vertices.len())
        .map(|point| point.xy())
        .collect();
    assert_eq!(published.len(), exact.vertices.len());
    let (vertex_start, anchor) = vertices
        .iter()
        .enumerate()
        .find_map(|(index, &node)| {
            subdivision
                .vertex(node)
                .fixed_xy
                .map(|point| (index, point))
        })
        .expect("each thin-hole cell ring has a stored clip vertex");
    let point_start = points.iter().position(|&point| point == anchor).unwrap();
    for (&vertex, &point) in vertices
        .iter()
        .cycle()
        .skip(vertex_start)
        .zip(points.iter().cycle().skip(point_start))
        .take(vertices.len())
    {
        let previous = coordinates
            .get_mut(vertex.0 as usize)
            .expect("the exact ring vertex belongs to the subdivision coordinate table")
            .replace(point);
        if let Some(previous) = previous {
            assert_eq!(
                (previous.x.to_bits(), previous.y.to_bits()),
                (point.x.to_bits(), point.y.to_bits())
            );
        }
    }
}

#[test]
fn clip_trace_binds_source_atoms_to_rings_and_rejects_out_of_range_ids() {
    let (sites, polygon) = separator_fixture();
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    let mut subdivision = grafted_clip_subdivision(&sites, &polygon);
    let source_segment_count = clip
        .rings
        .iter()
        .try_fold(0_usize, |count, ring| count.checked_add(ring.len()))
        .expect("the fixture clip segment count fits usize");
    let mut valid_budget = EvaluationBudget::new("valid clip source trace", 0).unwrap();
    let trace = ClipTrace::build(&subdivision, &clip, &mut valid_budget).unwrap();
    assert_eq!(trace.rings.len(), clip.rings.len());
    let source_atom_count = subdivision
        .edges
        .iter()
        .try_fold(0_usize, |count, edge| {
            count.checked_add(edge.clip_sources.len())
        })
        .expect("the fixture source atom count fits usize");
    let zero = exact::ExactRational::zero();
    let one = exact::ExactRational::one();
    let mut segment_index = 0_usize;
    let mut traced_atom_count = 0_usize;
    for (ring_index, trace_ring) in trace.rings.iter().enumerate() {
        let ring = clip
            .rings
            .get(ring_index)
            .expect("clip trace ring aligns with normalized input");
        for (clip_start, clip_end) in ring.iter().zip(ring.iter().cycle().skip(1)) {
            let segment = ClipSegmentId(
                u32::try_from(segment_index).expect("clip segment ID fits its stored type"),
            );
            let mut segment_atom_count = 0_usize;
            for atom in &trace_ring.atoms {
                let edge_index =
                    usize::try_from(atom.edge.0).expect("subdivision edge ID fits usize");
                let edge = subdivision
                    .edges
                    .get(edge_index)
                    .expect("clip atom names a subdivision edge");
                if !edge.clip_sources.contains(&segment) {
                    continue;
                }
                let [left, right] = edge.endpoints;
                let (start, end) = if atom.reversed {
                    (right, left)
                } else {
                    (left, right)
                };
                let start_parameter =
                    exact_segment_parameter(clip_start, clip_end, &subdivision.vertex(start).point)
                        .unwrap();
                let end_parameter =
                    exact_segment_parameter(clip_start, clip_end, &subdivision.vertex(end).point)
                        .unwrap();
                assert_ne!(
                    start_parameter.try_cmp(&zero).unwrap(),
                    std::cmp::Ordering::Less
                );
                assert_ne!(
                    end_parameter.try_cmp(&one).unwrap(),
                    std::cmp::Ordering::Greater
                );
                assert_ne!(
                    start_parameter.try_cmp(&end_parameter).unwrap(),
                    std::cmp::Ordering::Greater
                );
                segment_atom_count = segment_atom_count
                    .checked_add(1)
                    .expect("fixture atom count fits usize");
            }
            assert!(
                segment_atom_count > 0,
                "each clip segment contributes atoms"
            );
            traced_atom_count = traced_atom_count
                .checked_add(segment_atom_count)
                .expect("fixture atom count fits usize");
            segment_index = segment_index
                .checked_add(1)
                .expect("fixture segment count fits usize");
        }
    }
    assert_eq!(segment_index, source_segment_count);
    assert_eq!(traced_atom_count, source_atom_count);

    let invalid_segment = ClipSegmentId(
        u32::try_from(source_segment_count).expect("the fixture clip segment count fits u32"),
    );
    let edge = subdivision
        .edges
        .iter_mut()
        .find(|edge| !edge.clip_sources.is_empty())
        .expect("the subdivision contains source clip edges");
    *edge
        .clip_sources
        .first_mut()
        .expect("a source clip edge retains its segment ID") = invalid_segment;

    let mut budget = EvaluationBudget::new("invalid clip source trace", 0).unwrap();
    let rejection = ClipTrace::build(&subdivision, &clip, &mut budget).err();
    assert!(rejection.is_some());
}

fn assigned_clip_from_cells(sites: &[Site], source: &Polygon, cells: &[Shape]) -> Polygon {
    let subdivision = grafted_clip_subdivision(sites, source);
    let parts = assemble_cells(&subdivision).unwrap();
    assert_eq!(cells.len(), sites.len());
    let mut used = vec![Vec::<usize>::new(); cells.len()];
    let mut coordinates = vec![None; subdivision.vertices.len()];
    for part in &parts {
        let site = &sites[part.owner.0 as usize];
        let row = site.source_ordinal;
        let polygons: &[Polygon] = match &cells[row] {
            Shape::Polygon(polygon) => std::slice::from_ref(polygon),
            Shape::MultiPolygon(polygons) => polygons,
            Shape::Empty(..) => &[],
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::LineString(_) | Shape::MultiLineString(_) | Shape::GeometryCollection(_) => panic!("Voronoi cells are polygonal or empty"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        };
        let matches: Vec<_> = polygons
            .iter()
            .enumerate()
            .filter(|(index, polygon)| {
                !used[row].contains(index)
                    && polygon.shell().unwrap().len() == part.shell.vertices.len()
                    && polygon.holes().len() == part.holes.len()
                    && part
                        .shell
                        .vertices
                        .iter()
                        .filter_map(|&node| subdivision.vertex(node).fixed_xy)
                        .all(|fixed| {
                            polygon
                                .shell()
                                .unwrap()
                                .iter()
                                .any(|point| point.xy() == fixed)
                        })
            })
            .collect();
        assert_eq!(
            matches.len(),
            1,
            "exact part must identify one polygon in its source site row"
        );
        let (index, polygon) = matches[0];
        used[row].push(index);
        for (exact, published) in std::iter::once(&part.shell)
            .chain(&part.holes)
            .zip(polygon.rings())
        {
            assign_published_ring(&subdivision, exact, published, &mut coordinates);
        }
    }
    for (row, cell) in cells.iter().enumerate() {
        let count = match cell {
            Shape::Polygon(_) => 1,
            Shape::MultiPolygon(polygons) => polygons.len(),
            Shape::Empty(..) => 0,
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::LineString(_) | Shape::MultiLineString(_) | Shape::GeometryCollection(_) => panic!("Voronoi cells are polygonal or empty"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        };
        assert_eq!(
            used[row].len(),
            count,
            "every published part has an exact owner"
        );
    }
    for (vertex, assigned) in subdivision.vertices.iter().zip(&coordinates) {
        let Some(assigned) = assigned else { continue };
        if let Some(fixed) = vertex.fixed_xy {
            assert_eq!(
                (assigned.x.to_bits(), assigned.y.to_bits()),
                (fixed.x.to_bits(), fixed.y.to_bits())
            );
        } else {
            let nearest = vertex.point.round_nearest_even().unwrap();
            assert!([nearest.x.next_down(), nearest.x, nearest.x.next_up()].contains(&assigned.x));
            assert!([nearest.y.next_down(), nearest.y, nearest.y.next_up()].contains(&assigned.y));
        }
    }
    let clip = normalize_clip(sites, VoronoiBoundary::Polygon(source), true).unwrap();
    for point in clip.rings.iter().flatten() {
        let node = subdivision.vertex_at(point).unwrap().unwrap();
        assert!(
            coordinates
                .get(node.0 as usize)
                .expect("the source clip vertex belongs to the subdivision coordinate table")
                .is_some()
        );
    }
    let mut budget = EvaluationBudget::new("assigned clip regression", 0).unwrap();
    let trace = ClipTrace::build(&subdivision, &clip, &mut budget).unwrap();
    let oriented = |atom: &ClipTraceAtom| {
        let [start, end] = subdivision.edge(atom.edge).endpoints;
        if atom.reversed {
            [end, start]
        } else {
            [start, end]
        }
    };
    let mut rings = trace.rings.iter().map(|ring| {
        let mut points = Vec::with_capacity(ring.atoms.len());
        for (atom, next) in ring.atoms.iter().zip(ring.atoms.iter().cycle().skip(1)) {
            let [start, end] = oriented(atom);
            let [next_start, _] = oriented(next);
            assert_eq!(end, next_start);
            let point = coordinates
                .get(start.0 as usize)
                .expect("the source atom endpoint belongs to the subdivision coordinate table")
                .expect("the source atom endpoint is published in its incident cell");
            points.push(Point::new_raw_xy(point.x, point.y));
        }
        points.push(*points.first().unwrap());
        Ring::closed(points).unwrap()
    });
    Polygon::new(rings.next().unwrap(), rings.collect())
}

fn assert_cells_cover_clip(cells: &[Shape], clip: &Polygon) {
    assert!(!cells.is_empty());
    assert!(cells.iter().all(|cell| cell.validate().unwrap().is_none()));
    let union = Shape::union_all(cells, Strictness::Lenient).unwrap();
    let clip_shape = Shape::Polygon(clip.clone());
    assert!(
        clip_shape
            .difference(&union, Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    assert!(
        union
            .difference(&clip_shape, Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    let mut right_rows = cells.iter();
    for left in cells {
        right_rows.next();
        for right in right_rows.clone() {
            assert_eq!(
                left.intersection(right, Strictness::Lenient)
                    .unwrap()
                    .area(),
                0.0
            );
        }
    }
}

fn assert_one_cell_equals_clip(cells: &[Shape], clip: &Polygon) {
    let mut nonempty = cells.iter().filter(|cell| !cell.is_empty());
    let cell = nonempty.next().expect("one site owns the clip");
    assert!(nonempty.next().is_none());
    let clip_shape = Shape::Polygon(clip.clone());
    assert!(
        clip_shape
            .difference(cell, Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
    assert!(
        cell.difference(&clip_shape, Strictness::Lenient)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn public_noncollinear_one_owner_keeps_interior_holes_and_clip_support() {
    let source = site_shape(&[(1000.0, 5.0), (1000.0, 1_000_000.0), (1_000_000.0, 5.0)]);
    let holes = (0_u32..8)
        .map(|index| {
            let x = 1.0 + f64::from(index) * 1.4;
            closed_ring(&[(x, 5.0), (x + 0.25, 4.5), (x - 0.25, 4.5)])
        })
        .collect();
    let clip = Polygon::new(rectangle(0.0, 0.0, 2000.0, 10.0), holes);
    let mut budget = ExpansionBudget::new("test", "noncollinear one-owner holes");
    assembly::reset_owner_local_work();
    let cells = source
        .planar_voronoi_cells(Some(&Shape::Polygon(clip.clone())), &mut budget)
        .unwrap();
    let work = assembly::owner_local_work();

    assert_eq!(cells.len(), 3);
    let cell = cells.iter().find(|cell| !cell.is_empty()).unwrap();
    let Shape::Polygon(cell) = cell else {
        panic!("Voronoi polygon output contains only polygons");
    };
    assert_eq!(cell.holes().len(), 8);
    assert_eq!(
        polygon_ring_keys(cell),
        polygon_ring_keys(&clip),
        "the sole owner public output preserves the clip's shell and every hole coordinate"
    );
    assert_eq!(work.owner_ring_edges, 28);
    assert_eq!(work.host_queries, 9);
    assert_eq!(work.ray_hits, 8);
    assert_eq!(work.ring_side_checks, 9);
}

#[test]
fn noncollinear_tangent_holes_keep_the_crossed_separator_and_uncrossed_holes() {
    let source = site_shape(&[(500.0, 5.0), (1500.0, 5.0), (1000.0, 7.0)]);
    let clip = tangent_hole_clip(&[0, 100, 534, 535, 536, 666]);
    let mut budget = ExpansionBudget::new("test", "tangent holes across the left separator");
    assembly::reset_owner_local_work();
    let cells = source
        .planar_voronoi_cells(Some(&Shape::Polygon(clip)), &mut budget)
        .unwrap();
    let work = assembly::owner_local_work();
    let mut hole_count = 0;
    for cell in &cells {
        match cell {
            Shape::Polygon(polygon) => hole_count += polygon.holes().len(),
            Shape::MultiPolygon(polygons) => {
                hole_count += polygons
                    .iter()
                    .map(|polygon| polygon.holes().len())
                    .sum::<usize>();
            },
            Shape::Empty(..) => {},
            Shape::Point(_) | Shape::MultiPoint(_) | Shape::LineString(_) | Shape::MultiLineString(_) | Shape::GeometryCollection(_) => panic!("Voronoi cells are polygonal"),
            Shape::Extended(_) => unreachable!("test fixtures hold simple features only"),
        }
    }

    eprintln!(
        "tangent-hole output: polygons={}, holes={hole_count}, budget={}, \
         ring_edges={}, global_slot_visits={}, owner_vertices={}, face_walks={}, \
         components={}, queries={}, hits={}, side_checks={}",
        cells.len(),
        budget.used(),
        work.owner_ring_edges,
        work.global_edge_slot_visits,
        work.owner_vertices,
        work.face_walks,
        work.components,
        work.host_queries,
        work.ray_hits,
        work.ring_side_checks,
    );
    assert_eq!(cells.len(), 3);
    assert_eq!(hole_count, 5);
    assert_eq!(work.owner_ring_edges, 36);
    assert_eq!(work.global_edge_slot_visits, 76);
    assert_eq!(work.owner_vertices, 30);
    assert_eq!(work.face_walks, 10);
    assert_eq!(work.components, 2);
    assert_eq!(work.host_queries, 2);
    assert_eq!(work.ray_hits, 0);
    assert_eq!(work.ring_side_checks, 8);
}

#[test]
fn diamond_clip_in_square_aabb_covers_clip_with_no_separator_through_contacts() {
    let diamond = Polygon::new(
        closed_ring(&[(0.0, 1.0), (1.0, 0.0), (2.0, 1.0), (1.0, 2.0)]),
        Vec::new(),
    );
    let sites = [(10.0, 0.0), (12.0, 0.0), (11.0, 1.0)];
    let cells = site_shape(&sites)
        .planar_voronoi_cells(
            Some(&Shape::Polygon(diamond.clone())),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_one_cell_equals_clip(&cells, &diamond);
}

#[test]
fn partial_collinear_frame_overlap_covers_clip() {
    let clip = Polygon::new(
        closed_ring(&[(1.0, 0.0), (3.0, 0.0), (3.0, 2.0), (0.0, 2.0)]),
        Vec::new(),
    );
    let sites = [(2.0, 1.0), (1.2, 1.4), (2.4, 1.5)];
    let cells = site_shape(&sites)
        .planar_voronoi_cells(
            Some(&Shape::Polygon(clip.clone())),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_cells_cover_clip(&cells, &clip);
}

#[test]
fn cyclically_rotated_rectangle_clip_covers_clip() {
    let clip = Polygon::new(
        closed_ring(&[(2.0, 0.0), (2.0, 2.0), (0.0, 2.0), (0.0, 0.0)]),
        Vec::new(),
    );
    let sites = [(0.5, 0.5), (1.5, 0.5), (1.0, 1.5)];
    let cells = site_shape(&sites)
        .planar_voronoi_cells(
            Some(&Shape::Polygon(clip.clone())),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_cells_cover_clip(&cells, &clip);
}

#[test]
fn holed_diamond_clip_covers_shell_minus_hole() {
    let clip = Polygon::new(
        closed_ring(&[(0.0, 1.0), (1.0, 0.0), (2.0, 1.0), (1.0, 2.0)]),
        vec![closed_ring(&[
            (0.75, 0.75),
            (1.25, 0.75),
            (1.25, 1.25),
            (0.75, 1.25),
        ])],
    );
    let sites = [(10.0, 0.0), (12.0, 0.0), (11.0, 1.0)];
    let cells = site_shape(&sites)
        .planar_voronoi_cells(
            Some(&Shape::Polygon(clip.clone())),
            &mut ExpansionBudget::new("voronoi", "test output"),
        )
        .unwrap();
    assert_one_cell_equals_clip(&cells, &clip);
    let cell = cells.iter().find(|cell| !cell.is_empty()).unwrap();
    let Shape::Polygon(cell) = cell else {
        panic!("Voronoi cells are polygons");
    };
    assert_eq!(cell.holes().len(), 1);
}

#[test]
fn canonical_separator_atoms_keep_one_identity_and_do_not_branch() {
    let (sites, polygon) = separator_fixture();
    let atoms = node_polygon(&sites, &polygon);
    let mut degree = std::collections::BTreeMap::<([SiteId; 2], VertexId), usize>::new();
    for edge in atoms.edges {
        if let Some(pair) = edge.separator {
            *degree.entry((pair, edge.endpoints[0])).or_default() += 1;
            *degree.entry((pair, edge.endpoints[1])).or_default() += 1;
        }
    }
    assert!(degree.values().all(|degree| *degree <= 2));
}
