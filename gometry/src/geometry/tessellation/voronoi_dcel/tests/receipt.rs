#[test]
fn source_clip_records_point_sized_collinear_contacts() {
    let polygon = Polygon::new(rectangle(0.0, 0.0, 10.0, 10.0), vec![
        closed_ring(&[(3.0, 5.0), (5.0, 5.0), (4.0, 7.0)]),
        closed_ring(&[(5.0, 5.0), (7.0, 5.0), (6.0, 7.0)]),
    ]);
    let mut source_contacts = Vec::new();
    assert!(
        polygon
            .validate_with_contacts("polygon", "$", &mut source_contacts)
            .unwrap()
            .is_none()
    );
    let clip = normalize_clip(
        &sites_xy(&[(-1.0, 0.0), (1.0, 0.0)]),
        VoronoiBoundary::Polygon(&polygon),
        false,
    )
    .unwrap();
    let shared_point = exact::ExactPoint::from_xy(XY::new(5.0, 5.0));
    assert!(
        clip.contacts
            .iter()
            .any(|contact| contact.point.same_position(&shared_point).unwrap())
    );
    let scaffold = build_scaffold(&clip_rectangle(&clip).unwrap(), &clip).unwrap();
    let contacted: Vec<_> = scaffold
        .iter()
        .filter(|primitive| {
            primitive
                .events
                .iter()
                .any(|point| point.same_position(&shared_point).unwrap())
        })
        .filter_map(|primitive| primitive.clip_source)
        .collect();
    assert!(contacted.len() >= 2);
}

#[test]
fn packed_separator_column_matches_chain_coordinates() {
    let (sites, polygon) = separator_fixture();
    let mut budget = ExpansionBudget::new("test", "packed chains");
    let packed = build_planar_region_product(
        &sites,
        Some(std::slice::from_ref(&polygon)),
        &mut budget,
        &certified_delaunay(&sites).unwrap(),
        VoronoiProduct::Edges,
    )
    .unwrap()
    .into_edges();
    let (coords, offsets, _) = packed.clone().into_line_column_with_receipt().unwrap();
    let subdivision = grafted_clip_subdivision(&sites, &polygon);
    validate_exact_subdivision(&subdivision).unwrap();
    let chains = assemble_edges(&subdivision).unwrap();
    assert_eq!(offsets.as_slice().len().saturating_sub(1), chains.len());
    for (chain, &[start, end]) in chains.iter().zip(offsets.as_slice().array_windows::<2>()) {
        assert_eq!((end - start) as usize, chain.vertices.len());
    }
    let lines = packed.into_line_seqs().unwrap();
    assert!(!lines.is_empty());
    let ends = offsets.as_slice();
    assert_eq!(ends.len(), lines.len() + 1);
    assert_eq!(ends[0], 0);
    assert_eq!(ends[ends.len() - 1] as usize, coords.len());
    let mut cursor = 0_usize;
    for (line, &end) in lines.iter().zip(&ends[1..]) {
        let end = end as usize;
        assert_eq!(end - cursor, line.len());
        for index in 0..line.len() {
            assert_eq!(
                coords.point_at(cursor + index).xy(),
                line.point_at(index).xy()
            );
        }
        cursor = end;
    }
}

#[test]
fn source_clip_contacts_keep_parameters_through_ring_normalization() {
    let polygon = Polygon::new(
        Ring::closed(vec![
            Point::new_raw_xy(0.0, 8.0),
            Point::new_raw_xy(8.0, 8.0),
            Point::new_raw_xy(8.0, 0.0),
            Point::new_raw_xy(8.0, 0.0),
            Point::new_raw_xy(0.0, 0.0),
        ])
        .unwrap(),
        vec![
            closed_ring(&[(4.0, 4.0), (6.0, 4.0), (6.0, 6.0), (4.0, 6.0)]),
            Ring::closed(vec![
                Point::new_raw_xy(2.0, 3.0),
                Point::new_raw_xy(2.0, 3.0),
                Point::new_raw_xy(2.0, 5.0),
                Point::new_raw_xy(-0.0, 4.0),
            ])
            .unwrap(),
        ],
    );
    assert!(
        polygon
            .holes()
            .nth(1)
            .unwrap()
            .point_at(3)
            .x
            .is_sign_negative()
    );
    let mut source_contacts = Vec::new();
    assert!(
        polygon
            .validate_with_contacts("polygon", "$", &mut source_contacts)
            .unwrap()
            .is_none()
    );
    assert_eq!(source_contacts.len(), 2);
    for contact in &source_contacts {
        assert_eq!(contact.rings, [0, 2]);
        assert_eq!(contact.edges[0], 4);
        assert_eq!(
            PointKey::new(contact.point),
            PointKey::new(XY::new(0.0, 4.0))
        );
        let SegmentParameter::Ratio { num, den } = &contact.parameters[0] else {
            panic!("the shell contact is interior to its source edge");
        };
        assert_eq!(
            exact::ExactRational::new(num.clone(), den.clone())
                .unwrap()
                .round()
                .unwrap(),
            0.5
        );
        match contact.edges[1] {
            2 => assert!(matches!(contact.parameters[1], SegmentParameter::End)),
            3 => assert!(matches!(contact.parameters[1], SegmentParameter::Start)),
            edge => panic!("unexpected source hole edge {edge}"),
        }
    }

    let sites = sites_xy(&[(-1.0, 0.0), (1.0, 0.0)]);
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    assert_eq!(
        clip.contacts
            .iter()
            .map(|contact| contact.segments)
            .collect::<Vec<_>>(),
        [[3, 4], [3, 6]]
    );
    let contact = exact::ExactPoint::from_xy(XY::new(0.0, 4.0));
    assert!(
        clip.contacts
            .iter()
            .all(|entry| entry.point.same_position(&contact).unwrap())
    );
    let scaffold = build_scaffold(&clip_rectangle(&clip).unwrap(), &clip).unwrap();
    for segment in [3_u32, 4, 6] {
        let primitive = &scaffold[segment as usize];
        assert_eq!(primitive.clip_source, Some(ClipSegmentId(segment)));
        assert!(
            primitive
                .events
                .iter()
                .any(|event| event.same_position(&contact).unwrap())
        );
    }
    for event in &scaffold[3].events[..2] {
        assert!(event.same_position(&contact).unwrap());
    }

    let source = Shape::MultiPoint(
        sites
            .iter()
            .map(|site| site.point)
            .collect::<Vec<_>>()
            .into(),
    );
    let cells = source
        .planar_voronoi_cells(
            Some(&Shape::Polygon(polygon.clone())),
            &mut ExpansionBudget::new("voronoi", "contact clip"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    assert_cells_cover_clip(&cells, &polygon);
    assert!(cells[0].is_empty());
    assert!(
        cells[1]
            .covers(&Shape::Point(Point::new_raw_xy(7.0, 4.0)))
            .unwrap()
    );
    assert!(
        !cells[1]
            .covers(&Shape::Point(Point::new_raw_xy(5.0, 5.0)))
            .unwrap()
    );
}

#[test]
fn nonrectangular_shell_contacts_keep_scaffold_events_in_source_order() {
    let polygon = Polygon::new(
        closed_ring(&[
            (0.0, 0.0),
            (10.0, 0.0),
            (10.0, 10.0),
            (5.0, 15.0),
            (0.0, 10.0),
        ]),
        vec![
            closed_ring(&[(8.0, 12.0), (8.25, 11.5), (7.75, 11.5)]),
            closed_ring(&[(6.0, 14.0), (6.25, 13.5), (5.75, 13.5)]),
        ],
    );
    let sites = sites_xy(&[(3.0, 4.0), (7.0, 4.0)]);
    let clip = normalize_clip(&sites, VoronoiBoundary::Polygon(&polygon), false).unwrap();
    assert_eq!(
        clip.contacts
            .iter()
            .map(|contact| contact.segments)
            .collect::<Vec<_>>(),
        [[2, 5], [2, 6], [2, 8], [2, 9]]
    );
    let scaffold = build_scaffold(&clip_rectangle(&clip).unwrap(), &clip).unwrap();
    assert!(
        scaffold[..4]
            .iter()
            .all(|primitive| primitive.clip_source.is_none())
    );
    let first_contact = exact::ExactPoint::from_xy(XY::new(6.0, 14.0));
    let second_contact = exact::ExactPoint::from_xy(XY::new(8.0, 12.0));
    for (actual, expected) in scaffold[6].events[..4].iter().zip([
        &first_contact,
        &first_contact,
        &second_contact,
        &second_contact,
    ]) {
        assert!(actual.same_position(expected).unwrap());
    }
    for (segment, scaffold_index, point) in [
        (2_u32, 6_usize, &first_contact),
        (5, 9, &first_contact),
        (6, 10, &first_contact),
        (8, 12, &second_contact),
        (9, 13, &second_contact),
    ] {
        let primitive = &scaffold[scaffold_index];
        assert_eq!(primitive.clip_source, Some(ClipSegmentId(segment)));
        assert!(primitive.events[0].same_position(point).unwrap());
    }

    let source = Shape::MultiPoint(
        sites
            .iter()
            .map(|site| site.point)
            .collect::<Vec<_>>()
            .into(),
    );
    let clip = Shape::Polygon(polygon.clone());
    let cells = source
        .planar_voronoi_cells(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "contact clip"),
        )
        .unwrap();
    assert_eq!(cells.len(), 2);
    assert_cells_cover_clip(&cells, &polygon);
    assert!(
        cells[0]
            .covers(&Shape::Point(Point::new_raw_xy(3.0, 4.0)))
            .unwrap()
    );
    assert!(
        cells[1]
            .covers(&Shape::Point(Point::new_raw_xy(7.0, 4.0)))
            .unwrap()
    );
    let hole = Shape::Point(Point::new_raw_xy(6.0, 13.75));
    assert!(cells.iter().all(|cell| !cell.covers(&hole).unwrap()));
    let edges = source
        .planar_voronoi_edges(
            Some(&clip),
            &mut ExpansionBudget::new("voronoi", "contact edges"),
        )
        .unwrap();
    assert!(edges.iter().any(|edge| {
        edge.covers(&Shape::Point(Point::new_raw_xy(5.0, 8.0)))
            .unwrap()
    }));
}
