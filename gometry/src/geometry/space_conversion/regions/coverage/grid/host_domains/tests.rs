//! Closed-source host-domain and chart boundary proof tests.

use super::{
    native_open_excluded, point_meets_open, root_use_meets_open, span_meets_open,
    spherical_chain_open_excluded,
};
use crate::geometry::ordinates::RootId;
use crate::geometry::space_conversion::regions::source_view::{
    BankAssembly, BankPiece, BankPieceBindings, DerivedBankView, OriginalNativeInterval, SourceView,
};
use crate::geometry::space_conversion::regions::spherical_window::SphericalWindowSource;
use crate::geometry::{Bounds, ExactRational, ExpansionBudget, OriginalSource, TopologyDomain};

#[test]
fn open_interval_exclusion_retains_interior_points_and_rejects_empty_ranges() {
    let [zero, one, two, three] = [0.0, 1.0, 2.0, 3.0].map(ExactRational::from_f64);
    assert!(!span_meets_open([&zero, &one], [&one, &two]).unwrap());
    assert!(span_meets_open([&zero, &two], [&one, &three]).unwrap());
    assert!(span_meets_open([&one, &one], [&zero, &two]).unwrap());
    assert!(!span_meets_open([&zero, &two], [&one, &one]).unwrap());
    assert!(point_meets_open(&one, [&two, &zero]).unwrap());
    assert!(!point_meets_open(&one, [&one, &two]).unwrap());
}

#[test]
fn restricted_original_root_excludes_only_its_unselected_open_half() {
    let original = OriginalSource::build_rows(
        TopologyDomain::Cartesian,
        &[crate::io::parse_wkt("LINESTRING(0 -1,0 1)").unwrap()],
        &mut ExpansionBudget::for_input("coverage", "restricted root"),
    )
    .unwrap();
    let OriginalSource::Planar(source) = &original else {
        unreachable!()
    };
    let derived = DerivedBankView::build(std::sync::Arc::clone(source), |source| {
        let piece = BankPiece::restrict(
            source,
            Bounds::new_raw(-1.0, -1.0, 1.0, 0.0),
            &source.conversion_selection(),
            |_, _| Ok(BankPieceBindings::default()),
        )?;
        Ok(BankAssembly::disjoint(vec![piece]))
    })
    .unwrap();
    let view: SourceView<_> = SourceView::Banked(derived);
    let domain = view.original_native_domain(&original).unwrap();
    assert!(domain.is_complete());
    let roots = domain.cartesian_roots().unwrap().unwrap();
    let uses = roots
        .uses(RootId::from_index(0))
        .expect("the real original line retains its Cartesian Root clock")
        .collect::<crate::error::Result<Vec<_>>>()
        .unwrap();
    assert!(!uses.is_empty(), "the lower original half must survive");
    let [zero, half, one] = [0.0, 0.5, 1.0].map(ExactRational::from_f64);
    assert!(
        uses.iter()
            .any(|use_| root_use_meets_open(use_, [&zero, &half]).unwrap())
    );
    assert!(
        uses.iter()
            .all(|use_| !root_use_meets_open(use_, [&half, &one]).unwrap()),
        "a retained boundary point at one half does not occupy the excluded open half"
    );
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_root_exclusion_keeps_a_real_restricted_singleton() {
    use crate::crs::GeodesicMetric;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
    use crate::geometry::{CoordinateAxes, SourceArcContext};

    let mut work = ExpansionBudget::for_input("coverage", "spherical singleton root");
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[crate::io::parse_wkt("LINESTRING ZM(-60 -20 11 17,60 20 29 3000)").unwrap()],
        &mut work,
    )
    .unwrap();
    let OriginalSource::Spherical(source) = &original else {
        unreachable!()
    };
    let window = SphericalWindowSource::build(
        std::sync::Arc::clone(source),
        &[Bounds::new_raw(0.0, 0.0, 0.0, 0.0)],
        CoordinateAxes::XYZM,
        &SourceArcContext::<GeodesicMetric>::cartesian(),
        &ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        },
        &mut work,
    )
    .unwrap();
    let view = SourceView::Native(std::sync::Arc::new(window));
    let domain = view.original_native_domain(&original).unwrap();
    assert!(domain.is_complete());
    assert!(!domain.excludes_all_geometry());
    let roots = domain.spherical_roots().unwrap().unwrap();
    let root = RootId::from_index(0);
    let address = |parameter| OriginalGeometryLocation::Root {
        root,
        parameter: ExactRational::from_f64(parameter),
    };
    for (limits, excluded) in [([0.0, 0.25], true), ([0.25, 0.75], false)] {
        let germ = limits.map(address);
        let chain = roots
            .native_germ(germ.each_ref())
            .unwrap()
            .expect("the source owns this partial Root's native chain");
        assert_eq!(
            spherical_chain_open_excluded(&domain, &chain).unwrap(),
            excluded
        );
    }
}

#[test]
#[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
fn spherical_root_open_interval_retains_an_actual_native_chain_junction() {
    use crate::crs::GeodesicMetric;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::space_conversion::ConversionPrecision;
    use crate::geometry::space_conversion::regions::RegionSource as _;
    use crate::geometry::space_conversion::regions::sampling::SourceSiteSampler as _;
    use crate::geometry::space_conversion::regions::source_location::OriginalGeometryLocation;
    use crate::geometry::{CoordinateAxes, SourceArcContext};

    let mut work = ExpansionBudget::for_input("coverage", "spherical root junction");
    let original = OriginalSource::build_rows(
        TopologyDomain::Spherical(crate::geographic::GeographicFrame::crs84()),
        &[
            crate::io::parse_wkt("LINESTRING ZM(-30 0 11 17,30 0 29 3000)").unwrap(),
            // A true point incidence splits the equatorial carrier into
            // semantic spans; private atlas walls do not split the Root.
            crate::io::parse_wkt("POINT ZM(0 0 20 1508.5)").unwrap(),
        ],
        &mut work,
    )
    .unwrap();
    let OriginalSource::Spherical(source) = &original else {
        unreachable!()
    };
    let whole_view = SourceView::Native(std::sync::Arc::clone(source));
    let whole_domain = whole_view.original_native_domain(&original).unwrap();
    let whole_roots = whole_domain.spherical_roots().unwrap().unwrap();
    let root = RootId::from_index(0);
    let germ = [ExactRational::zero(), ExactRational::one()]
        .map(|parameter| OriginalGeometryLocation::Root { root, parameter });
    let whole = whole_roots
        .native_germ(germ.each_ref())
        .unwrap()
        .expect("the actual original root has its complete native chain");
    assert!(
        whole.len() > 1,
        "the fixture must cross a native carrier junction"
    );
    let first = &whole[0];
    let junction = first.directed()[1];
    assert!(
        junction.is_zero() || junction.is_one(),
        "the first chain transition is an actual original native node"
    );
    let node = source.span_endpoint(first.span(), junction.is_one());
    let point = source.site_sampler(node).sample_xy().unwrap();
    assert_eq!(point, crate::geometry::Point::new_raw_xy(0.0, 0.0));
    let window = SphericalWindowSource::build(
        std::sync::Arc::clone(source),
        &[Bounds::new_raw(point.x, point.y, point.x, point.y)],
        CoordinateAxes::XYZM,
        &SourceArcContext::<GeodesicMetric>::cartesian(),
        &ConversionPrecision::Metric {
            tolerance: 0.01,
            metric: crate::crs::ResolvedMetric::COORDINATE,
        },
        &mut work,
    )
    .unwrap();
    let view = SourceView::Native(std::sync::Arc::new(window));
    let domain = view.original_native_domain(&original).unwrap();
    assert!(domain.is_complete());
    assert!(!domain.excludes_all_geometry());
    let roots = domain.spherical_roots().unwrap().unwrap();
    let chain = roots
        .native_germ(germ.each_ref())
        .unwrap()
        .expect("the restricted source retains the same original Root chain");
    assert!(
        chain.iter().all(|interval| native_open_excluded(
            &domain,
            interval.span(),
            interval.directed()
        )
        .unwrap()),
        "the selected point must lie on a native junction, not an open native span"
    );
    assert!(
        !spherical_chain_open_excluded(&domain, &chain).unwrap(),
        "an interior junction is still part of the complete original open Root"
    );
    let first = &chain[0];
    let junction = first.directed()[1].clone();
    let boundary = OriginalNativeInterval::on_span(first.span(), [junction.clone(), junction]);
    let mut after_junction = vec![boundary];
    after_junction.extend(chain[1..].iter().cloned());
    assert!(
        spherical_chain_open_excluded(&domain, &after_junction).unwrap(),
        "the same singleton at an outer Root endpoint is not in its open interval"
    );
}
