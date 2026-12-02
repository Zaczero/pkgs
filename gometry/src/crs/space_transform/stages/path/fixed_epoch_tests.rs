//! Actual fixed-epoch native datum bounds and independent M/height obligations.

use super::super::{Backend, Kernel, StageProgram};
use crate::crs::frame::Frame;
use crate::crs::{CoordinateBoxDomain, SpaceCoordinateTransform, StageEvent, TransformOptions};
use crate::geometry::interval::Interval;
use crate::geometry::space::Space;
use crate::geometry::{Bounds, MOrdinate, Point, ZOrdinate};

fn operation(epoch: f64) -> SpaceCoordinateTransform {
    // Bundled EPSG 9000/8999 are the 2D ITRF2014/ITRF2008 realizations.
    let source = Space::planar(Frame::new(Some("EPSG:9000".into()), Some(epoch)).unwrap());
    let target = Space::planar(Frame::Crs("EPSG:8999".into()));
    SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap()
}

fn around(point: Point, half: f64) -> Bounds {
    Bounds::new_raw(
        point.x - half,
        point.y - half,
        point.x + half,
        point.y + half,
    )
}

fn contains(bounds: Bounds, point: Point) -> bool {
    bounds.minx() <= point.x
        && point.x <= bounds.maxx()
        && bounds.miny() <= point.y
        && point.y <= bounds.maxy()
}

#[rstest::rstest]
#[case::reference_epoch(2010.0)]
#[case::earlier_epoch(2000.0)]
#[cfg_attr(miri, ignore = "requires actual native datum operations")]
fn regional_heightless_plate_motion_admits_the_held_bank(#[case] epoch: f64) {
    let source = Space::planar(Frame::new(Some("EPSG:9000".into()), Some(epoch)).unwrap());
    let target = Space::planar(Frame::Crs("EPSG:7844".into()));
    let transform =
        SpaceCoordinateTransform::new(&source, target, TransformOptions::default()).unwrap();
    transform
        .with_request(|held| {
            let point = Point::new_raw_xy(133.0, -25.0);
            let observation = held.observe_sample(point)?;
            assert!(held.horizontal_input_is_heightless()?);
            let bounds = around(point, 0.3);
            let image = held
                .coordinate_box_image_observed(bounds, &observation)?
                .unwrap();
            assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
            for lon in [bounds.minx(), point.x, bounds.maxx()] {
                for lat in [bounds.miny(), point.y, bounds.maxy()] {
                    let mapped = held.observe_sample(Point::new_raw_xy(lon, lat))?.mapped();
                    assert!(
                        image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper()
                    );
                    assert!(
                        image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper()
                    );
                }
            }
            Ok(())
        })
        .unwrap();
}

#[rstest::rstest]
#[case::reference_epoch(2010.0)]
#[case::later_epoch(2050.0)]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual time-dependent native datum operations"
)]
fn supplied_epoch_lends_only_the_matching_resolved_native_datum_snapshot(#[case] epoch: f64) {
    let operation = operation(epoch);
    operation.with_request(|held| {
        let seed = Point::new_raw_xy(-100.0, 40.0);
        let observation = held.observe_sample(seed)?;
        assert!(held.horizontal_input_is_heightless()?);
        let mut prescribed_epochs = 0_usize;
        held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
            if stage.event() == StageEvent::Kernel
                && let crate::crs::StageKernel::CoordinateSet(raw) = stage.kernel()?
            {
                assert_eq!(raw.active, [0, 0, 0, 1]);
                assert_eq!(raw.values[3], epoch);
                prescribed_epochs = prescribed_epochs.wrapping_add(1);
            }
            Ok(())
        })?;
        assert_eq!(
            prescribed_epochs, 2,
            "the actual epoch-bearing operation prescribes its input and output time",
        );
        let program = StageProgram::capture(held)?;
        let Backend::Native { table } = &program.backend else {
            panic!("the distinct dynamic datums require the real native operation");
        };
        let events = table.complete_walk().expect("complete native datum walk");
        let start = events.iter().enumerate().find_map(|(index, event)| {
            let next = events.get(index.wrapping_add(3))?;
            if event.phase != StageEvent::Kernel
                || !matches!(event.stage.kernel, Kernel::Cartesian)
                || event.stage.key.direction <= 0
            { return None; }
            let Kernel::Helmert(parameters) = &next.stage.kernel else { return None; };
            (crate::geometry::same_topological_coordinate(parameters.observation_epoch, epoch)
                && parameters.translation_rate.iter().chain(&parameters.rotation_rate)
                    .chain(&parameters.scale[2..]).any(|rate| *rate != 0.0))
                .then_some(index)
        }).expect("the executed candidate has actual rate-bearing coefficients at the supplied epoch");
        let input = [
            Interval::from_bounds((-100.01_f64).to_radians(), (-99.99_f64).to_radians()),
            Interval::from_bounds(39.99_f64.to_radians(), 40.01_f64.to_radians()),
            Interval::exact(0.0),
            Interval::exact(epoch),
        ];
        let (_, bank) = events.split_at(start);
        assert!(StageProgram::datum_group(bank, input).is_some());
        let mut missing = input;
        missing[3] = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
        assert!(StageProgram::datum_group(bank, missing).is_none());
        let mut stale = input;
        stale[3] = Interval::exact(epoch + 1.0);
        assert!(StageProgram::datum_group(bank, stale).is_none());
        let mut physical_height = input;
        physical_height[2] = Interval::from_bounds(f64::NEG_INFINITY, f64::INFINITY);
        assert!(StageProgram::datum_group(bank, physical_height).is_none());

        let bounds = around(seed, 0.002);
        let image = held.coordinate_box_image_observed(bounds, &observation)?
            .unwrap_or_else(|| panic!(
                "the executed datum group must compose at epoch {epoch}:\n{}",
                super::tests::native_walk_description(held),
            ));
        assert_eq!(image.domain, CoordinateBoxDomain::AdmittedXY);
        let mapped = observation.mapped();
        assert!(image.image[0].lower() <= mapped.x && mapped.x <= image.image[0].upper());
        assert!(image.image[1].lower() <= mapped.y && mapped.y <= image.image[1].upper());
        let cover = held.coordinate_source_cover_observed(
            bounds, around(mapped, 0.0001), &observation,
        )?.unwrap().source_bounds()?.unwrap();
        assert!(contains(cover, seed));
        assert!(cover.maxx() - cover.minx() < 0.001);
        assert!(cover.maxy() - cover.miny() < 0.001);
        Ok(())
    }).unwrap();
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot execute actual time-dependent native datum operations"
)]
fn m_is_literal_while_the_supplied_coordinate_epoch_changes_native_xy() {
    let record = |m| Point::new_axes(-100.0, 40.0, ZOrdinate(None), MOrdinate(Some(m))).unwrap();
    let early = operation(2010.0)
        .with_request(|held| {
            let first = held.map_sample_record(record(7.0))?;
            let other = held.map_sample_record(record(2050.0))?;
            assert_eq!(first.x.to_bits(), other.x.to_bits());
            assert_eq!(first.y.to_bits(), other.y.to_bits());
            assert_eq!(first.m(), Some(7.0));
            assert_eq!(other.m(), Some(2050.0));
            Ok(first)
        })
        .unwrap();
    let later = operation(2050.0)
        .with_request(|held| held.map_sample_record(record(7.0)))
        .unwrap();
    assert_eq!(later.m(), Some(7.0));
    // Forty years of the catalogue's nonzero rate is well above 0.01 mm here.
    assert!((later.x - early.x).abs().max((later.y - early.y).abs()) > 1e-10);
}

#[test]
#[cfg_attr(
    miri,
    ignore = "Miri cannot inspect native typed coordinate operations"
)]
fn ordinary_datum_metadata_does_not_manufacture_a_point_motion_epoch_sequence() {
    let operation = operation(2010.0);
    operation
        .with_request(|held| {
            let mut roots = 0;
            held.visit_stages(crate::crs::ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Enter && stage.depth() == 0 {
                    roots += 1;
                    assert!(!stage.admits_point_motion(2010.0, 2020.0));
                    assert!(
                        !stage.admits_point_motion(2010.0, 2010.0),
                        "an empty epoch sequence is not a registered physical-motion operation"
                    );
                }
                Ok(())
            })?;
            assert!(roots > 0);
            Ok(())
        })
        .unwrap();
}
