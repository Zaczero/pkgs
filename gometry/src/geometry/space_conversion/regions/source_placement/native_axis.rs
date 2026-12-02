//! Native coordinate-circle cuts on the same immutable spherical construction.
//!
//! A sparse query visits only contributors of the requested root. Its contacts
//! retain exact semantic stations for closed selection and correspondence.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;

use crate::error::Result;
use crate::geographic::GeographicFrame;
use crate::geometry::space_conversion::regions::source_view::SourceCircle;
use crate::geometry::topology::{RetainedSphericalSource, SphericalCarrierStation};
use crate::geometry::{Bounds, ExactRational};

/// Operation-owned contact preparation on named original native carriers.
pub(in crate::geometry::space_conversion::regions) struct NativeAxisQuery<'source> {
    source: &'source RetainedSphericalSource,
    spans: &'source [usize],
}

/// Native-clock contacts of an exact coordinate or outward adjacent-scalar bracket.
pub(in crate::geometry::space_conversion::regions) struct NativeAxisContacts {
    /// The requested varying coordinate itself is representable by the native query.
    pub(in crate::geometry::space_conversion::regions) exact_coordinate: bool,
    /// Closed native-even parameter hull on each carrier present at both bounds.
    pub(in crate::geometry::space_conversion::regions) parameters:
        BTreeMap<usize, [SphericalCarrierStation; 2]>,
}

impl<'source> NativeAxisQuery<'source> {
    /// Limit the query to named carriers from this original source.
    pub(in crate::geometry::space_conversion::regions) const fn new(
        source: &'source RetainedSphericalSource,
        spans: &'source [usize],
    ) -> Self {
        Self { source, spans }
    }

    /// Query native axis cuts without narrowing an unrepresentable request inward.
    ///
    /// `frame` is this construction's unchanged original frame; the coordinate
    /// belongs to the qualified ordinary source circle in that frame.
    /// Both scalar bounds must meet the same native carrier before a bracket is
    /// returned. `None` retains unavailable ancestry, never exclusion.
    pub(in crate::geometry::space_conversion::regions) fn contacts(
        &self,
        frame: GeographicFrame,
        coordinates: &[ExactRational; 2],
        circle: &SourceCircle,
    ) -> Result<NativeAxisContacts> {
        let axis = circle.axis();
        let [longitude, latitude] = coordinates;
        let x = longitude.round()?;
        let meridian = axis == 1;
        let value = if meridian { latitude } else { longitude };
        let rounded = value.round()?;
        let rounding = ExactRational::from_f64(rounded).try_cmp(value)?;
        let [lower, upper] = match rounding {
            std::cmp::Ordering::Less => [rounded, rounded.next_up()],
            std::cmp::Ordering::Equal => [rounded; 2],
            std::cmp::Ordering::Greater => [rounded.next_down(), rounded],
        };
        let mut contacts: [BTreeMap<usize, [SphericalCarrierStation; 2]>; 2] =
            std::array::from_fn(|_| BTreeMap::new());
        let queries = if rounding.is_eq() { 1 } else { 2 };
        let quarter = frame.longitude().period() * 0.25;
        for (value, contacts) in [lower, upper].into_iter().zip(&mut contacts).take(queries) {
            // Only the requested lower-axis boundary of this positive-area
            // conditioning window supplies a cut. Other side contacts are unused.
            let bounds = if meridian {
                // The meridian is not requested cut geometry. Keep it inside
                // the longitude window: an evaluated latitude crossing must
                // not disappear at an artificial meridian boundary.
                [x - quarter * 0.5, value, x + quarter * 0.5, frame.pole()]
            } else {
                [
                    value,
                    -frame.pole() * 0.5,
                    value + quarter,
                    frame.pole() * 0.5,
                ]
            };
            let [west, south, east, north] = bounds;
            for &span in self.spans {
                self.source.visit_semantic_lower_window_side(
                    span,
                    Bounds::new_raw(west, south, east, north),
                    axis,
                    |station| match contacts.entry(span) {
                        Entry::Occupied(mut entry) => {
                            include_station(self.source, entry.get_mut(), station)
                        },
                        Entry::Vacant(entry) => {
                            entry.insert([station.clone(), station]);
                            Ok(())
                        },
                    },
                )?;
            }
        }
        let [first, mut last] = contacts;
        let mut parameters = BTreeMap::new();
        for (span, mut limits) in first {
            if queries == 2 {
                let Some(other) = last.remove(&span) else {
                    continue;
                };
                for station in other {
                    include_station(self.source, &mut limits, station)?;
                }
            }
            parameters.insert(span, limits);
        }
        Ok(NativeAxisContacts {
            exact_coordinate: rounding.is_eq(),
            parameters,
        })
    }
}

/// Closed native-contact hull, without ordering clocks from rounded source XY.
fn include_station(
    source: &RetainedSphericalSource,
    limits: &mut [SphericalCarrierStation; 2],
    station: SphericalCarrierStation,
) -> Result<()> {
    if source.compare_stations(&station, &limits[0])?.is_lt() {
        limits[0] = station;
    } else if source.compare_stations(&station, &limits[1])?.is_gt() {
        limits[1] = station;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::space_conversion::regions::RegionSource as _;
    use crate::geometry::{ExpansionBudget, OriginalSource, TopologyDomain};

    #[rstest::rstest]
    #[case::ordinary(1.0)]
    #[case::east_bank(179.0)]
    #[case::west_bank(-179.0)]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical contacts")]
    fn latitude_station_is_inside_its_conditioning_longitude_window(#[case] longitude: f64) {
        let frame = GeographicFrame::crs84();
        let original = OriginalSource::build_rows(
            TopologyDomain::Spherical(frame),
            &[crate::io::parse_wkt(&format!("LINESTRING({longitude} 0,{longitude} 30)")).unwrap()],
            &mut ExpansionBudget::new("native station", "original"),
        )
        .unwrap();
        let OriginalSource::Spherical(source) = &original else {
            unreachable!()
        };
        let root = RootId::from_index(0);
        let spans = (0..source.span_count())
            .filter(|span| {
                source
                    .source_ranges((*span as u32).wrapping_mul(2))
                    .unwrap()
                    .iter()
                    .any(|(candidate, _)| *candidate == root)
            })
            .collect::<Vec<_>>();
        assert!(!spans.is_empty());
        let circle = SourceCircle::for_root(original.catalog(), root)
            .unwrap()
            .unwrap();
        let query = NativeAxisQuery::new(source, &spans);
        let wanted = [longitude, 7.5].map(ExactRational::from_f64);
        let contacts = query.contacts(frame, &wanted, &circle).unwrap();
        assert!(contacts.exact_coordinate);
        assert!(
            !contacts.parameters.is_empty(),
            "an interior original meridian station cannot be excluded by a conditioning wall"
        );
        for (span, [first, last]) in contacts.parameters {
            assert!(spans.contains(&span));
            assert!(source.compare_stations(&first, &last).unwrap().is_eq());
            assert!(first.semantic_node(source).is_none());
            let execution = source.nominate_station(&first).unwrap();
            let point = source
                .sample_native_fraction((span as u32).wrapping_mul(2), &execution)
                .unwrap();
            let angular_evaluation_allowance_degrees = 1e-12;
            assert!((point[1].round().unwrap() - 7.5).abs() < angular_evaluation_allowance_degrees);
        }
        let excluded = [longitude, 31.0].map(ExactRational::from_f64);
        let contacts = query.contacts(frame, &excluded, &circle).unwrap();
        assert!(contacts.exact_coordinate);
        assert!(
            contacts.parameters.is_empty(),
            "a genuine out-of-carrier latitude keeps its established exclusion"
        );
    }
}
