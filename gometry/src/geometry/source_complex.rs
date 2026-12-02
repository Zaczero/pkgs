//! Immutable original-group construction shared by represented-geometry consumers.
//!
//! One model owner constructs every supplied row together. Native contacts,
//! source roots and row support belong to that same construction. Derived views
//! borrow these owners; they do not collect another original catalog or pool
//! independently constructed rows.

use std::sync::Arc;

use crate::error::Result;
use crate::geometry::graph::support::RowSupport;
#[cfg(test)]
use crate::geometry::graph::{SelectedLayout, selected_row_layouts};
use crate::geometry::overlay::{ExactSourceInventory, FrozenPlanarComplex};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::topology::{RetainedSphericalSource, SelectedChartComplex};
use crate::geometry::{ExpansionBudget, Shape, TopologyDomain};

mod band;
mod envelope;
pub(crate) use envelope::SourceEnvelope;

/// One retained original group in its actual curve model and native namespace.
///
/// The variants lend their existing `CellTopology`, coordinates, endpoint images
/// and original-root bindings. Row IDs are supplied input indices, not derived
/// polygon/component IDs. Cloning shares the same construction.
#[derive(Clone)]
pub(super) enum OriginalSource {
    /// Existing Cartesian cells with their completed unresolved source bindings.
    Planar(Arc<FrozenPlanarComplex>),
    /// One native quotient-chart construction and its original input records.
    Chart(Arc<SelectedChartComplex>),
    /// One native normal-sphere construction and its original input records.
    Spherical(Arc<RetainedSphericalSource>),
}

impl OriginalSource {
    /// Construct a complete group once, including empty rows and point contacts.
    ///
    /// The caller owns admission to its actual source Space and the operation's
    /// construction account. No coordinate operation or ordinate aggregation
    /// executes here. Cartesian construction is consumed into its immutable
    /// cells, row support and unresolved bindings before this method returns.
    pub(super) fn build_rows(
        domain: TopologyDomain,
        shapes: &[Shape],
        budget: &mut ExpansionBudget,
    ) -> Result<Self> {
        Self::build_rows_with_chart_admission(domain, shapes, budget, None)
    }

    pub(super) fn build_rows_with_chart_admission(
        domain: TopologyDomain,
        shapes: &[Shape],
        budget: &mut ExpansionBudget,
        coverage: Option<&'static str>,
    ) -> Result<Self> {
        let operation = budget.operation();
        Ok(match domain {
            TopologyDomain::Cartesian => Self::Planar(Arc::new(FrozenPlanarComplex::build(
                ExactSourceInventory::from_shapes(shapes)?,
                operation,
                budget,
            )?)),
            TopologyDomain::Chart(frame) => {
                let source = match coverage {
                    Some(operation) => {
                        SelectedChartComplex::build_coverage_rows(shapes, frame, operation)?
                    },
                    None => SelectedChartComplex::build_original_rows(shapes, frame)?,
                };
                source.conversion_charge_growth(budget)?;
                Self::Chart(Arc::new(source))
            },
            TopologyDomain::Spherical(frame) => Self::Spherical(Arc::new(
                RetainedSphericalSource::build(shapes, frame, coverage)?,
            )),
        })
    }

    /// Borrow the original catalog used by these exact native cells.
    pub(super) fn catalog(&self) -> &SourceCatalog {
        match self {
            Self::Planar(source) => source.sources(),
            Self::Chart(source) => source.conversion_sources(),
            Self::Spherical(source) => source.sources(),
        }
    }

    /// Borrow per-input-row support in this same construction's cell namespaces.
    pub(super) fn row_support(&self) -> &RowSupport {
        match self {
            Self::Planar(source) => source.row_support(),
            Self::Chart(source) => source.row_support(),
            Self::Spherical(source) => source.row_support(),
        }
    }

    /// Derive independent, possibly overlapping rows over the shared native cells.
    ///
    /// The shared membership arena supplies connectivity and dimensional
    /// absorption; no graph-sized selection is constructed per recipient.
    #[cfg(test)]
    pub(super) fn row_layouts(&self) -> Vec<SelectedLayout> {
        match self {
            Self::Planar(source) => selected_row_layouts(source, source.row_support()),
            Self::Chart(source) => selected_row_layouts(source, source.row_support()),
            Self::Spherical(source) => selected_row_layouts(source, source.row_support()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geographic::GeographicFrame;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::RootId;
    use crate::geometry::{CoordinateAxes, GeometryKind, Loc};

    #[derive(Debug, PartialEq, Eq)]
    struct LayoutContents {
        /// `None` distinguishes Full from an empty set of bounded components.
        regions: Option<Vec<Vec<Vec<u32>>>>,
        lines: Vec<Vec<u32>>,
        points: Vec<u32>,
    }

    impl LayoutContents {
        fn from_layout(layout: SelectedLayout) -> Self {
            use crate::geometry::graph::ArealLayout;
            let regions = match layout.areal {
                ArealLayout::Empty => Some(Vec::new()),
                ArealLayout::Full => None,
                ArealLayout::Boundaries(walks) => {
                    let mut groups = std::collections::BTreeMap::<_, Vec<_>>::new();
                    for (component, walk) in walks {
                        let mut darts = walk.darts().to_vec();
                        let first = darts
                            .iter()
                            .enumerate()
                            .min_by_key(|&(_, dart)| dart)
                            .expect("a boundary walk is nonempty")
                            .0;
                        darts.rotate_left(first);
                        groups.entry(component).or_default().push(darts);
                    }
                    let mut groups = groups
                        .into_values()
                        .map(|mut walks| {
                            walks.sort_unstable();
                            walks
                        })
                        .collect::<Vec<_>>();
                    groups.sort_unstable();
                    Some(groups)
                },
            };
            Self {
                regions,
                lines: layout
                    .lines
                    .into_iter()
                    .map(|walk| walk.darts().to_vec())
                    .collect(),
                points: layout.points,
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn batched_rows_preserve_overlapping_regions_and_independent_lower_dimensions() {
        use crate::geometry::graph::{CellSelection, selected_layout};
        use crate::geometry::space::DirectedRegionAdmission;

        let shapes = [
            "POLYGON((-5 -5,5 -5,5 5,-5 5,-5 -5),(-1 -1,-1 1,1 1,1 -1,-1 -1))",
            "POLYGON((2 2,3 2,3 3,2 3,2 2))",
            "POLYGON((0 -3,7 -3,7 3,0 3,0 -3))",
            "LINESTRING(-8 0,8 0)",
            "POINT(0 0)",
            "POINT EMPTY",
            "LINESTRING(2 -8,2 8)",
            "POLYGON((12 0,13 0,14 0,12 0))",
            "MULTIPOINT(EMPTY,(8 8),EMPTY)",
        ]
        .map(|text| crate::io::parse_wkt(text).unwrap());
        for domain in [
            TopologyDomain::Cartesian,
            TopologyDomain::Chart(GeographicFrame::crs84()),
            TopologyDomain::Spherical(GeographicFrame::crs84()),
        ] {
            let directed = (!matches!(domain, TopologyDomain::Cartesian))
                .then(|| DirectedRegionAdmission::default().admit_shapes(&shapes, |_| true))
                .flatten();
            let shapes = directed.as_deref().unwrap_or(&shapes);
            let mut budget = ExpansionBudget::new("source construction", "generated records");
            let group = OriginalSource::build_rows(domain, shapes, &mut budget).unwrap();
            let actual = group.row_layouts();
            assert_eq!(actual.len(), shapes.len());
            for (row, actual) in actual.into_iter().enumerate() {
                let selection = CellSelection::row(group.row_support(), row);
                let expected = match &group {
                    OriginalSource::Planar(source) => selected_layout(source, &selection),
                    OriginalSource::Chart(source) => selected_layout(source, &selection),
                    OriginalSource::Spherical(source) => selected_layout(source, &selection),
                };
                assert_eq!(
                    LayoutContents::from_layout(actual),
                    LayoutContents::from_layout(expected),
                    "{domain:?}, row {row}",
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute native spherical construction")]
    fn grouped_rows_share_contacts_and_keep_empty_row_indices() {
        let shapes = [
            crate::io::parse_wkt("LINESTRING(0 0,10 0)").unwrap(),
            Shape::Empty(GeometryKind::Point, CoordinateAxes::XY),
            crate::io::parse_wkt("POINT(3 0)").unwrap(),
        ];
        for domain in [
            TopologyDomain::Cartesian,
            TopologyDomain::Chart(GeographicFrame::crs84()),
            TopologyDomain::Spherical(GeographicFrame::crs84()),
        ] {
            let mut budget = ExpansionBudget::new("source construction", "generated records");
            let group = OriginalSource::build_rows(domain, &shapes, &mut budget).unwrap();
            assert_eq!(group.catalog().row_count, 3);
            assert_eq!(group.catalog().source_row(RootId::from_index(0)), 0);
            let point = RootId::from_index(group.catalog().edge_count() as u32);
            assert_eq!(group.catalog().source_row(point), 2);
            let (node, degree) = match &group {
                OriginalSource::Planar(source) => {
                    let nodes = (0..source.node_count())
                        .map(|node| node as u32)
                        .collect::<Vec<_>>();
                    let requests = source.node_requests(&nodes, CoordinateAxes::XY);
                    let node = nodes
                        .into_iter()
                        .zip(requests)
                        .find(|(_, row)| row.requests.iter().any(|request| request.root() == point))
                        .expect("the original point has a native image")
                        .0;
                    (node, source.incident_darts(node).count())
                },
                OriginalSource::Chart(source) => {
                    let node = source.conversion_original_images(point).unwrap()[0];
                    (node, source.incident_darts(node).count())
                },
                OriginalSource::Spherical(source) => {
                    let node = source.original_images(point).unwrap()[0];
                    (node, source.incident_darts(node).count())
                },
            };
            assert!(
                degree >= 2,
                "the point subdivides its incident original curve"
            );
            assert_eq!(group.row_support().node(0, node as usize), Loc::Interior);
            assert_eq!(group.row_support().node(1, node as usize), Loc::Exterior);
            assert_eq!(group.row_support().node(2, node as usize), Loc::Interior);
        }
    }
}
