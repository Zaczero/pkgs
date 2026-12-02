use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZeroUsize;

use crate::error::ResourceError;
use crate::geometry::Shape;
use crate::grid::s2::cellid::CellId;
use crate::grid::s2::coverer::{CoverRule, Coverer, Covering};
use crate::grid::source_query::GridSourceOwner;
use crate::py::cells::coverage_ops::{
    GridCoverError, cover_working_shape, envelope_windows, spherical_envelope_windows,
};
use crate::py::cells::s2::PyS2Cell;
use crate::py::cells::s2::functions::{_unpickle_s2_cell_v1, s2_bounding_cell, s2_cells, s2_cover};
use crate::py::cells::s2::parse::S2LevelBudget;
use crate::py::cells::{Bound, CellRule, PyGeometry, PyModule, PyModuleMethods as _, PyResult};

impl From<S2CoverError> for GridCoverError {
    fn from(error: S2CoverError) -> Self {
        match error {
            S2CoverError::Budget(error) => Self::Budget(error),
            S2CoverError::Preparation(error) => Self::Native(error),
        }
    }
}

/// Failure that can occur while building an S2 source cover or bbox-window union.
#[derive(Debug)]
pub(super) enum S2CoverError {
    Budget(crate::grid::CoverBudgetExceeded),
    Preparation(crate::error::Error),
}

/// Cover one complete admitted source through its model-specific selected query.
fn cover_s2_source(
    source: &Shape,
    domain: crate::geometry::TopologyDomain,
    min_level: u8,
    max_level: u8,
    level_mod: u8,
    max_cells: Option<usize>,
    target_cells: usize,
    rule: CoverRule,
) -> Result<Covering, S2CoverError> {
    let coverer = Coverer {
        min_level,
        max_level,
        level_mod,
        max_cells,
        target_cells,
    };
    let owner = GridSourceOwner::build(source, domain).map_err(S2CoverError::Preparation)?;
    let query = owner.query().map_err(S2CoverError::Preparation)?;
    coverer
        .cover_selected(source, query, rule)
        .map_err(|error| match error {
            crate::grid::CoverError::Preparation(error) => S2CoverError::Preparation(error),
            crate::grid::CoverError::Budget(error) => S2CoverError::Budget(error),
        })
}

/// Retain the first occurrence of each exact bbox window without changing its order.
fn deduplicate_bbox_windows(windows: &mut Vec<Shape>) {
    if windows.len() <= 1 {
        return;
    }

    let mut seen = BTreeSet::new();
    windows.retain(|window| {
        let bounds = window
            .bounds()
            .expect("constructed bbox query windows have bounds");
        seen.insert([
            bounds.minx().to_bits(),
            bounds.miny().to_bits(),
            bounds.maxx().to_bits(),
            bounds.maxy().to_bits(),
        ])
    });
}

/// Cover S2 bbox query windows and merge their one global cell union.
fn cover_s2_shapes(
    mut components: Vec<Shape>,
    min_level: u8,
    max_level: u8,
    level_mod: u8,
    max_cells: Option<usize>,
    target_cells: usize,
    rule: CoverRule,
) -> Result<Vec<(CellId, bool)>, S2CoverError> {
    deduplicate_bbox_windows(&mut components);
    if components.is_empty() {
        return Ok(Vec::new());
    }
    // A finite hard cap also bounds the aggregate adaptive target. Otherwise
    // each independent bbox window can spend the full quality target before
    // the deduplicated aggregate sink sees its cells.
    let target_cells = max_cells.map_or(target_cells, |limit| target_cells.min(limit));

    // `target_cells` describes the returned coverage, not every syntactic
    // member of a Multi* carrier.  First measure each component's irreducible
    // min-level emission, then apportion only the remaining global budget.
    // An adaptive target below that floor remains a guide, not a rejection.
    let component_targets = if min_level == max_level {
        vec![target_cells; components.len()]
    } else {
        let component_count =
            NonZeroUsize::new(components.len()).expect("empty bbox windows returned above");
        let floors = components
            .iter()
            .map(|component| -> Result<usize, S2CoverError> {
                Ok(cover_s2_source(
                    component,
                    crate::geometry::TopologyDomain::Cartesian,
                    min_level,
                    max_level,
                    level_mod,
                    max_cells,
                    1,
                    rule,
                )?
                .into_cells()
                .len())
            })
            .collect::<Result<Vec<_>, S2CoverError>>()?;
        let floor_total = floors
            .iter()
            .try_fold(0_usize, |total, &floor| total.checked_add(floor))
            .ok_or_else(|| S2CoverError::Preparation(ResourceError::SizeOverflow.into()))?;
        let remaining = target_cells.saturating_sub(floor_total);
        let per_component = remaining
            .checked_div(component_count.get())
            .expect("bbox component count is nonzero");
        let remainder = remaining
            .checked_rem(component_count.get())
            .expect("bbox component count is nonzero");
        floors
            .into_iter()
            .enumerate()
            .map(|(index, floor)| {
                let share = per_component
                    .checked_add(usize::from(index < remainder))
                    .expect("one component's share fits the remaining target");
                floor
                    .checked_add(share)
                    .expect("one component's target fits usize")
            })
            .collect()
    };
    let mut tagged = Vec::new();
    let mut unique = max_cells.map(|_| BTreeMap::<CellId, bool>::new());
    for (component, component_target) in components.iter().zip(component_targets) {
        let covered = cover_s2_source(
            component,
            crate::geometry::TopologyDomain::Cartesian,
            min_level,
            max_level,
            level_mod,
            max_cells,
            component_target,
            rule,
        )?
        .into_cells();
        if let Some(unique) = &mut unique {
            for (cell, interior) in covered {
                if let Some(existing) = unique.get_mut(&cell) {
                    *existing |= interior;
                    continue;
                }
                let limit = max_cells.expect("unique map has a finite budget");
                let next_len = unique
                    .len()
                    .checked_add(1)
                    .expect("unique S2 cell count fits usize");
                crate::grid::ensure_cover_budget(next_len, Some(limit))
                    .map_err(S2CoverError::Budget)?;
                unique.insert(cell, interior);
            }
        } else {
            tagged.reserve(covered.len());
            tagged.extend(covered);
        }
    }

    if let Some(unique) = unique {
        tagged = unique.into_iter().collect();
    } else {
        tagged.sort_unstable_by_key(|(cell, _)| *cell);
    }
    let mut merged = Vec::with_capacity(tagged.len());
    for (cell, interior) in tagged {
        if let Some((last, last_interior)) = merged.last_mut()
            && *last == cell
        {
            *last_interior |= interior;
        } else {
            merged.push((cell, interior));
        }
    }
    Ok(merged)
}

/// Cover the complete semantic source in one adaptive traversal.
///
/// The selected source owner composes a collection before the coverer sees any
/// candidate. Bbox windows retain their separate target apportionment below.
pub(super) fn cover_s2_selected(
    source: &Shape,
    domain: crate::geometry::TopologyDomain,
    min_level: u8,
    max_level: u8,
    level_mod: u8,
    max_cells: Option<usize>,
    target_cells: usize,
    rule: CoverRule,
) -> Result<Vec<(CellId, bool)>, S2CoverError> {
    cover_s2_source(
        source,
        domain,
        min_level,
        max_level,
        level_mod,
        max_cells,
        target_cells,
        rule,
    )
    .map(Covering::into_cells)
}

/// Select visible cells from a tagged coverer emission.
fn membership_from_tagged(
    tagged: Vec<(CellId, bool)>,
    cell_rule: CellRule,
    bbox_visible: Option<Vec<CellId>>,
) -> Vec<CellId> {
    if cell_rule == CellRule::Bbox {
        return bbox_visible.expect("bbox cells were built");
    }
    debug_assert!(matches!(
        cell_rule,
        CellRule::Overlap | CellRule::Within | CellRule::Center
    ));
    // Rule-specific visibility was decided by the cover traversal. The tagged
    // stream therefore contains only retained, budgeted result cells.
    tagged.into_iter().map(|(cell, _)| cell).collect()
}

/// Build an exact-classified S2 coverage of `geometry` for either public cover
/// function.
///
/// Visible cells come from the coverer for `cell_rule` only; the tagged
/// emission has already applied its visibility and finite-budget policy.
pub(crate) fn build_coverage(
    geometry: &PyGeometry,
    budget: S2LevelBudget,
    cell_rule: CellRule,
) -> Result<Vec<CellId>, GridCoverError> {
    if geometry.shape.is_empty() {
        return Err(GridCoverError::Empty("S2"));
    }
    let domain = crate::geometry::topology_domain(&geometry.frame)?;
    if cell_rule != CellRule::Bbox
        && let crate::geometry::TopologyDomain::Spherical(frame) = domain
    {
        let rule = cover_rule(cell_rule);
        let tagged = Coverer {
            min_level: budget.min_level,
            max_level: budget.max_level,
            level_mod: budget.level_mod,
            max_cells: budget.max_cells,
            target_cells: budget.target_cells,
        }
        .cover_spherical(geometry.shape.as_ref(), frame, rule)?
        .into_cells();
        return Ok(membership_from_tagged(tagged, cell_rule, None));
    }
    let (tagged, bbox_visible) = if cell_rule == CellRule::Bbox {
        let windows = match domain {
            crate::geometry::TopologyDomain::Spherical(frame) => {
                spherical_envelope_windows(geometry.shape.as_ref(), frame)?
            },
            crate::geometry::TopologyDomain::Cartesian
            | crate::geometry::TopologyDomain::Chart(_) => {
                let cover_shape = cover_working_shape(&geometry.frame, geometry.shape.as_ref())?;
                envelope_windows(&cover_shape)
            },
        };
        let windows = windows
            .into_iter()
            .map(crate::geometry::bounds_to_shape)
            .collect::<crate::error::Result<Vec<_>>>()?;
        let cells = cover_s2_shapes(
            windows,
            budget.min_level,
            budget.max_level,
            budget.level_mod,
            budget.max_cells,
            budget.target_cells,
            CoverRule::Overlap,
        )?
        .into_iter()
        .map(|(cell, _)| cell)
        .collect();
        (Vec::new(), Some(cells))
    } else {
        let rule = cover_rule(cell_rule);
        let tagged = cover_s2_selected(
            geometry.shape.as_ref(),
            domain,
            budget.min_level,
            budget.max_level,
            budget.level_mod,
            budget.max_cells,
            budget.target_cells,
            rule,
        )?;
        (tagged, None)
    };

    Ok(membership_from_tagged(tagged, cell_rule, bbox_visible))
}

fn cover_rule(cell_rule: CellRule) -> CoverRule {
    match cell_rule {
        CellRule::Overlap => CoverRule::Overlap,
        CellRule::Within => CoverRule::Within,
        CellRule::Center => CoverRule::Center,
        CellRule::Bbox => unreachable!("bbox uses its envelope windows"),
    }
}

/// Register the S2 classes, flat functions, and pickle rebuilder.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    crate::add_functions!(m;
        s2_cells, s2_cover, s2_bounding_cell,
        _unpickle_s2_cell_v1,
    );
    crate::add_classes!(m; PyS2Cell);
    Ok(())
}

#[cfg(test)]
mod bbox_window_dedup_tests {
    use super::deduplicate_bbox_windows;
    use crate::geometry::{LineSeq, Point, Shape};
    use crate::py::cells::coverage_ops::envelope_windows;

    fn line(west: f64, east: f64, latitude: f64) -> Shape {
        Shape::LineString(
            LineSeq::segment(
                Point::new_raw_xy(west, latitude),
                Point::new_raw_xy(east, latitude),
            )
            .expect("valid bbox component line"),
        )
    }

    fn windows(lines: Vec<Shape>) -> Vec<Shape> {
        let source = Shape::geometry_collection(lines).expect("valid bbox components");
        envelope_windows(&source)
            .into_iter()
            .map(|bounds| crate::geometry::bounds_to_shape(bounds).unwrap())
            .collect()
    }

    #[test]
    fn exact_bbox_window_dedup_preserves_first_order_and_bound_bits() {
        let east = line(179.5, 180.0, 0.0);
        let west = line(-180.0, -179.5, 0.0);
        let mut seam_windows = windows(vec![east.clone(), west.clone(), east, west]);
        assert_eq!(seam_windows.len(), 4);

        deduplicate_bbox_windows(&mut seam_windows);

        assert_eq!(seam_windows.len(), 2);
        let mut seam_windows_iter = seam_windows.iter();
        let east_window = seam_windows_iter.next().expect("first seam window");
        let west_window = seam_windows_iter.next().expect("second seam window");
        assert_eq!(
            east_window
                .bounds()
                .expect("east seam window has bounds")
                .minx()
                .to_bits(),
            179.5_f64.to_bits()
        );
        assert_eq!(
            west_window
                .bounds()
                .expect("west seam window has bounds")
                .minx()
                .to_bits(),
            (-180.0_f64).to_bits()
        );

        let mut reversed_lines = windows(vec![line(-10.0, 10.0, 0.0), line(10.0, -10.0, 0.0)]);
        assert_eq!(reversed_lines.len(), 2);
        let mut reversed_iter = reversed_lines.iter();
        let forward_window = reversed_iter.next().expect("forward line envelope");
        let backward_window = reversed_iter.next().expect("backward line envelope");
        assert_eq!(
            forward_window.bounds(),
            backward_window.bounds(),
            "reversed source spelling produces the same exact envelope window"
        );
        deduplicate_bbox_windows(&mut reversed_lines);
        assert_eq!(reversed_lines.len(), 1);

        let mut signed_zero_lines = windows(vec![line(-0.0, 10.0, 0.0), line(0.0, 10.0, 0.0)]);
        assert_eq!(signed_zero_lines.len(), 2);
        let mut signed_zero_iter = signed_zero_lines.iter();
        let negative_zero_window = signed_zero_iter.next().expect("negative-zero window");
        let positive_zero_window = signed_zero_iter.next().expect("positive-zero window");
        assert!(
            negative_zero_window
                .covers(positive_zero_window)
                .expect("same support")
        );
        assert!(
            positive_zero_window
                .covers(negative_zero_window)
                .expect("same support")
        );
        assert_ne!(
            negative_zero_window
                .bounds()
                .expect("negative-zero window has bounds")
                .minx()
                .to_bits(),
            positive_zero_window
                .bounds()
                .expect("positive-zero window has bounds")
                .minx()
                .to_bits()
        );

        deduplicate_bbox_windows(&mut signed_zero_lines);

        assert_eq!(
            signed_zero_lines.len(),
            2,
            "topological equality does not merge distinct exact bound bits"
        );
    }
}
