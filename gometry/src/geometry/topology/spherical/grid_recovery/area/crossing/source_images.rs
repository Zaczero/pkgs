//! Admit original source occurrences and their endpoint images for crossing recovery.
//!
//! A complete admission covers the original edge and point inventories in order.
//! An unsupported optional drawing still visits later mandatory ring endpoints,
//! so a boundary obstruction cannot be hidden by an earlier decline.

use super::super::super::LinePin;
use super::super::Lattice;
use crate::error::Result;
use crate::geometry::sources::{SourceCatalog, SourcePathKind};
use crate::geometry::{Point, same_point, same_topological_coordinate};
use crate::work::Work;

/// Original edge endpoints and their drawn copies, with separate point-root images.
/// Both edge columns have one row per source ordinal, never per graph fragment.
pub(super) struct SourceImages {
    edges: Vec<[Point; 2]>,
    snapped: Vec<[Point; 2]>,
    point_sites: Vec<Point>,
}

impl SourceImages {
    /// Whole original spans in ledger order.
    pub(super) fn edges(&self) -> &[[Point; 2]] {
        &self.edges
    }

    /// Drawn point roots in original point-record order.
    pub(super) fn point_sites(&self) -> &[Point] {
        &self.point_sites
    }

    /// Original endpoints of an edge already admitted in the source inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "original edge ordinals address whole admitted source rows"
    )]
    pub(super) fn edge(&self, source: usize) -> [Point; 2] {
        self.edges[source]
    }

    /// Drawn endpoints of an edge already admitted in the source inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "snapped endpoints are published alongside the original edge row"
    )]
    pub(super) fn snapped(&self, source: usize) -> [Point; 2] {
        self.snapped[source]
    }

    /// Drawn site of a root already admitted in the independent point inventory.
    #[expect(
        clippy::indexing_slicing,
        reason = "a point origin names a row in the admitted point inventory"
    )]
    pub(super) fn point(&self, source: usize) -> Point {
        self.point_sites[source]
    }
}

/// Crossing source images and the line-collapse facts established at admission.
pub(super) enum SiteAdmission {
    Ready {
        images: SourceImages,
        turns: Vec<usize>,
        has_confinement: bool,
    },
    Incompatible,
    BoundaryQuotient,
    Unresolved,
}

/// Resolve a pin issued by line admission for the current source catalog.
#[expect(
    clippy::indexing_slicing,
    reason = "line_pins publishes a pin in each surviving original edge's slot"
)]
pub(super) const fn pin_at(pins: &[LinePin], source: usize) -> LinePin {
    pins[source]
}

/// Admit source spans and the drawn literals in original occurrence order.
pub(super) fn admit(
    sources: &SourceCatalog,
    grid: &Lattice,
    pins: Option<&[LinePin]>,
    latitudes: &[Option<f64>],
    work: &mut impl Work,
) -> Result<SiteAdmission> {
    let frame = sources.spherical_frame();
    let held = !super::super::super::super::grid_cells::native_window_axes(frame);
    let pin = |point| grid.ordinary_area_pin(point);
    let unresolved = Ok(SiteAdmission::Unresolved);
    work.charge_product_into_error(sources.edge_count(), 2)?;
    let mut edges = Vec::new();
    let mut snapped = Vec::new();
    let mut eligible = true;
    let mut has_confinement = false;
    let mut boundary_quotient = false;
    let mut turns = Vec::new();
    for path in &sources.paths {
        let ring = matches!(path.kind, SourcePathKind::Ring { .. });
        for source in path.edges.clone() {
            work.charge_into_error(1)?;
            // An unsupported optional drawing cannot hide a later mandatory
            // ring obstruction. Once it fails, only ring endpoints still matter.
            if !eligible && !ring {
                continue;
            }
            let edge = path.edge_points(source);
            let mut sites = edge;
            let mut admitted_ends = true;
            let prepared = pins.map(|pins| pin_at(pins, source));
            let confined = matches!(prepared, Some(LinePin::Confined(_)));
            has_confinement |= confined;
            let pinned = prepared.map_or([None; 2], |pin| pin.ends().map(Some));
            for ((point, site), pinned) in edge.into_iter().zip(&mut sites).zip(pinned) {
                let ordinary = pin(point);
                if !(ordinary || ring && super::super::authored_seam_port(grid, point)) {
                    admitted_ends = false;
                    continue;
                }
                let literal = match pinned {
                    Some(literal) => literal,
                    None => grid.snap(point, work)?,
                };
                if !ordinary {
                    // The source edge keeps its signed occurrence. Only the
                    // routed copy uses the canonical literal at the moved latitude.
                    let mapped = if same_topological_coordinate(literal.x, point.x) {
                        super::super::super::canonical_seam_site(frame, grid, literal, work)?
                    } else {
                        None
                    };
                    if let Some(mapped) = mapped {
                        *site = mapped;
                    } else {
                        admitted_ends = false;
                    }
                    continue;
                }
                *site = literal;
                if ring && site.y.abs() > frame.pole() {
                    return Ok(SiteAdmission::Incompatible);
                }
                admitted_ends &= pin(*site);
            }
            let [start, end] = sites;
            let same_site = same_point(start, end);
            boundary_quotient |= ring && same_site && sites.into_iter().all(pin) && admitted_ends;
            let turn = !ring && !confined && same_site;
            if turn {
                turns.push(source);
            }
            eligible &= admitted_ends
                && (confined || turn || !same_site)
                && if held {
                    grid.certifies_open_native_link(edge, sites, work)?
                } else if ring
                    && frame != crate::geographic::GeographicFrame::crs84()
                    && edge
                        .iter()
                        .any(|&p| super::super::authored_seam_port(grid, p))
                {
                    let source_germ = super::super::authored_seam_germ(grid, edge, work)?;
                    source_germ.is_some()
                        && source_germ == super::super::authored_seam_germ(grid, sites, work)?
                } else {
                    grid.admits_crossing_span(edge) && grid.admits_crossing_span(sites)
                };
            if eligible {
                edges.push(edge);
                snapped.push(sites);
            }
        }
    }
    if !eligible {
        return if boundary_quotient {
            Ok(SiteAdmission::BoundaryQuotient)
        } else {
            unresolved
        };
    }
    work.charge_product_into_error(sources.points.len(), 1)?;
    let mut point_sites = Vec::with_capacity(sources.points.len());
    for (root, &latitude) in sources.points.iter().zip(latitudes) {
        if !pin(root.point) {
            return unresolved;
        }
        let site = grid.snap_point_longitude(root.point, latitude, work)?;
        if !pin(site) {
            return unresolved;
        }
        point_sites.push(site);
    }
    Ok(SiteAdmission::Ready {
        images: SourceImages {
            edges,
            snapped,
            point_sites,
        },
        turns,
        has_confinement,
    })
}
