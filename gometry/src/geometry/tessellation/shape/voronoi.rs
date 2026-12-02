//! Planar point-site admission and shared Voronoi result assembly.

use super::{
    ExpansionBudget, GeometryErrorKind, Point, PointKey, Result, Shape, Site, certified_delaunay,
    voronoi_dcel,
};

/// Canonicalize coincident point sites while retaining the first source record.
pub(in crate::geometry::tessellation) fn canonical_voronoi_sites(
    points: Vec<Point>,
) -> Result<Vec<Site>> {
    let mut seen = crate::collections::try_hash_set_with_capacity(points.len())?;
    let mut unique: Vec<(usize, Point)> = Vec::with_capacity(points.len());
    for (source_ordinal, mut point) in points.into_iter().enumerate() {
        point.x += 0.0;
        point.y += 0.0;
        let key = PointKey::new(point);
        if seen.insert(key) {
            unique.push((source_ordinal, point));
        }
    }
    drop(seen);
    unique.sort_unstable_by(|(left_ordinal, left), (right_ordinal, right)| {
        left.x
            .total_cmp(&right.x)
            .then_with(|| left.y.total_cmp(&right.y))
            .then_with(|| left_ordinal.cmp(right_ordinal))
    });
    let sites: Vec<Site> = unique
        .into_iter()
        .enumerate()
        .map(|(id, (source_ordinal, point))| Site::raw(id, point, source_ordinal))
        .collect();
    Ok(sites)
}

impl Shape {
    /// Cartesian Voronoi cells in first distinct-coordinate occurrence order.
    ///
    /// `clip` restricts the single diagram to a valid Polygon or MultiPolygon;
    /// absence uses the existing padded coordinate domain. Each site receives
    /// one Polygon, MultiPolygon or typed empty Polygon. Coincident sites retain
    /// their first source record; this construction never snaps sites together.
    pub(crate) fn planar_voronoi_cells(
        &self,
        clip: Option<&Self>,
        budget: &mut ExpansionBudget,
    ) -> Result<Vec<Self>> {
        let polygons = planar_clip_polygons(clip)?;
        let (sites, mesh) = self.prepare_planar_voronoi()?;
        if sites.is_empty() {
            return Ok(Vec::new());
        }
        if polygons.is_some_and(<[crate::geometry::Polygon]>::is_empty) {
            return Ok(std::iter::repeat_with(empty_planar_cell)
                .take(sites.len())
                .collect());
        }
        let Some(mesh) = mesh else {
            let cell = if let Some(clip) = clip {
                if clip.validate()?.is_some() {
                    return Err(GeometryErrorKind::voronoi("Voronoi clip region is invalid"));
                }
                clip.force_2d()?
            } else {
                empty_planar_cell()
            };
            return Ok(vec![cell]);
        };
        let diagram = voronoi_dcel::build_planar_region_product(
            &sites,
            polygons,
            budget,
            &mesh,
            voronoi_dcel::VoronoiProduct::Polygons,
        )?;
        let (parts, receipt) = diagram.into_polygon_outputs();
        let mut grouped: Vec<Vec<crate::geometry::Polygon>> =
            std::iter::repeat_with(Vec::new).take(sites.len()).collect();
        for part in parts {
            let owner = part
                .owner
                .filter(|&owner| receipt.has_site(owner))
                .ok_or_else(|| {
                    GeometryErrorKind::voronoi("Voronoi cell has no admitted source owner")
                })?;
            grouped
                .get_mut(owner as usize)
                .ok_or_else(|| {
                    GeometryErrorKind::voronoi("Voronoi cell owner is outside the site table")
                })?
                .push(part.polygon);
        }
        let mut order: Vec<_> = receipt
            .sites
            .iter()
            .map(|site| (site.source_ordinal, site.id as usize))
            .collect();
        order.sort_unstable();
        Ok(order
            .into_iter()
            .map(|(_, id)| {
                let parts = std::mem::take(
                    grouped
                        .get_mut(id)
                        .expect("source order indexes admitted sites"),
                );
                if parts.is_empty() {
                    empty_planar_cell()
                } else {
                    Self::narrow_polygons(crate::geometry::CoordinateAxes::XY, parts)
                }
            })
            .collect())
    }

    /// Publish each internal Cartesian Voronoi interface once.
    ///
    /// The optional Polygon/MultiPolygon restricts the same complete diagram;
    /// clip exterior and hole boundaries are excluded. Returned line windows
    /// share the DCEL's published coordinates without a second rounding pass.
    pub(crate) fn planar_voronoi_edges(
        &self,
        clip: Option<&Self>,
        budget: &mut ExpansionBudget,
    ) -> Result<Vec<Self>> {
        let polygons = planar_clip_polygons(clip)?;
        let (sites, mesh) = self.prepare_planar_voronoi()?;
        if sites.is_empty() || polygons.is_some_and(<[crate::geometry::Polygon]>::is_empty) {
            return Ok(Vec::new());
        }
        let Some(mesh) = mesh else {
            if let Some(clip) = clip
                && clip.validate()?.is_some()
            {
                return Err(GeometryErrorKind::voronoi("Voronoi clip region is invalid"));
            }
            return Ok(Vec::new());
        };
        let diagram = voronoi_dcel::build_planar_region_product(
            &sites,
            polygons,
            budget,
            &mesh,
            voronoi_dcel::VoronoiProduct::Edges,
        )?;
        let (coordinates, offsets, _receipt) =
            diagram.into_edges().into_line_column_with_receipt()?;
        offsets
            .as_slice()
            .array_windows::<2>()
            .map(|&[start, end]| {
                let window = crate::geometry::CoordWindow::from_range(
                    start as usize..end as usize,
                    coordinates.len(),
                );
                Ok(Self::LineString(crate::geometry::LineSeq::try_new(
                    coordinates.view(window),
                )?))
            })
            .collect()
    }

    fn prepare_planar_voronoi(&self) -> Result<(Vec<Site>, Option<super::CertifiedDelaunay>)> {
        let mut points = Vec::new();
        self.try_for_each_point(|point| -> Result<()> {
            points.push(point);
            Ok(())
        })?;
        let sites = canonical_voronoi_sites(points)?;
        if let Some(last) = sites.len().checked_sub(1) {
            u32::try_from(last).map_err(|_| crate::error::ResourceError::SizeOverflow)?;
        }
        let mesh = if sites.len() >= 2 {
            Some(certified_delaunay(&sites)?)
        } else {
            None
        };
        Ok((sites, mesh))
    }
}

fn planar_clip_polygons(clip: Option<&Shape>) -> Result<Option<&[crate::geometry::Polygon]>> {
    use crate::geometry::GeometryKind;
    match clip {
        None => Ok(None),
        Some(Shape::Polygon(polygon)) => Ok(Some(if polygon.shell().is_none() {
            &[]
        } else {
            std::slice::from_ref(polygon)
        })),
        Some(Shape::MultiPolygon(polygons)) => Ok(Some(polygons.as_ref())),
        Some(Shape::Empty(GeometryKind::Polygon | GeometryKind::MultiPolygon, _)) => Ok(Some(&[])),
        Some(_) => Err(GeometryErrorKind::voronoi(
            "Voronoi clip must be a Polygon or MultiPolygon",
        )),
    }
}

const fn empty_planar_cell() -> Shape {
    Shape::Empty(
        crate::geometry::GeometryKind::Polygon,
        crate::geometry::CoordinateAxes::XY,
    )
}
