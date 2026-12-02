//! Original Cartesian field bindings for displaced offset carriers.
//!
//! Genuine corner images name stored records. New carrier cuts project against
//! the untrimmed original construction, then use the shared root evaluator;
//! neither a displaced corner's fields nor an emitted chord becomes a source.

use crate::error::{ResourceError, Result};
use crate::geometry::constructive::unit_right_normal;
use crate::geometry::ordinates::{
    RootCatalog, RootId, RootRequest, RootSourceData, SourceParameterUncertainty,
};
use crate::geometry::{Coordinates, ExactDyadic, ExactRational, GeometryErrorKind};

/// Borrow one original path without composing its endpoint attributes.
pub(super) struct OffsetFields<'source, C: Coordinates + ?Sized> {
    source: &'source C,
}

impl<'source, C: Coordinates + ?Sized> OffsetFields<'source, C> {
    pub(super) const fn new(source: &'source C) -> Self {
        Self { source }
    }

    fn edge_count(&self) -> usize {
        self.source.coord_count().saturating_sub(1)
    }

    /// Bind one genuine image to its actual stored occurrence.
    pub(super) fn corner(&self, record: usize) -> Result<RootRequest> {
        let root = self
            .edge_count()
            .checked_add(record)
            .ok_or(ResourceError::SizeOverflow)?;
        RootRequest::new_with_work(
            RootId::from_index(u32::try_from(root).map_err(|_| ResourceError::SizeOverflow)?),
            ExactRational::zero(),
            &mut crate::work::Unmetered,
        )
    }

    /// Bind an exact contact to a Cartesian source carrier's original fraction.
    ///
    /// `point` is a homogeneous contact in the derived drawing. Signed positive
    /// distance selects the source's left side. Project before clamping: clipped
    /// miters may move the emitted endpoints outside their original edge range.
    pub(super) fn carrier(
        &self,
        edge: usize,
        distance: f64,
        point: &[ExactDyadic; 3],
    ) -> Result<RootRequest> {
        let start = self.source.nth_coord(edge);
        let end = self.source.nth_coord(edge.wrapping_add(1));
        let Some((nx, ny)) = unit_right_normal(start, end) else {
            return Err(GeometryErrorKind::message(
                "offset carrier has no original direction",
            ));
        };
        let dx = ExactDyadic::from_f64(end.x).try_subtract(ExactDyadic::from_f64(start.x))?;
        let dy = ExactDyadic::from_f64(end.y).try_subtract(ExactDyadic::from_f64(start.y))?;
        let distance = ExactDyadic::from_f64(distance);
        let sx = ExactDyadic::from_f64(start.x)
            .try_subtract(ExactDyadic::from_f64(nx).try_product(&distance)?)?;
        let sy = ExactDyadic::from_f64(start.y)
            .try_subtract(ExactDyadic::from_f64(ny).try_product(&distance)?)?;
        let [x, y, weight] = point;
        let x = x.clone().try_subtract(sx.try_product(weight)?)?;
        let y = y.clone().try_subtract(sy.try_product(weight)?)?;
        let numerator = x.try_product(&dx)?.try_add(y.try_product(&dy)?)?;
        let denominator = dx
            .try_product(&dx)?
            .try_add(dy.try_product(&dy)?)?
            .try_product(weight)?;
        let mut parameter = ExactRational::new(numerator, denominator)?;
        if parameter.try_cmp(&ExactRational::zero())?.is_lt() {
            parameter = ExactRational::zero();
        } else if parameter.try_cmp(&ExactRational::one())?.is_gt() {
            parameter = ExactRational::one();
        }
        RootRequest::projected_with_work(
            RootId::from_index(u32::try_from(edge).map_err(|_| ResourceError::SizeOverflow)?),
            parameter,
            SourceParameterUncertainty::Exact,
            &mut crate::work::Unmetered,
        )
    }
}

impl<C: Coordinates + ?Sized> RootCatalog for OffsetFields<'_, C> {
    fn source_root(&self, root: RootId) -> Option<RootSourceData<'_>> {
        let index = root.index();
        if index < self.edge_count() {
            Some(RootSourceData::PlanarEdge([
                self.source.nth_coord(index),
                self.source.nth_coord(index.wrapping_add(1)),
            ]))
        } else {
            let vertex = index.wrapping_sub(self.edge_count());
            (vertex < self.source.coord_count())
                .then(|| RootSourceData::Point(self.source.nth_coord(vertex)))
        }
    }

    fn source_record(&self, _: RootId) -> usize {
        0
    }

    fn source_vertex(&self, root: RootId, end: bool) -> usize {
        if root.index() < self.edge_count() {
            root.index().wrapping_add(usize::from(end))
        } else {
            root.index().wrapping_sub(self.edge_count())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::geometry::constructive::WalkJoinRule;
    use crate::geometry::constructive::offset::offset_curve_points;
    use crate::geometry::graph::CellTopology as _;
    use crate::geometry::ordinates::{RequestRowInput, resolve_request_rows};
    use crate::geometry::overlay::DerivedPlanarDrawing;
    use crate::geometry::{CoordSeq, ExpansionBudget, Point, Segment, XY};

    #[test]
    fn moved_corner_and_new_cut_resolve_different_original_locations() {
        let source = CoordSeq::try_from_vecs(
            vec![0.0, 4.0, 4.0],
            vec![0.0, 0.0, 4.0],
            Some(vec![2.0, 6.0, 10.0]),
            None,
        )
        .unwrap();
        let raw = offset_curve_points(
            &source,
            1.0,
            WalkJoinRule::Miter { limit: 5.0 },
            None,
            &mut ExpansionBudget::new("offset_curve", "tolerance"),
        )
        .unwrap()
        .unwrap();
        assert_eq!(raw[1].xy(), XY::new(3.0, 1.0));
        assert_eq!(raw[1].z(), Some(6.0));
        let drawing = DerivedPlanarDrawing::build(
            vec![
                (
                    Segment {
                        start: raw[0].xy(),
                        end: raw[1].xy(),
                    },
                    (),
                ),
                (
                    Segment {
                        start: XY::new(1.5, 0.0),
                        end: XY::new(1.5, 2.0),
                    },
                    (),
                ),
            ],
            "offset_curve",
        )
        .unwrap();
        let node = (0..drawing.cells().node_count())
            .find(|&node| drawing.site_uses(node as u32).len() == 2)
            .expect("the two actual proxies have a constructed contact") as u32;
        let fields = OffsetFields::new(&source);
        let mut preparation = ExpansionBudget::new("offset_curve", "tolerance");
        let prepared = super::super::prepare_offset_walk(
            &source,
            1.0,
            WalkJoinRule::Miter { limit: 5.0 },
            None,
            &mut preparation,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            preparation.used(),
            0,
            "a candidate does not spend final publication"
        );
        // A left offset is prepared in reverse walk order. Use its actual
        // carrier receipt rather than treating the displayed raw chord as root.
        let end = std::iter::zip(&prepared.xs, &prepared.ys)
            .position(|(&x, &y)| XY::new(x, y) == raw[0].xy())
            .unwrap();
        let corner = std::iter::zip(&prepared.xs, &prepared.ys)
            .position(|(&x, &y)| XY::new(x, y) == raw[1].xy())
            .unwrap();
        let exact = drawing.exact_point(node);
        let mut cut = Vec::new();
        prepared
            .append_contact_requests(end, None, exact.as_ref(), 1.0, &mut cut)
            .unwrap();
        let corner_node = (0..drawing.cells().node_count())
            .find(|&node| {
                drawing
                    .site_uses(node as u32)
                    .iter()
                    .any(|use_| use_.input == 0 && use_.endpoints[1])
            })
            .expect("the moved corner retains its actual proxy endpoint image")
            as u32;
        let mut corner_image = Vec::new();
        prepared
            .append_contact_requests(
                end,
                Some(corner),
                drawing.exact_point(corner_node).as_ref(),
                1.0,
                &mut corner_image,
            )
            .unwrap();
        let requests = [
            RequestRowInput {
                axes: source.axes(),
                requests: cut,
            },
            RequestRowInput {
                axes: source.axes(),
                requests: corner_image,
            },
        ];
        let values = resolve_request_rows::<crate::crs::GeodesicMetric, _>(
            &requests,
            &fields,
            None,
            &mut crate::work::Unmetered,
        )
        .unwrap();
        assert_eq!(drawing.point(node), XY::new(1.5, 1.0));
        assert_eq!(values[0].z_value(), Some(3.5));
        assert_eq!(values[1].z_value(), Some(6.0));
        assert_eq!(raw.first().unwrap().xy(), Point::new_raw_xy(0.0, 1.0).xy());
    }
}
