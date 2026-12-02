//! Literal coordinate identity for planar constrained triangulation.

use rstar::AABB;

use super::super::exact_delaunay::MeshCoordinates;
use super::{CdtCoordinates, CdtKey, CdtPosition, CdtQuery, opposite_nonzero};
use crate::error::Result;
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::tessellation::exact;
use crate::geometry::{GeometryErrorKind, Point, XY, open_xy_cycle_magnitude};

impl CdtPosition {
    fn from_point(point: XY) -> Self {
        Self {
            exact: [
                exact::ExactDyadic::from_f64(point.x),
                exact::ExactDyadic::from_f64(point.y),
            ],
            proposal: point,
        }
    }
}

impl CdtCoordinates {
    pub(in crate::geometry::tessellation::delaunay) fn raw(
        sites: &[Point],
        source_occurrences: &[Point],
    ) -> Self {
        Self {
            sites: sites
                .iter()
                .map(|point| CdtPosition::from_point(point.xy()))
                .collect(),
            source_occurrences: source_occurrences
                .iter()
                .map(|point| CdtPosition::from_point(point.xy()))
                .collect(),
        }
    }

    pub(in crate::geometry::tessellation::delaunay) fn push_generated(
        &mut self,
        point: XY,
    ) -> usize {
        let site = self.sites.len();
        self.sites.push(CdtPosition::from_point(point));
        site
    }

    pub(super) fn reserve_generated(&mut self) {
        self.sites.reserve(1);
    }

    pub(super) const fn point_query(&self, point: XY) -> CdtQuery {
        CdtQuery::Point(point)
    }

    pub(super) const fn source_query(&self, occurrence: usize) -> CdtQuery {
        CdtQuery::Source(occurrence)
    }

    pub(super) const fn site_query(&self, site: usize) -> CdtQuery {
        CdtQuery::Site(site)
    }

    pub(in crate::geometry::tessellation::delaunay) fn site_xy(&self, site: usize) -> XY {
        self.sites
            .get(site)
            .expect("CDT site belongs to its coordinate table")
            .proposal
    }

    pub(in crate::geometry::tessellation::delaunay) fn source_xy(&self, occurrence: usize) -> XY {
        self.source_occurrences
            .get(occurrence)
            .expect("CDT source occurrence belongs to its coordinate table")
            .proposal
    }

    pub(super) fn proposal_xy(&self, query: CdtQuery) -> XY {
        match query {
            CdtQuery::Site(site) => self.site_xy(site),
            CdtQuery::Source(occurrence) => self.source_xy(occurrence),
            CdtQuery::Point(point) => point,
        }
    }

    pub(super) fn between(&self, start: CdtQuery, end: CdtQuery, point: CdtQuery) -> bool {
        let [start_x, start_y] = self.exact_xy(start);
        let [end_x, end_y] = self.exact_xy(end);
        let [point_x, point_y] = self.exact_xy(point);
        let between_axis =
            |start: &exact::ExactDyadic, end: &exact::ExactDyadic, point: &exact::ExactDyadic| {
                let (low, high) = if start.cmp(end).is_le() {
                    (start, end)
                } else {
                    (end, start)
                };
                low.cmp(point).is_le() && point.cmp(high).is_le()
            };
        between_axis(&start_x, &end_x, &point_x)
            && between_axis(&start_y, &end_y, &point_y)
            && (start_x != point_x || start_y != point_y)
            && (end_x != point_x || end_y != point_y)
    }

    pub(super) fn on_segment(
        &self,
        start: CdtQuery,
        end: CdtQuery,
        point: CdtQuery,
    ) -> Result<bool> {
        Ok(self.orient([start, end, point])? == ExactSign::Zero
            && (self.exact_xy(start) == self.exact_xy(point)
                || self.exact_xy(end) == self.exact_xy(point)
                || self.between(start, end, point)))
    }

    pub(super) fn segments_properly_cross(&self, [a, b, c, d]: [CdtQuery; 4]) -> Result<bool> {
        let first_a = self.orient([a, b, c])?;
        let first_b = self.orient([a, b, d])?;
        let second_c = self.orient([c, d, a])?;
        let second_d = self.orient([c, d, b])?;
        Ok(opposite_nonzero(first_a, first_b) && opposite_nonzero(second_c, second_d))
    }

    pub(super) fn interpolate_source_parameter(
        &self,
        lo: &exact::ExactRational,
        hi: &exact::ExactRational,
        start: CdtQuery,
        end: CdtQuery,
        point: CdtQuery,
    ) -> Result<exact::ExactRational> {
        let [start_x, start_y] = self.exact_xy(start);
        let [end_x, end_y] = self.exact_xy(end);
        let [point_x, point_y] = self.exact_xy(point);
        let dx = end_x.try_subtract(start_x.clone())?;
        let (numerator, denominator) = if dx.is_zero() {
            (
                point_y.try_subtract(start_y.clone())?,
                end_y.try_subtract(start_y)?,
            )
        } else {
            (point_x.try_subtract(start_x)?, dx)
        };
        if denominator.is_zero() {
            return Err(GeometryErrorKind::triangulation(
                "source constraint has coincident endpoints",
            ));
        }
        let local = exact::ExactRational::new(numerator, denominator)?;
        lo.try_add(&hi.try_subtract(lo)?.try_product(&local)?)
    }

    pub(super) fn exact_xy(&self, query: CdtQuery) -> [exact::ExactDyadic; 2] {
        match query {
            CdtQuery::Site(site) => self
                .sites
                .get(site)
                .expect("CDT mesh site belongs to its coordinate table")
                .exact
                .clone(),
            CdtQuery::Source(occurrence) => self
                .source_occurrences
                .get(occurrence)
                .expect("CDT source query belongs to its occurrence table")
                .exact
                .clone(),
            CdtQuery::Point(point) => [
                exact::ExactDyadic::from_f64(point.x),
                exact::ExactDyadic::from_f64(point.y),
            ],
        }
    }

    pub(super) fn triangle_points(&self, [a, b, c]: [usize; 3]) -> [XY; 3] {
        [self.site_xy(a), self.site_xy(b), self.site_xy(c)]
    }

    pub(super) fn rounded_midpoint(&self, start: usize, end: usize) -> XY {
        let start = self.site_xy(start);
        let end = self.site_xy(end);
        XY::new(f64::midpoint(start.x, end.x), f64::midpoint(start.y, end.y))
    }

    pub(super) fn circumcenter(&self, triangle: [usize; 3]) -> Result<Option<XY>> {
        let [a, b, c] = triangle.map(|site| self.site_xy(site));
        exact::circumcenter(a, b, c)?.finite_rounding()
    }

    pub(super) fn axis_bounds(&self, query: CdtQuery) -> [(f64, f64); 2] {
        let point = self.proposal_xy(query);
        [(point.x, point.x), (point.y, point.y)]
    }

    pub(super) fn envelope(&self, queries: &[CdtQuery]) -> Result<AABB<[f64; 2]>> {
        let Some((&first, rest)) = queries.split_first() else {
            return Err(GeometryErrorKind::triangulation(
                "refinement envelope has no coordinates",
            ));
        };
        let [(mut min_x, mut max_x), (mut min_y, mut max_y)] = self.axis_bounds(first);
        for &query in rest {
            let [(low_x, high_x), (low_y, high_y)] = self.axis_bounds(query);
            min_x = min_x.min(low_x);
            max_x = max_x.max(high_x);
            min_y = min_y.min(low_y);
            max_y = max_y.max(high_y);
        }
        Ok(AABB::from_corners(
            [min_x.next_down(), min_y.next_down()],
            [max_x.next_up(), max_y.next_up()],
        ))
    }

    pub(super) fn in_diametral_circle(&self, start: usize, end: usize, point: CdtQuery) -> bool {
        let start = self.site_xy(start);
        let end = self.site_xy(end);
        let point = self.proposal_xy(point);
        (start.x - point.x) * (end.x - point.x) + (start.y - point.y) * (end.y - point.y) < 0.0
    }

    pub(super) fn triangle_exceeds_area(&self, sites: [usize; 3], max_area: f64) -> bool {
        let [a, b, c] = sites.map(|site| self.site_xy(site));
        open_xy_cycle_magnitude(&[a, b, c]).get() > max_area
    }
}

impl MeshCoordinates for CdtCoordinates {
    type Query = CdtQuery;
    type Key = CdtKey;

    fn query(&self, site: usize) -> Self::Query {
        CdtQuery::Site(site)
    }

    fn key(&self, query: Self::Query) -> Self::Key {
        CdtKey(self.exact_xy(query))
    }

    fn compare(&self, left: Self::Query, right: Self::Query) -> std::cmp::Ordering {
        super::exact_delaunay::compare_xy(self.proposal_xy(left), self.proposal_xy(right))
    }

    fn compare_x(&self, left: Self::Query, right: Self::Query) -> std::cmp::Ordering {
        super::exact_delaunay::compare_f64(self.proposal_xy(left).x, self.proposal_xy(right).x)
    }

    fn compare_y(&self, left: Self::Query, right: Self::Query) -> std::cmp::Ordering {
        super::exact_delaunay::compare_f64(self.proposal_xy(left).y, self.proposal_xy(right).y)
    }

    fn orient(&self, [a, b, c]: [Self::Query; 3]) -> Result<ExactSign> {
        Ok(exact::orient2d(
            self.proposal_xy(a),
            self.proposal_xy(b),
            self.proposal_xy(c),
        ))
    }

    fn incircle(&self, [a, b, c, d]: [Self::Query; 4]) -> Result<ExactSign> {
        exact::incircle(
            self.proposal_xy(a),
            self.proposal_xy(b),
            self.proposal_xy(c),
            self.proposal_xy(d),
        )
    }

    fn compare_axis_spans(
        &self,
        [min_x, max_x]: [Self::Query; 2],
        [min_y, max_y]: [Self::Query; 2],
    ) -> Result<std::cmp::Ordering> {
        let min_x = self.proposal_xy(min_x);
        let max_x = self.proposal_xy(max_x);
        let min_y = self.proposal_xy(min_y);
        let max_y = self.proposal_xy(max_y);
        Ok(super::exact_delaunay::compare_f64(
            max_x.x - min_x.x,
            max_y.y - min_y.y,
        ))
    }

    fn locality_xy(&self, site: usize) -> XY {
        self.site_xy(site)
    }
}
