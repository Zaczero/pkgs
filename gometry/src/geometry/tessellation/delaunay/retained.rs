//! Exact coordinate access for admitted geographic point charts.
//!
//! Native longitude and period lift retain identity independently of floating
//! locality proposals. Region triangulation consumes its canonical selected
//! complex rather than reconstructing polygon support in this point chart.

use super::{
    CertifiedDelaunay, ChartPointSite, GeographicFrame, Ordering, Result, XY,
    certified_delaunay_with_coordinates, exact, exact_delaunay, retained_site_longitude,
    retained_site_orientation,
};
use crate::geometry::numerics::product::ExactSign;

/// Borrowed exact coordinates for one already admitted geographic point chart.
/// Mesh ordinals index `sites`; source ordinals remain untouched in each site.
pub(in crate::geometry::tessellation) struct RetainedPointCoordinates<'a> {
    frame: GeographicFrame,
    sites: &'a [ChartPointSite],
}

impl<'a> RetainedPointCoordinates<'a> {
    pub(in crate::geometry::tessellation) const fn new(
        frame: GeographicFrame,
        sites: &'a [ChartPointSite],
    ) -> Self {
        Self { frame, sites }
    }

    fn site(&self, query: usize) -> ChartPointSite {
        self.sites
            .get(query)
            .copied()
            .expect("mesh site ordinals come from the admitted retained site rows")
    }

    fn exact_x(&self, query: usize) -> Result<exact::ExactDyadic> {
        let site = self.site(query);
        retained_site_longitude(self.frame.longitude(), site.longitude())
    }

    fn exact_y(&self, query: usize) -> exact::ExactDyadic {
        exact::ExactDyadic::from_f64(self.site(query).source_y())
    }

    fn exact_xy(&self, query: usize) -> Result<[exact::ExactDyadic; 2]> {
        Ok([self.exact_x(query)?, self.exact_y(query)])
    }
}

impl exact_delaunay::MeshCoordinates for RetainedPointCoordinates<'_> {
    type Query = usize;
    type Key = (i64, u64, u64);

    fn query(&self, site: usize) -> Self::Query {
        site
    }

    fn key(&self, query: Self::Query) -> Self::Key {
        let site = self.site(query);
        (
            site.longitude().periods(),
            crate::geometry::canonical_f64_bits(site.longitude().native().get()),
            crate::geometry::canonical_f64_bits(site.source_y()),
        )
    }

    fn compare(&self, left: Self::Query, right: Self::Query) -> Ordering {
        self.site(left).compare_chart_xy(self.site(right))
    }

    fn compare_x(&self, left: Self::Query, right: Self::Query) -> Ordering {
        let left = self.site(left);
        let right = self.site(right);
        left.longitude()
            .periods()
            .cmp(&right.longitude().periods())
            .then_with(|| {
                left.longitude()
                    .native()
                    .get()
                    .total_cmp(&right.longitude().native().get())
            })
    }

    fn compare_y(&self, left: Self::Query, right: Self::Query) -> Ordering {
        self.site(left)
            .source_y()
            .total_cmp(&self.site(right).source_y())
    }

    fn orient(&self, [a, b, c]: [Self::Query; 3]) -> Result<ExactSign> {
        let a = self.site(a);
        let b = self.site(b);
        let c = self.site(c);
        retained_site_orientation(self.frame.longitude(), &[
            (a.longitude(), a.source_y()),
            (b.longitude(), b.source_y()),
            (c.longitude(), c.source_y()),
        ])
    }

    fn incircle(&self, [a, b, c, d]: [Self::Query; 4]) -> Result<ExactSign> {
        exact::incircle_dyadic_points(
            self.exact_xy(a)?,
            self.exact_xy(b)?,
            self.exact_xy(c)?,
            self.exact_xy(d)?,
        )
    }

    fn compare_axis_spans(
        &self,
        [min_x, max_x]: [Self::Query; 2],
        [min_y, max_y]: [Self::Query; 2],
    ) -> Result<Ordering> {
        let min_chart_x = self.exact_x(min_x)?;
        let max_chart_x = self.exact_x(max_x)?;
        let min_chart_y = self.exact_y(min_y);
        let max_chart_y = self.exact_y(max_y);
        let x = max_chart_x.try_subtract(min_chart_x)?.abs();
        let y = max_chart_y.try_subtract(min_chart_y)?.abs();
        Ok(x.cmp(&y))
    }

    fn locality_xy(&self, site: usize) -> XY {
        let site = self.site(site);
        // Only a deterministic BRIO/Hilbert proposal: predicates use the exact
        // native coordinate and period lift above.
        XY::new(site.longitude().native().get(), site.source_y())
    }
}

/// Build the exact primal mesh from retained chart sites without publishing it.
pub(in crate::geometry::tessellation) fn certified_delaunay_for_retained_points(
    frame: GeographicFrame,
    sites: &[ChartPointSite],
) -> Result<CertifiedDelaunay> {
    let coordinates = RetainedPointCoordinates::new(frame, sites);
    certified_delaunay_with_coordinates(&coordinates, sites.len())
}
