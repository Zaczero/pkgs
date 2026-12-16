//! Immutable original-source preparation for repeated represented conversions.
//!
//! One retained product belongs to one unchanged original row. Construction runs
//! once in the actual source domain. Each conversion has its own source views,
//! positional objective, collection memo, field evaluation and publication budget.
//! Neither target geometry nor per-invocation query scratch is retained here.

use super::regions::CanonicalRegion;
use super::{SpaceShapeTransform, source_members};
use crate::error::Result;
use crate::geographic::GeodeticPole;
use crate::geometry::generated_budget::ExpansionBudget;
use crate::geometry::storage::ShapeRow;
use crate::geometry::{Bounds, ExactRational, Point, Shape, SourceEnvelope, TopologyDomain};

/// Original continuum scopes in the row's first-visit publication order.
///
/// The row's original immutable geometry remains with its caller. This product
/// must be used with that same row and source Space. Stored bindings contain
/// neither transformed values nor recipient axes.
pub(crate) struct RetainedShapeSource {
    domain: TopologyDomain,
    /// One canonical construction for every continuum and point recipient.
    /// Point-only values retain the existing vertex path instead.
    source: Option<CanonicalRegion>,
    /// Completed source construction, independent of invocation-local spend.
    construction: ExpansionBudget,
}

impl RetainedShapeSource {
    /// Continue this row's source-construction account for one conversion.
    ///
    /// The returned account is invocation-local. It carries completed source
    /// construction spend, while retries may fork provisional target work from
    /// this same baseline.
    pub(crate) fn invocation_budget(&self) -> ExpansionBudget {
        self.construction
            .continue_for("to_space", "generated records")
    }

    /// Lend the same original construction to another geometry consumer.
    ///
    /// Point-only scalar conversion uses its vertex path and has no complex.
    /// Original groups that require shared topology use `OriginalSource::build_rows`.
    #[cfg(test)]
    pub(in crate::geometry) const fn original(&self) -> Option<&crate::geometry::OriginalSource> {
        self.source.as_ref()
    }

    /// Candidate enclosures of the same immutable whole-value support.
    ///
    /// Point-only values use their original coordinates. A continuum value uses
    /// its sole retained construction, including point members and occupied area.
    /// Continuum Chart covers use the declared frame's native seam opening.
    /// No geographic intermediate or endpoint-only curved-image bound is used.
    ///
    /// # Errors
    ///
    /// Returns an error when original members cannot be inventoried, a point
    /// cannot be admitted in its coordinate sheet, a selected chart cannot be
    /// opened, or a spherical query fails.
    pub(crate) fn candidate_envelopes(&self, shape: &Shape) -> Result<Vec<SourceEnvelope>> {
        let Some(source) = &self.source else {
            let mut output = Vec::new();
            for member in source_members(shape)? {
                match member {
                    super::SourceMember::Point(point) => {
                        self.append_point_envelope(point, &mut output)?;
                    },
                    super::SourceMember::Points(points) => {
                        for point in points {
                            self.append_point_envelope(point, &mut output)?;
                        }
                    },
                    super::SourceMember::Line(_) | super::SourceMember::Polygon(_) => {
                        unreachable!("continuum values retain their shared source construction")
                    },
                }
            }
            return Ok(output);
        };
        source.support_envelopes()
    }

    /// X intervals occupied by this same source somewhere in a closed Y band.
    ///
    /// The band uses the coordinate sheet of `SourceEnvelope::Coordinates`.
    /// Intervals are ordered and disjoint. `None` retains the candidate: it
    /// denotes an unavailable coordinate view, not empty or undefined geometry.
    /// Endpoints remain rational through periodic copy nomination.
    /// No target map, original-field evaluation or clipped source rebuild occurs.
    pub(crate) fn candidate_band_intervals(
        &self,
        shape: &Shape,
        band: [f64; 2],
    ) -> Result<Option<Vec<[ExactRational; 2]>>> {
        if let Some(source) = &self.source {
            return source.candidate_band_intervals(band);
        }
        let mut intervals = Vec::new();
        for envelope in self.candidate_envelopes(shape)? {
            let SourceEnvelope::Coordinates(bounds) = envelope else {
                return Ok(None);
            };
            if bounds.miny() <= band[1] && bounds.maxy() >= band[0] {
                intervals.push([bounds.minx(), bounds.maxx()]);
            }
        }
        intervals.sort_unstable_by(|a, b| a[0].total_cmp(&b[0]));
        let mut output: Vec<[f64; 2]> = Vec::new();
        for [low, high] in intervals {
            if let Some(previous) = output.last_mut()
                && low <= previous[1]
            {
                previous[1] = previous[1].max(high);
            } else {
                output.push([low, high]);
            }
        }
        Ok(Some(
            output
                .into_iter()
                .map(|pair| pair.map(ExactRational::from_f64))
                .collect(),
        ))
    }

    fn append_point_envelope(&self, point: Point, output: &mut Vec<SourceEnvelope>) -> Result<()> {
        let point = match self.domain {
            TopologyDomain::Cartesian => point,
            TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) => {
                if frame != crate::geographic::GeographicFrame::crs84() {
                    output.push(SourceEnvelope::Unbounded);
                    return Ok(());
                }
                crate::crs::SourceCoordinateSheet::Geographic(frame).point(point)?
            },
        };
        let (minimum, maximum) = if !matches!(self.domain, TopologyDomain::Cartesian)
            && GeodeticPole::at_degrees(point.y).is_some()
        {
            (-180.0, 180.0)
        } else {
            (point.x, point.x)
        };
        output.push(SourceEnvelope::Coordinates(Bounds::new_raw(
            minimum, point.y, maximum, point.y,
        )));
        Ok(())
    }
}

impl SpaceShapeTransform {
    /// Convert a row, permitting an unavoidable-error proof from original endpoints.
    ///
    /// Witnesses belong to the selected current source and execute under the
    /// same held operation as continuation. Constructed one-sided positions,
    /// independent fields and proof-only guards are not witnesses. A fresh visitor
    /// is created on each native policy restart; insufficient evidence follows the
    /// ordinary consuming preparation. Identity and point-only paths need no
    /// continuum preflight and retain their existing complete conversion.
    pub(crate) fn transform_with_geometry_witnesses<
        T,
        Visit: FnMut(Point) -> std::ops::ControlFlow<T>,
    >(
        &self,
        shape: &Shape,
        make_visit: impl FnMut() -> Visit,
    ) -> Result<std::ops::ControlFlow<T, Shape>> {
        if self.exactly_representable_identity() {
            return self.transform(shape).map(std::ops::ControlFlow::Continue);
        }
        let retained = self.retain_source(shape)?;
        let members = source_members(shape)?;
        let Some(source) = &retained.source else {
            return self
                .transform_point_members(shape, &members, None)
                .map(std::ops::ControlFlow::Continue);
        };
        self.transform_sources_with_witnesses(
            shape,
            None,
            &members,
            source,
            retained.invocation_budget(),
            Some(make_visit),
        )
    }

    /// Numerical source bounds of the actual fixed raw Mercator executor.
    pub(crate) fn mercator_source_bounds(&self, bounds: Bounds) -> Bounds {
        self.coordinates.mercator_source_bounds(bounds)
    }
    /// Construct original support once for a reusable, unchanged source row.
    ///
    /// Construction does not attempt global target projection. In particular,
    /// a spherical Full source remains available for later bounded Mercator
    /// requests even though its selected poles have no global planar image.
    pub(crate) fn retain_source(&self, shape: &Shape) -> Result<RetainedShapeSource> {
        self.coordinates.admit_source_axes(ShapeRow::Shape(shape))?;
        let domain = self.coordinates.source_domain();
        let members = source_members(shape)?;
        let mut construction = ExpansionBudget::new("to_space", "generated records");
        let source = if members.iter().any(super::SourceMember::is_continuum) {
            self.coordinates.admit_continuum()?;
            // Only isolated Chart members need an explicit sheet here. Chart
            // edges retain directed half-turns. The spherical atlas needs the
            // authored records for both exact angular predicates and fields;
            // it nominates geometry coordinates separately at source_site.
            let shapes = members
                .iter()
                .map(|member| {
                    let shape = member.shape();
                    if let TopologyDomain::Chart(frame) = domain
                        && !member.is_continuum()
                        && let Some(bounds) = shape.bounds()
                        && (bounds.minx() < -frame.longitude().half_period()
                            || bounds.maxx() > frame.longitude().half_period())
                    {
                        let sheet = crate::crs::SourceCoordinateSheet::Geographic(frame);
                        return shape.map_points(&|point| sheet.point(point));
                    }
                    Ok(shape)
                })
                .collect::<Result<Vec<_>>>()?;
            Some(CanonicalRegion::build_rows(
                domain,
                &shapes,
                &mut construction,
            )?)
        } else {
            if let TopologyDomain::Chart(frame) | TopologyDomain::Spherical(frame) = domain {
                for member in &members {
                    match member {
                        super::SourceMember::Point(point) => {
                            crate::crs::ensure_geographic_lonlat_in_frame(frame, point.x, point.y)?;
                        },
                        super::SourceMember::Points(points) => {
                            crate::crs::ensure_geographic_coordseq_in_frame(frame, points)?;
                        },
                        super::SourceMember::Line(_) | super::SourceMember::Polygon(_) => {
                            unreachable!("continuum recipients use original native admission")
                        },
                    }
                }
            }
            None
        };
        Ok(RetainedShapeSource {
            domain,
            source,
            construction,
        })
    }

    /// Convert the retained row with invocation-local refinement and fields.
    ///
    /// `window`, when present, is in the admitted source coordinate sheet, before
    /// coordinate execution. Its views retain the same original source records.
    /// Rectangles are disjoint, ordered by X and share a latitude interval;
    /// an empty slice selects no support. `None` requests the complete source.
    pub(crate) fn transform_retained(
        &self,
        shape: &Shape,
        retained: &RetainedShapeSource,
        window: Option<&[Bounds]>,
    ) -> Result<Shape> {
        self.transform_retained_with_budget(shape, retained, window, retained.invocation_budget())
    }

    /// Convert a retained row using its already-spent invocation account.
    ///
    /// A caller that performs bounded preflight before conversion passes the
    /// same account here, so preflight and target construction share one row
    /// allowance. Stable-selection retries retain the established source and
    /// preflight spend while discarding only provisional target work.
    pub(crate) fn transform_retained_with_budget(
        &self,
        shape: &Shape,
        retained: &RetainedShapeSource,
        window: Option<&[Bounds]>,
        budget: ExpansionBudget,
    ) -> Result<Shape> {
        debug_assert_eq!(self.coordinates.source_domain(), retained.domain);
        if self.exactly_representable_identity() && window.is_none() {
            return self
                .coordinates
                .with_request(|coordinates| coordinates.transform_vertices(shape));
        }
        let members = source_members(shape)?;
        let Some(source) = &retained.source else {
            return self.transform_point_members(shape, &members, window);
        };
        self.transform_sources(shape, window, &members, source, budget)
    }
}
