//! Independent native clocks on original Chart/Mercator meridians and parallels.
//!
//! The original issuer owns whole-locus, record and side admission. This object
//! retains the nonlinear forward profile and each source's own native clock;
//! scalar evaluation grants no field, current-bank or rendering admission.

use super::{
    CarrierInterval, CarrierPoint, ContactEvent, ObservedSharedInterval, OriginalGeometryLocation,
    OriginalPointLocations, OriginalRootLocation, PairSide,
};
use crate::crs::{FixedMercatorOrdinates, GeodesicMetric};
use crate::error::Result;
use crate::geometry::graph::CellTopology as _;
use crate::geometry::ordinates::{RootCatalog as _, RootSourceData};
use crate::geometry::segments::interpolation::interpolate_rational_segment;
use crate::geometry::segments::projection::project_rational_segment;
use crate::geometry::space_conversion::regions::RegionSource;
use crate::geometry::{ExactRational, OriginalSource, Point, SourceCurve};

/// Source-law station coordinate, not an equality of the two native parameters.
#[derive(Clone)]
pub(in crate::geometry::space_conversion::regions::coverage) enum MercatorAxis {
    /// Latitude and projected Y use this actual forward numerical profile.
    Meridian(FixedMercatorOrdinates),
    /// Longitude and projected X trace their admitted straight original spans.
    Parallel,
}

impl MercatorAxis {
    /// Borrow the station ordinate of a point in this axis's native model.
    const fn ordinate<'a, T>(&self, [x, y]: &'a [T; 2]) -> &'a T {
        match self {
            Self::Meridian(_) => y,
            Self::Parallel => x,
        }
    }
}

/// One admitted axis between a Chart and a literal projected original.
#[derive(Clone)]
pub(in crate::geometry::space_conversion::regions::coverage) struct MercatorAxisInterval {
    /// Root contributors remain distinct from their common physical native span.
    originals: ObservedSharedInterval,
    /// Immutable native evaluators; no current view or coordinate request is kept.
    sources: [OriginalSource; 2],
    foreign_native: CarrierInterval,
    /// Participant supplying the Chart clock rather than the literal plane.
    chart: PairSide,
    /// Complete source law and its required retained scalar evaluation.
    axis: MercatorAxis,
}

impl MercatorAxisInterval {
    /// Retain issuer-qualified actual native carriers without changing clocks.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn new(
        originals: ObservedSharedInterval,
        sources: [OriginalSource; 2],
        foreign: CarrierInterval,
        chart: PairSide,
        axis: MercatorAxis,
    ) -> Self {
        Self {
            originals,
            sources,
            foreign_native: foreign,
            chart,
            axis,
        }
    }

    /// Original interval namespaces, preserving every independent root occurrence.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn originals(
        &self,
    ) -> &ObservedSharedInterval {
        &self.originals
    }

    /// Genuine original geometry at this side's directed native endpoints.
    fn ends(&self, side: PairSide) -> Result<[[ExactRational; 2]; 2]> {
        let first = self
            .native_occurrences(side)
            .first()
            .expect("the original issuer retains a native interval on both sides");
        let endpoints = first.parameters.each_ref().map(|parameter| {
            geometry(
                side.select(&self.sources),
                &OriginalGeometryLocation::NativeSpan {
                    span: first.span,
                    parameter: parameter.clone(),
                },
            )
        });
        let [first, last] = endpoints;
        Ok([first?, last?])
    }

    /// Nominate a source-law station and locate it through each original owner.
    pub(in crate::geometry::space_conversion::regions::coverage) fn sample(
        &self,
        fraction: &ExactRational,
    ) -> Result<ContactEvent> {
        let chart_point = interpolate_rational_segment(&self.ends(self.chart)?, fraction)?;
        let plane = match self.chart {
            PairSide::Carrier => PairSide::Foreign,
            PairSide::Foreign => PairSide::Carrier,
        };
        let plane_point = match &self.axis {
            MercatorAxis::Meridian(ordinates) => {
                let [[plane_x, _], _] = self.ends(plane)?;
                let [_, latitude] = &chart_point;
                [
                    plane_x,
                    ExactRational::from_f64(ordinates.latitude_to_y(latitude.round()?)?),
                ]
            },
            // The issuer establishes the entire parallel's straight locus.
            // Each actual native/root owner still locates its own parameter.
            MercatorAxis::Parallel => interpolate_rational_segment(&self.ends(plane)?, fraction)?,
        };
        let points = match self.chart {
            PairSide::Carrier => [chart_point, plane_point],
            PairSide::Foreign => [plane_point, chart_point],
        };
        let native = PairSide::ALL.map(|side| {
            let point = side.select(&points);
            self.native_occurrences(side)
                .iter()
                .map(|original| {
                    let [first, last] = &original.parameters;
                    let parameter = if fraction.is_zero() {
                        first.clone()
                    } else if fraction.is_one() {
                        last.clone()
                    } else if side == self.chart {
                        if self.is_parallel() {
                            // The parallel's current straight input bank uses the
                            // represented longitude station, not the meridian's
                            // exactly reconstructed latitude clock.
                            let OriginalSource::Chart(source) = side.select(&self.sources) else {
                                unreachable!("the projected axis retains its Chart side");
                            };
                            let dart = u32::try_from(original.span.wrapping_mul(2))
                                .expect("admitted native source dart");
                            let [x, y] = point;
                            ExactRational::from_f64(
                                source.project_native(
                                    dart,
                                    Point::new_raw_xy(x.round()?, y.round()?),
                                )?,
                            )
                        } else {
                            // The ordinary meridian's native evaluator preserves
                            // this exact affine clock, including clipped limits.
                            first.try_add(&last.try_subtract(first)?.try_product(fraction)?)?
                        }
                    } else {
                        let OriginalSource::Planar(source) = side.select(&self.sources) else {
                            unreachable!("a projected axis retains a Planar peer");
                        };
                        let [a, b] = source.span_nodes(original.span);
                        project_rational_segment(
                            &[source.exact_node(a)?, source.exact_node(b)?],
                            point,
                        )?
                    };
                    Ok(OriginalGeometryLocation::NativeSpan {
                        span: original.span,
                        parameter,
                    })
                })
                .collect::<Result<Vec<_>>>()
        });
        let [carrier, foreign] = native;
        let carrier = carrier?
            .into_iter()
            .map(|address| {
                let OriginalGeometryLocation::NativeSpan { span, parameter } = address else {
                    unreachable!("native interval sampling produces native addresses");
                };
                CarrierPoint { span, parameter }
            })
            .collect();
        let [_, foreign_source] = &self.sources;
        let [_, foreign_point] = &points;
        let roots = self
            .originals
            .foreign
            .iter()
            .map(|original| {
                let [first, last] = &original.parameters;
                let parameter = if fraction.is_zero() {
                    first.clone()
                } else if fraction.is_one() {
                    last.clone()
                } else {
                    let root = foreign_source
                        .catalog()
                        .source_root(original.root)
                        .expect("the admitted foreign root belongs to this original");
                    if let RootSourceData::PlanarEdge(line) = root {
                        project_rational_segment(
                            &line.map(|point| [point.x, point.y].map(ExactRational::from_f64)),
                            foreign_point,
                        )?
                    } else {
                        let curve = SourceCurve::<GeodesicMetric>::from_root(root, None)?;
                        let [x, y] = foreign_point;
                        ExactRational::from_f64(
                            curve
                                .projection_parameter(Point::new_raw_xy(x.round()?, y.round()?))?,
                        )
                    }
                };
                Ok(OriginalRootLocation {
                    root: original.root,
                    parameter,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(ContactEvent {
            carrier,
            carrier_originals: Vec::new(),
            foreign: vec![OriginalPointLocations {
                roots,
                originals: foreign?,
            }],
        })
    }

    /// Recover stationing from the actual native/root geometry clock.
    pub(in crate::geometry::space_conversion::regions::coverage) fn fraction(
        &self,
        side: PairSide,
        interval: usize,
        parameter: &ExactRational,
    ) -> Result<ExactRational> {
        match side {
            PairSide::Carrier => {
                let original = self.originals.carrier(interval);
                self.station_fraction(side, parameter, &original.parameters, || {
                    OriginalGeometryLocation::NativeSpan {
                        span: original.span,
                        parameter: parameter.clone(),
                    }
                })
            },
            PairSide::Foreign => {
                let original = self.originals.foreign_root(interval);
                self.station_fraction(side, parameter, &original.parameters, || {
                    OriginalGeometryLocation::Root {
                        root: original.root,
                        parameter: parameter.clone(),
                    }
                })
            },
        }
    }

    /// Recover either participant's authored native address in the common
    /// Chart clock, without routing it through a numerical Root projection.
    pub(in crate::geometry::space_conversion::regions::coverage) fn native_fraction(
        &self,
        side: PairSide,
        span: usize,
        parameter: &ExactRational,
    ) -> Result<Option<ExactRational>> {
        let Some(binding) = self
            .native_occurrences(side)
            .iter()
            .find(|binding| binding.span == span)
        else {
            return Ok(None);
        };
        self.station_fraction(side, parameter, &binding.parameters, || {
            OriginalGeometryLocation::NativeSpan {
                span,
                parameter: parameter.clone(),
            }
        })
        .map(Some)
    }

    /// The two admitted endpoint parameters have exact stations in either address namespace.
    fn station_fraction(
        &self,
        side: PairSide,
        parameter: &ExactRational,
        limits: &[ExactRational; 2],
        address: impl FnOnce() -> OriginalGeometryLocation,
    ) -> Result<ExactRational> {
        let [first, last] = limits;
        if parameter == first {
            return Ok(ExactRational::zero());
        }
        if parameter == last {
            return Ok(ExactRational::one());
        }
        let address = address();
        if side == self.chart
            && !self.is_parallel()
            && matches!(address, OriginalGeometryLocation::NativeSpan { .. })
        {
            return parameter
                .try_subtract(first)?
                .try_quotient(&last.try_subtract(first)?);
        }
        let point = geometry(side.select(&self.sources), &address)?;
        let [_, y] = &point;
        let (value, ends) = match &self.axis {
            MercatorAxis::Meridian(ordinates) if side != self.chart => (
                ExactRational::from_f64(ordinates.y_to_latitude(y.round()?)?),
                self.ends(self.chart)?,
            ),
            MercatorAxis::Meridian(_) | MercatorAxis::Parallel => {
                (self.axis.ordinate(&point).clone(), self.ends(side)?)
            },
        };
        let [first, last] = ends.each_ref().map(|point| self.axis.ordinate(point));
        value
            .try_subtract(first)?
            .try_quotient(&last.try_subtract(first)?)
    }

    /// Original occurrences in this participant's native span namespace.
    pub(in crate::geometry::space_conversion::regions::coverage) fn native_occurrences(
        &self,
        side: PairSide,
    ) -> &[CarrierInterval] {
        match side {
            PairSide::Carrier => &self.originals.carriers,
            PairSide::Foreign => std::slice::from_ref(&self.foreign_native),
        }
    }

    /// Participant whose admitted Chart inputs use the retained axis law.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn chart_side(
        &self,
    ) -> PairSide {
        self.chart
    }

    /// Whether current Chart inputs need the declared straight-parallel law.
    pub(in crate::geometry::space_conversion::regions::coverage) const fn is_parallel(
        &self,
    ) -> bool {
        matches!(self.axis, MercatorAxis::Parallel)
    }

    /// A retained contact has an actual endpoint on both admitted native carriers.
    ///
    /// Original endpoint aliases use the same source's input-image identities.
    /// Interior Root fractions do not borrow a native clock from this test.
    pub(in crate::geometry::space_conversion::regions::coverage) fn anchors(
        &self,
        contact: &ContactEvent,
    ) -> Result<bool> {
        for (side, source) in PairSide::ALL.into_iter().zip(&self.sources) {
            let native = self.native_occurrences(side);
            let mut found = false;
            for address in contact.original_locations(side) {
                if let OriginalGeometryLocation::NativeSpan { span, parameter } = &address
                    && native.iter().any(|interval| {
                        interval.span == *span && interval.parameters.contains(parameter)
                    })
                {
                    found = true;
                    break;
                }
                for interval in native {
                    for parameter in &interval.parameters {
                        if !parameter.is_zero() && !parameter.is_one() {
                            continue;
                        }
                        let nodes = match source {
                            OriginalSource::Planar(source) => source.span_nodes(interval.span),
                            OriginalSource::Chart(source) => source.span_nodes(interval.span),
                            OriginalSource::Spherical(_) => {
                                unreachable!("projected axes retain Chart/Planar originals")
                            },
                        };
                        let [a, b] = nodes;
                        let node = if parameter.is_one() { b } else { a };
                        if endpoint_alias(source, node, &address)? {
                            found = true;
                            break;
                        }
                    }
                    if found {
                        break;
                    }
                }
                if found {
                    break;
                }
            }
            if !found {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// Genuine endpoint images may have several original carrier/Root names.
fn endpoint_alias(
    source: &OriginalSource,
    node: u32,
    address: &OriginalGeometryLocation,
) -> Result<bool> {
    match source {
        OriginalSource::Planar(source) => endpoint_alias_on(source.as_ref(), node, address),
        OriginalSource::Chart(source) => endpoint_alias_on(source.as_ref(), node, address),
        OriginalSource::Spherical(_) => {
            unreachable!("projected axes retain Chart/Planar originals")
        },
    }
}

/// Test one original drawing's own endpoint namespace without a coordinate inverse.
fn endpoint_alias_on(
    source: &impl RegionSource,
    node: u32,
    address: &OriginalGeometryLocation,
) -> Result<bool> {
    Ok(match address {
        OriginalGeometryLocation::NativeSpan { span, parameter }
            if parameter.is_zero() || parameter.is_one() =>
        {
            let [a, b] = source.span_nodes(*span);
            node == if parameter.is_one() { b } else { a }
        },
        OriginalGeometryLocation::Root { root, parameter }
            if parameter.is_zero() || parameter.is_one() =>
        {
            let [start, end] = source.original_endpoints(node, *root)?;
            if parameter.is_one() { end } else { start }
        },
        OriginalGeometryLocation::NativeSpan { .. }
        | OriginalGeometryLocation::Root { .. }
        | OriginalGeometryLocation::CoordinateCircleWall { .. } => false,
    })
}

fn geometry(
    source: &OriginalSource,
    address: &OriginalGeometryLocation,
) -> Result<[ExactRational; 2]> {
    match source {
        OriginalSource::Planar(source) => source.original_geometry(address),
        OriginalSource::Chart(source) => source.original_geometry(address),
        OriginalSource::Spherical(source) => source.original_geometry(address),
    }
}
