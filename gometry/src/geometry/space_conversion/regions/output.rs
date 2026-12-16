//! Recipient-scoped fields after one whole-value geometric assignment.
//!
//! Pending output holds only admitted XY ports and unresolved field-row indices.
//! Polygon sites share a field row within their original recipient; explicit
//! points and ordered curve visits retain their own original records. All rows
//! resolve together before ordinary Shape construction.

use super::{RegionImage, RegionSource, SpanSample};
use crate::error::Result;
use crate::geometry::ordinates::{NodeOrdinates, RequestRowInput, RootId, RootRequest};
use crate::geometry::sources::SourceCatalog;
use crate::geometry::types::{SurfaceRing, SurfaceSide};
use crate::geometry::{
    CoordSeq, CoordSeqBuilder, CoordinateAxes, ExactRational, GeometryKind, HasM, HasZ, LineSeq,
    MOrdinate, MultiMember, MultiPoint, Point, Polygon, Ring, Shape, TopologyDomain, ZOrdinate,
};
use crate::work::Unmetered;

/// One eligible original request paired with its source-issued execution input.
pub(in crate::geometry::space_conversion) struct FieldSample {
    pub(in crate::geometry::space_conversion) request: RootRequest,
    pub(in crate::geometry::space_conversion) location: Point,
}

impl FieldSample {
    /// An explicitly selected point record supplies its own original input.
    pub(super) fn original_point(catalog: &SourceCatalog, point: usize) -> Result<Self> {
        let root = RootId::try_from(
            catalog
                .edge_count()
                .checked_add(point)
                .ok_or(crate::error::ResourceError::SizeOverflow)?,
        )?;
        let source = catalog.admitted_point_record(point).point;
        Ok(Self {
            request: RootRequest::new_with_work(root, ExactRational::zero(), &mut Unmetered)?,
            location: source,
        })
    }
}

/// Phase-local field lookup borrowing one unchanged source image.
///
/// Generated ports are indexed once after geometry finishes. The borrow keeps
/// this directory from surviving source cuts, optional rollback or replacement.
pub(super) struct FieldSources<'image, C, P = Point> {
    source: &'image C,
    image: &'image RegionImage<P>,
    /// The source span and retained sample for each generated field row.
    generated: Vec<Option<(usize, &'image SpanSample)>>,
    /// Nonrepresentative source records keyed by their actual span and station.
    aliases: std::collections::BTreeMap<(usize, usize), Vec<usize>>,
}

impl<'image, C: RegionSource, P> FieldSources<'image, C, P> {
    /// Index one unchanged image's field sites without copying their samples.
    #[expect(
        clippy::indexing_slicing,
        reason = "sample ports issue field rows in this same image"
    )]
    pub(super) fn new(source: &'image C, image: &'image RegionImage<P>) -> Self {
        let mut generated = vec![None; image.request_rows().len()];
        let mut aliases = std::collections::BTreeMap::<_, Vec<_>>::new();
        let has_aliases = image.has_explicit_stations();
        for (span, span_image) in image.span_images().iter().enumerate() {
            let Some(span_image) = span_image else {
                continue;
            };
            for sample in &span_image.samples {
                let row = image.field_row(sample.port);
                if has_aliases {
                    let id = image.station(sample.port);
                    if id != row {
                        aliases.entry((span, id)).or_default().push(sample.port);
                    }
                }
                if row >= image.live.len() {
                    generated[row] = Some((span, sample));
                }
            }
        }
        Self {
            source,
            image,
            generated,
            aliases,
        }
    }

    /// Independently issued records attached to this routed current span endpoint.
    /// A record's requests and recipient scope must still be checked by the caller.
    pub(super) fn span_endpoint_aliases(&self, span: usize, port: usize) -> &[usize] {
        self.aliases
            .get(&(span, self.image.field_row(port)))
            .map_or(&[], Vec::as_slice)
    }

    /// Each original contributes its own executable input at this current port.
    #[expect(
        clippy::indexing_slicing,
        reason = "the generated directory covers each issued field row"
    )]
    pub(super) fn samples(
        &self,
        port: usize,
        requests: &[RootRequest],
    ) -> Result<Vec<FieldSample>> {
        if requests.is_empty() {
            return Ok(Vec::new());
        }
        let row = self.image.field_row(port);
        let mut samples = Vec::with_capacity(requests.len());
        let collect = |request: &RootRequest, location: Point| {
            samples.push(FieldSample {
                request: request.clone(),
                location,
            });
            Ok(())
        };
        if let Some(&node) = self.image.live.get(row) {
            self.source
                .visit_node_field_sources(node, requests, collect)?;
        } else {
            let (span, sample) = self.generated[row].ok_or_else(|| {
                crate::geometry::GeometryErrorKind::message(
                    "a generated field port has no current source station",
                )
            })?;
            let image = self
                .image
                .span(span)
                .expect("the indexed image is borrowed");
            self.source.visit_span_field_sources(
                span,
                image.sampling,
                &sample.parameter,
                requests,
                collect,
            )?;
        }
        Ok(samples)
    }
}

/// One output row in this publication's field account, not a physical site.
#[derive(Clone, Copy)]
pub(super) struct FieldRowId(usize);

impl FieldRowId {
    /// Read the value resolved for this issued recipient row.
    #[expect(
        clippy::indexing_slicing,
        reason = "resolution publishes one value per field row in the issuing order"
    )]
    const fn resolved(self, values: &[NodeOrdinates]) -> NodeOrdinates {
        values[self.0]
    }
}

/// An admitted coordinate and its independently scoped optional fields.
pub(super) struct Port {
    pub(super) point: Point,
    pub(super) field: Option<FieldRowId>,
}

/// The recipient's active axes and original source samples, before resolution.
struct PendingFieldRow {
    axes: CoordinateAxes,
    samples: Vec<FieldSample>,
}

/// One operation's unresolved rows and reusable physical-site lookup.
pub(super) struct FieldRows {
    rows: Vec<PendingFieldRow>,
    /// Last recipient and its field row at each shared physical site.
    sites: Vec<Option<(usize, FieldRowId)>>,
}

impl FieldRows {
    pub(super) fn new(sites: usize) -> Self {
        Self {
            rows: Vec::new(),
            sites: vec![None; sites],
        }
    }

    fn push_row(
        rows: &mut Vec<PendingFieldRow>,
        axes: CoordinateAxes,
        samples: Vec<FieldSample>,
    ) -> FieldRowId {
        let field = FieldRowId(rows.len());
        rows.push(PendingFieldRow { axes, samples });
        field
    }

    /// Append one occurrence scope. XY-only publication needs no field row.
    pub(super) fn append(
        &mut self,
        axes: CoordinateAxes,
        samples: Vec<FieldSample>,
    ) -> Option<FieldRowId> {
        (axes != CoordinateAxes::XY).then(|| Self::push_row(&mut self.rows, axes, samples))
    }

    /// Consecutive coincident curve records share fields at this visit only.
    pub(super) fn extend(&mut self, field: Option<FieldRowId>, samples: Vec<FieldSample>) {
        if let Some(field) = field {
            #[expect(
                clippy::indexing_slicing,
                reason = "curve visits reuse a field row issued by this same publication"
            )]
            let row = &mut self.rows[field.0];
            row.samples.extend(samples);
        }
    }

    /// Bind a polygon's eligible originals once per physical site and recipient.
    pub(super) fn member_port(
        &mut self,
        member: usize,
        axes: CoordinateAxes,
        point: Point,
        physical: usize,
        originals: Vec<FieldSample>,
        catalog: &SourceCatalog,
    ) -> Port {
        if axes == CoordinateAxes::XY {
            return Port { point, field: None };
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "the physical site comes from the image that sized this lookup"
        )]
        let site = &mut self.sites[physical];
        if let Some((owner, field)) = *site
            && owner == member
        {
            return Port {
                point,
                field: Some(field),
            };
        }
        let samples = originals
            .into_iter()
            .filter(|sample| catalog.source_row(sample.request.root()) == member)
            .collect();
        let field = Self::push_row(&mut self.rows, axes, samples);
        *site = Some((member, field));
        Port {
            point,
            field: Some(field),
        }
    }

    /// End lookup scratch and derive the resolver's requests from original samples.
    pub(super) fn into_rows(self) -> (Vec<RequestRowInput>, Vec<Vec<FieldSample>>) {
        let Self { rows, sites } = self;
        drop(sites);
        rows.into_iter()
            .map(|PendingFieldRow { axes, samples }| {
                let requests = samples
                    .iter()
                    .map(|sample| sample.request.clone())
                    .collect();
                (RequestRowInput { axes, requests }, samples)
            })
            .unzip()
    }
}

/// One connected serialized part; its geometry has already passed admission.
pub(super) enum Part {
    Full,
    Point(Port),
    Line(Vec<Port>),
    Polygon(Vec<Vec<Port>>),
}

impl Part {
    fn axes(&self, axes: CoordinateAxes, values: &[NodeOrdinates]) -> CoordinateAxes {
        match self {
            Self::Full => axes,
            Self::Point(port) => port.axes(axes, values),
            Self::Line(ports) => ports
                .iter()
                .fold(axes, |axes, port| port.axes(axes, values)),
            Self::Polygon(rings) => rings
                .iter()
                .flatten()
                .fold(axes, |axes, port| port.axes(axes, values)),
        }
    }

    fn finish(
        self,
        axes: CoordinateAxes,
        values: &[NodeOrdinates],
        target: TopologyDomain,
    ) -> Result<Shape> {
        Ok(match self {
            Self::Full => Shape::Polygon(Polygon::full()),
            Self::Point(port) => Shape::Point(port.resolve(axes, values)),
            Self::Line(ports) if ports.len() == 1 => Shape::Point(
                ports
                    .into_iter()
                    .next()
                    .expect("one port")
                    .resolve(axes, values),
            ),
            Self::Line(ports) => {
                Shape::LineString(LineSeq::try_new(sequence(ports, axes, values)?)?)
            },
            Self::Polygon(rings) => {
                let mut rings = rings
                    .into_iter()
                    .map(|ports| Ring::try_from_closed(sequence(ports, axes, values)?))
                    .collect::<Result<Vec<_>>>()?;
                let shell = rings.remove(0);
                Shape::Polygon(if matches!(target, TopologyDomain::Cartesian) {
                    Polygon::new(shell, rings)
                } else {
                    Polygon::surface(
                        SurfaceRing::new(shell, SurfaceSide::Left),
                        rings
                            .into_iter()
                            .map(|ring| SurfaceRing::new(ring, SurfaceSide::Left))
                            .collect(),
                    )
                })
            },
        })
    }
}

/// Original leaf layout, independent of shared geometric support.
pub(super) enum Member<'source> {
    Parts {
        kind: GeometryKind,
        axes: CoordinateAxes,
        parts: Vec<Part>,
    },
    Points {
        original: &'source MultiPoint,
        /// One slot per original present point; absent slots were restricted out.
        ports: Vec<Option<Port>>,
    },
}

/// Bind each explicit point's own original record and preserve multipart EMPTYs.
///
/// The supplied image lookup addresses the catalog's point suffix. Geometry is
/// already staged; no coordinate operation or unrelated contributor is consulted.
pub(super) fn point_member<'source>(
    member: &super::super::SourceMember<'source>,
    points: &[usize],
    catalog: &SourceCatalog,
    coordinates: &crate::crs::SpaceCoordinateRequest<'_>,
    mut image: impl FnMut(usize) -> Option<Point>,
    fields: &mut FieldRows,
) -> Result<Member<'source>> {
    let axes = member.axes();
    let mut ports = Vec::with_capacity(points.len());
    for &point in points {
        let Some(mut point_image) = image(point) else {
            ports.push(None);
            continue;
        };
        // A shared native site can have a path on just one side of a
        // projection cut. The explicit point owns its own spelling, not
        // that path's one-sided limit. Retain the same held operation.
        if let Some(cut) = coordinates.shifted_mercator() {
            let sheet = crate::crs::SourceCoordinateSheet::for_sites(coordinates.source_domain());
            let site = sheet.point(catalog.admitted_point_record(point).point.to_xy())?;
            if cut.at_cut(site) {
                point_image = coordinates.map_sample_record(site)?;
            }
        }
        let samples = if axes == CoordinateAxes::XY {
            Vec::new()
        } else {
            vec![FieldSample::original_point(catalog, point)?]
        };
        ports.push(Some(Port {
            point: point_image,
            field: fields.append(axes, samples),
        }));
    }
    Ok(match member {
        super::super::SourceMember::Point(_) => Member::Parts {
            kind: GeometryKind::Point,
            axes,
            parts: ports.pop().flatten().into_iter().map(Part::Point).collect(),
        },
        super::super::SourceMember::Points(original) => Member::Points { original, ports },
        super::super::SourceMember::Line(_) | super::super::SourceMember::Polygon(_) => {
            unreachable!("explicit point preparation has a point recipient")
        },
    })
}

impl Member<'_> {
    pub(super) fn finish(self, values: &[NodeOrdinates], target: TopologyDomain) -> Result<Shape> {
        match self {
            Self::Parts { kind, axes, parts } => {
                let axes = if kind == GeometryKind::LineString {
                    parts
                        .iter()
                        .fold(axes, |axes, part| part.axes(axes, values))
                } else {
                    axes
                };
                let parts = parts
                    .into_iter()
                    .map(|part| {
                        let axes = part.axes(axes, values);
                        part.finish(axes, values, target)
                    })
                    .collect::<Result<Vec<_>>>()?;
                super::super::assemble(parts, kind, axes)
            },
            Self::Points { original, ports } => {
                let axes = ports
                    .iter()
                    .flatten()
                    .fold(original.axes(), |axes, port| port.axes(axes, values));
                let mut members = Vec::with_capacity(original.member_count());
                let mut ports = ports.into_iter();
                for member in original.members() {
                    match member {
                        MultiMember::Empty => members.push(MultiMember::Empty),
                        MultiMember::Value(_) => {
                            if let Some(port) =
                                ports.next().expect("one slot per original present point")
                            {
                                members.push(MultiMember::Value(port.resolve(axes, values)));
                            }
                        },
                    }
                }
                if members.is_empty() {
                    Ok(Shape::Empty(GeometryKind::MultiPoint, axes))
                } else {
                    Ok(Shape::MultiPoint(MultiPoint::try_new(axes, members)?))
                }
            },
        }
    }
}

impl Port {
    fn axes(&self, axes: CoordinateAxes, values: &[NodeOrdinates]) -> CoordinateAxes {
        self.field.map_or(CoordinateAxes::XY, |field| {
            let value = field.resolved(values);
            axes.intersection(CoordinateAxes::new(
                HasZ(value.z_value().is_some()),
                HasM(value.m_value().is_some()),
            ))
        })
    }

    fn resolve(&self, axes: CoordinateAxes, values: &[NodeOrdinates]) -> Point {
        let value = self.field.map(|field| field.resolved(values));
        Point::new_raw_axes(
            self.point.x,
            self.point.y,
            ZOrdinate(
                axes.has_z()
                    .then(|| value.expect("active Z row").z_value().expect("common Z")),
            ),
            MOrdinate(
                axes.has_m()
                    .then(|| value.expect("active M row").m_value().expect("common M")),
            ),
        )
    }
}

fn sequence(ports: Vec<Port>, axes: CoordinateAxes, values: &[NodeOrdinates]) -> Result<CoordSeq> {
    let mut coordinates = CoordSeqBuilder::with_capacity(axes, ports.len());
    for port in ports {
        coordinates.push(port.resolve(axes, values));
    }
    coordinates.finish()
}
