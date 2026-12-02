//! Source locations on the unchanged canonical spherical complex.
//!
//! A geometric cell and its carrier coordinate own correspondence. Original
//! field inverses remain separate, and cannot turn a span interior into a node.

use super::{
    GeometryErrorKind, Point, Result, RootId, RootRequest, SelectedSphericalSupport, SourceCatalog,
    SphericalCells, SphericalSourceSpan, SphericalWalkField, SphericalWalkVisit,
};
use crate::geometry::numerics::product::ExactSign;
use crate::geometry::ordinates::SourceParameterUncertainty;
use crate::geometry::{ExactDyadic, ExactRational};

/// External construction and its original catalog travel together.
#[derive(Clone, Copy)]
pub(super) struct SourceScope<'a> {
    cells: &'a SphericalCells,
}

impl<'a> SourceScope<'a> {
    pub(super) const fn from_support(support: &SelectedSphericalSupport<'a>) -> Self {
        Self {
            cells: support.cells,
        }
    }

    pub(super) const fn sources(self) -> &'a SourceCatalog {
        &self.cells.sources
    }

    pub(super) const fn node(self, node: u32) -> SphericalSourceLocation<'a> {
        SphericalSourceLocation::Node(SphericalSourceNode { scope: self, node })
    }
}

/// A location whose native identity and contributors belong to one construction.
#[derive(Clone)]
pub(crate) enum SphericalSourceLocation<'a> {
    /// An actual owned native node, not a rounded parameter or sampled position.
    Node(SphericalSourceNode<'a>),
    /// A constructed point strictly inside one canonical native span.
    SpanInterior(SphericalSourceInterior<'a>),
}

/// Same-owner node identity and original catalog.
#[derive(Clone, Copy)]
pub(crate) struct SphericalSourceNode<'a> {
    scope: SourceScope<'a>,
    node: u32,
}

/// An exact normalized-linear carrier coordinate, not an angular field inverse.
#[derive(Clone)]
pub(crate) struct SphericalSourceInterior<'a> {
    span: SphericalSourceSpan<'a>,
    coordinate: ExactRational,
}

impl SphericalSourceNode<'_> {
    /// Canonical node ID, scoped to the retained construction.
    pub(crate) const fn id(self) -> u32 {
        self.node
    }
}

impl<'a> SphericalSourceInterior<'a> {
    /// Native span and its original contributor labels.
    pub(crate) const fn span(&self) -> SphericalSourceSpan<'a> {
        self.span
    }

    /// Coordinate on this span's normalized-linear carrier. It remains strictly
    /// interior even when narrowing it to binary64 would return zero or one.
    pub(crate) const fn coordinate(&self) -> &ExactRational {
        &self.coordinate
    }
}

impl<'a> SphericalSourceLocation<'a> {
    fn projected_request(&self, root: RootId, interval: [f64; 2]) -> Result<RootRequest> {
        let sources = self.sources();
        let (_, path) = sources
            .original_edge_path(root.index())
            .expect("a carrier field request retains an original edge");
        let direction = std::cell::OnceCell::new();
        let parameter = super::super::emission::projected_field_parameter(
            sources.spherical_frame(),
            path.edge_points(root.index()),
            interval,
            || direction.get_or_try_init(|| self.field_direction()),
        )?;
        RootRequest::projected_with_work(
            root,
            parameter,
            SourceParameterUncertainty::Unqualified,
            &mut crate::work::Unmetered,
        )
    }

    /// Original source catalog retained by this location's construction.
    pub(in crate::geometry) const fn sources(&self) -> &'a SourceCatalog {
        match self {
            Self::Node(node) => &node.scope.cells.sources,
            Self::SpanInterior(interior) => &interior.span.cells.sources,
        }
    }

    /// Actual node identity only. An interior coordinate never changes variant
    /// because a numerical inverse or its emitted coordinates reach an endpoint.
    pub(crate) const fn node(&self) -> Option<u32> {
        match self {
            Self::Node(node) => Some(node.node),
            Self::SpanInterior(_) => None,
        }
    }

    /// Render the retained source cell without narrowing its geometric identity.
    /// Exact-carrier sampling is supplied by the shared native-interval owner.
    pub(crate) fn point_xy(&self) -> Result<Point> {
        match self {
            Self::Node(node) => {
                let ([x, y], _) = node.scope.cells.node(node.node);
                Ok(Point::new_raw_xy(x, y))
            },
            Self::SpanInterior(interior) => interior
                .span
                .sample_interval_xy([&interior.coordinate, &interior.coordinate], 0.5),
        }
    }

    /// Retain homogeneous carrier weights before numerical field inversion.
    ///
    /// Neither weights nor components narrow through emitted XY. This direction
    /// supplies an unqualified inverse, never a new source-incidence proof.
    pub(super) fn field_direction(&self) -> Result<[ExactDyadic; 3]> {
        match self {
            Self::Node(node) => Ok(node
                .scope
                .cells
                .node(node.node)
                .1
                .map(ExactDyadic::from_f64)),
            Self::SpanInterior(interior) => {
                let (end, denominator) = interior.coordinate.components();
                let start = denominator.try_subtract_ref(end)?;
                let [[ax, ay, az], [bx, by, bz]] = interior
                    .span
                    .nodes()
                    .map(|node| interior.span.cells.node(node).1);
                let component = |a, b| {
                    ExactDyadic::from_f64(a)
                        .try_product(&start)?
                        .try_add(ExactDyadic::from_f64(b).try_product(end)?)
                };
                Ok([component(ax, bx)?, component(ay, by)?, component(az, bz)?])
            },
        }
    }

    /// Map one owned occurrence to its original recipient's field request.
    ///
    /// Original input/conditioning controls can retain a known parameter.
    /// Every other transfer stays Unqualified, including estimates of zero or
    /// one. Neither emitted XY nor a different recipient's fields participate.
    pub(in crate::geometry) fn field_request(
        &self,
        visit: &SphericalWalkVisit,
    ) -> Result<RootRequest> {
        use crate::work::Unmetered;
        match visit.field {
            SphericalWalkField::Known(parameter) => RootRequest::new_with_work(
                visit.root,
                ExactRational::from_f64(parameter),
                &mut Unmetered,
            ),
            SphericalWalkField::Projected(interval) => self.projected_request(visit.root, interval),
        }
    }
}

impl<'a> SphericalSourceSpan<'a> {
    /// Lend an actual endpoint primitive of this unchanged canonical span.
    pub(in crate::geometry) fn endpoint_location(
        &self,
        node: u32,
    ) -> Result<SphericalSourceLocation<'a>> {
        if !self.nodes().contains(&node) {
            return Err(GeometryErrorKind::message(
                "native endpoint does not belong to its source span",
            ));
        }
        Ok(SourceScope { cells: self.cells }.node(node))
    }

    /// Construct a strict interior from positive endpoint weights.
    ///
    /// The composing query supplies weights in `endpoints` order. This assigns
    /// a coordinate on the existing native carrier; it does not qualify an
    /// inverse on an original field root or establish incidence of a sampled ray.
    pub(in crate::geometry) fn interior_location(
        &self,
        endpoints: [u32; 2],
        weights: &[crate::geometry::ExactDyadic; 2],
    ) -> Result<SphericalSourceLocation<'a>> {
        let nodes = self.nodes();
        let forward = if endpoints == nodes {
            true
        } else if endpoints == [nodes[1], nodes[0]] {
            false
        } else {
            return Err(GeometryErrorKind::message(
                "normal attainment endpoints do not belong to its canonical source span",
            ));
        };
        let [start, end] = weights;
        if start.sign() != ExactSign::Positive || end.sign() != ExactSign::Positive {
            return Err(GeometryErrorKind::message(
                "native span interior requires positive endpoint weights",
            ));
        }
        let numerator = if forward { end } else { start };
        let mut coordinate =
            ExactRational::new(numerator.clone(), start.clone().try_add(end.clone())?)?;
        debug_assert!(!coordinate.is_zero() && !coordinate.is_one());
        let mut span = *self;
        if span.dart & 1 != 0 {
            span.dart ^= 1;
            coordinate = ExactRational::one().try_subtract(&coordinate)?;
        }
        Ok(SphericalSourceLocation::SpanInterior(
            SphericalSourceInterior { span, coordinate },
        ))
    }
}

impl<'a> SelectedSphericalSupport<'a> {
    /// Lend an actual selected point primitive with its unchanged source scope.
    pub(in crate::geometry) const fn source_point_node(
        &self,
        node: u32,
    ) -> SphericalSourceLocation<'a> {
        SourceScope { cells: self.cells }.node(node)
    }
}

/// Same-owner feature lookup for an indexed native input-incidence result.
pub(crate) struct SphericalLocationIndex<'a> {
    scope: SourceScope<'a>,
    spans: crate::collections::HashMap<[u32; 2], SphericalSourceSpan<'a>>,
}

impl<'a> SelectedSphericalSupport<'a> {
    /// Prepare endpoint-identity lookup once; the native query still owns
    /// incidence and its sparse candidate search.
    pub(in crate::geometry) fn source_location_index(&self) -> Result<SphericalLocationIndex<'a>> {
        let mut spans = crate::collections::try_hash_map()?;
        for mut span in self.spans() {
            span.dart &= !1;
            let mut nodes = span.nodes();
            nodes.sort_unstable();
            spans.insert(nodes, span);
        }
        Ok(SphericalLocationIndex {
            scope: SourceScope { cells: self.cells },
            spans,
        })
    }
}

impl<'a> SphericalLocationIndex<'a> {
    /// Retain an actual native query feature for an admitted input point.
    /// This constructor is not used for metric samples or witness rays.
    pub(in crate::geometry) fn admitted_location(
        &self,
        feature: gometry_spherical_sys::SelectedContactFeature,
        point: Point,
    ) -> Result<Option<SphericalSourceLocation<'a>>> {
        use gometry_spherical_sys::SelectedContactFeature;
        match feature {
            SelectedContactFeature::Interior => Ok(None),
            SelectedContactFeature::Node(node) => Ok(Some(self.scope.node(node))),
            SelectedContactFeature::Edge(mut nodes) => {
                nodes.sort_unstable();
                let span = self
                    .spans
                    .get(&nodes)
                    .expect("native query edge belongs to this source");
                let [a, b] = span
                    .nodes()
                    .map(|node| self.scope.cells.node(node).1.map(ExactDyadic::from_f64));
                let point = self.scope.cells.site_ray(point)?.map(ExactDyadic::from_f64);
                let normal = ExactDyadic::cross3(&a, &b)?;
                let end = ExactDyadic::cross3(&a, &point)?;
                let start = ExactDyadic::cross3(&point, &b)?;
                let ((_, end), start) = normal
                    .iter()
                    .zip(end)
                    .zip(start)
                    .max_by(|((a, _), _), ((b, _), _)| a.cmp_magnitude(b))
                    .expect("native source carriers have three coordinates");
                let coordinate = ExactRational::new(end.clone(), start.try_add(end)?)?;
                if coordinate.try_cmp(&ExactRational::zero())?.is_le()
                    || coordinate.try_cmp(&ExactRational::one())?.is_ge()
                {
                    return Err(GeometryErrorKind::message(
                        "native input query returned an edge interior for an owned endpoint",
                    ));
                }
                Ok(Some(SphericalSourceLocation::SpanInterior(
                    SphericalSourceInterior {
                        span: *span,
                        coordinate,
                    },
                )))
            },
        }
    }
}
