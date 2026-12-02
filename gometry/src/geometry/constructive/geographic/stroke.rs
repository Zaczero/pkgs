//! Selected-surface lineal strips and carried corner/endpoint footprints.
//!
//! Source-normal strips and injective local cap images enter one seeded native
//! drawing. Their shared cross sections are sampled once, and only the selected
//! encoded boundary is published. Geometry refinement and accepted publication
//! spend the same original row account.

use std::collections::BTreeMap;

use super::super::metric_disk::{
    CAP_OBSERVATION_SITES, CapProposalPurpose, DiskAccuracy, DiskPolicy, DiskRadius,
    GeographicTravel, SphericalDiskExtent, propose_geographic_cap,
    realize_metric_disk_from_distance,
};
use super::super::offset::row;
use super::super::winding::region::CapacityRefinement;
use super::clean;
use super::curves::{
    Corner, CurveProgram, CurveSpan, CurveUse, CurveView, InputContours, NormalSide, Planning,
    ProgramUse, chart_local_curve_admitted,
};
use super::region::PatchRole;
use super::source::{Edge, same_position};
use super::style::{JoinBoundary, LocalCurve, cap_boundary, join_boundary};
use crate::crs::{GeodesicMetric, ResolvedMetric};
use crate::error::{ErrorKind, Result};
use crate::geometry::embedding_completion::mapped::{MappedAttempt, MappedSampleRequest};
use crate::geometry::interval::PI_UPPER;
use crate::geometry::sources::SourcePathKind;
use crate::geometry::space::{GeometryModel, ReinterpretationAdmission, Space};
use crate::geometry::topology::{DerivedSphericalDrawing, SelectedSphericalComplex};
use crate::geometry::{
    BufferCapStyle, BufferJoinStyle, BufferSide, Coordinates as _, ExactRational, ExpansionBudget,
    GeometryErrorKind, Orientation, Point, Polygon, Shape, SharedShapeOwners, SourceArcContext,
    TopologyDomain, orientation,
};

/// Distance and carried endpoint/corner controls for geographic lineal strokes.
#[derive(Clone, Copy)]
pub(crate) struct GeographicBufferOptions {
    pub(crate) distance: f64,
    pub(crate) cap: BufferCapStyle,
    pub(crate) join: BufferJoinStyle,
    pub(crate) miter_limit: f64,
    pub(crate) side: BufferSide,
    pub(crate) tolerance: Option<f64>,
}

impl GeographicBufferOptions {
    /// Whether an outside corner can consume original strip contributions.
    pub(super) const fn may_consume_strips(&self) -> bool {
        matches!(self.join, BufferJoinStyle::Miter) && self.miter_limit < 1.0
    }
}

/// Signed normal distance, carried corner style and positional target for offsets.
#[derive(Clone, Copy)]
pub(crate) struct GeographicOffsetOptions {
    pub(crate) distance: f64,
    pub(crate) join: BufferJoinStyle,
    pub(crate) miter_limit: f64,
    pub(crate) tolerance: Option<f64>,
}

mod affine;
mod lines;

pub(super) use affine::buffer as affine_buffer;

/// A spherical footprint observation or an independently supplied source value.
#[derive(Clone, Copy)]
pub(super) enum Binding {
    Boundary {
        span: CurveSpan,
        ring: usize,
    },
    Disk {
        disk: usize,
        ring: usize,
    },
    /// Geometric winding at a site, with a unique comparison-proof identity.
    Proof {
        ring: usize,
        proof: usize,
        value: i64,
    },
    Requested(clean::RequestedInput),
}

impl clean::RequestedBinding for Binding {
    fn requested(self) -> Option<clean::RequestedInput> {
        match self {
            Self::Requested(request) => Some(request),
            Self::Boundary { .. } | Self::Disk { .. } | Self::Proof { .. } => None,
        }
    }
}

/// Three distinct areal boundary sites and their stored closing occurrence.
const MIN_FINITE_AREAL_COORDINATES: usize = 4;

/// Construct original spherical linework on its selected measuring surface.
///
/// Other source families remain with the composing geographic owner. Native
/// validity, strict exclusion witnesses and final coordinate admission are
/// separate from optional positional sampling.
pub(super) fn spherical_buffer(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if options.distance < 0.0 {
        return areal_construction(original, resolved, space, options, budget);
    }
    line_construction(original, resolved, space, options, Goal::Buffer, budget)
}

/// Clean requested source-model normal walks against their whole owning footprint.
///
/// Requested joins share their carried footprint curves and actual normal
/// contacts. Spherical sole-edge cases may retain their direct analytic owner.
pub(crate) fn geographic_clean_offset(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicOffsetOptions,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if options.distance == 0.0 {
        return Ok(None);
    }
    let side = if options.distance.is_sign_negative() {
        NormalSide::Right
    } else {
        NormalSide::Left
    };
    let controls = GeographicBufferOptions {
        distance: options.distance.abs(),
        cap: BufferCapStyle::Round,
        join: options.join,
        miter_limit: options.miter_limit,
        side: BufferSide::Both,
        tolerance: options.tolerance,
    };
    let goal = Goal::Clean {
        side,
        context: *context,
    };
    if matches!(space.model(), GeometryModel::Planar | GeometryModel::Chart) {
        return affine::construct(original, resolved, space, controls, goal, budget);
    }
    line_construction(original, resolved, space, controls, goal, budget)
}

#[derive(Clone, Copy)]
enum Goal<'access, 'metric> {
    Buffer,
    Clean {
        side: NormalSide,
        context: SourceArcContext<'access, 'metric, GeodesicMetric>,
    },
}

enum Publication<'shape, 'access, 'metric> {
    Buffer {
        composition: super::region::FaceComposition,
        minimum_coordinates: usize,
    },
    Clean {
        row: clean::Row<'shape, 'access, 'metric>,
        walks: Vec<Vec<CurveUse>>,
    },
}

impl Publication<'_, '_, '_> {
    /// Original-area/footprint composition retained by this publication phase.
    const fn composition(&self) -> super::region::FaceComposition {
        match self {
            Self::Buffer { composition, .. } => *composition,
            Self::Clean { .. } => super::region::FaceComposition::Footprint,
        }
    }

    /// A Full footprint erases an erosion and hides every requested Clean side.
    fn full_footprint(&self) -> Result<Shape> {
        match self {
            Self::Buffer {
                composition: super::region::FaceComposition::Erode,
                ..
            } => Ok(Shape::empty_polygon()),
            Self::Buffer { .. } => Ok(Shape::Polygon(Polygon::full())),
            Self::Clean { row, .. } => row.empty(),
        }
    }
}

fn line_construction(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    goal: Goal<'_, '_>,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if !matches!(space.model(), GeometryModel::Spherical) || options.distance <= 0.0 {
        return Ok(None);
    }
    let ResolvedMetric::Geodesic(metric) = resolved else {
        return Ok(None);
    };
    let mut paths = Vec::new();
    match row::collect_paths(
        original,
        &mut paths,
        &mut SharedShapeOwners::for_collections(),
    ) {
        Ok(()) => {},
        Err(error)
            if matches!(goal, Goal::Buffer)
                && matches!(
                    error.kind(),
                    ErrorKind::Geometry(GeometryErrorKind::LinealRequired)
                ) =>
        {
            return areal_construction(original, resolved, space, options, budget);
        },
        Err(error) => return Err(error),
    }
    if paths.is_empty() {
        ReinterpretationAdmission::Spherical(metric.frame).row(original.into())?;
        return Ok(Some(match goal {
            Goal::Buffer => Shape::empty_polygon(),
            Goal::Clean { .. } => original.clone(),
        }));
    }
    if matches!(goal, Goal::Clean { .. }) && matches!(paths.as_slice(), [path] if path.len() == 2) {
        return Ok(None);
    }
    let frame = metric.frame;
    let domain = TopologyDomain::Spherical(frame);
    ReinterpretationAdmission::Spherical(frame).row(original.into())?;
    let accuracy = DiskAccuracy::new(options.tolerance, false)?;
    let working = metric.unit_surface();
    let radius = DiskRadius::from_parts(options.distance, 0)?.quotient(metric.geodesic.a)?;
    // For r >= π/2 a minor great-circle arc's neighborhood is the union of
    // its endpoint disks. If p·q_i < cos(r) <= 0 at both endpoints, the
    // positive sine combination defining any interior q has coefficient sum
    // >= 1, so p·q < cos(r) there too. Use the upper π bound for admission;
    // the rounded half-π value alone does not establish that premise.
    let endpoint_disks = metric.spherical_radius().is_some()
        && matches!(goal, Goal::Buffer)
        && matches!(options.cap, BufferCapStyle::Round)
        && matches!(options.join, BufferJoinStyle::Round)
        && matches!(options.side, BufferSide::Both)
        && !radius
            .compare(DiskRadius::from_parts(PI_UPPER * 0.5, 0)?)
            .is_lt();
    let Some(preparation) = lines::prepare(
        &paths,
        &working,
        radius,
        accuracy,
        &options,
        endpoint_disks,
        matches!(goal, Goal::Clean { .. }),
    )?
    else {
        return Ok(None);
    };
    let lines::Preparation::Sources(lines::Sources {
        edges: sources,
        origins,
        poles: pole_pairs,
        tangents,
        paths: path_ranges,
        disks,
    }) = preparation
    else {
        return Ok(Some(Shape::Polygon(Polygon::full())));
    };
    if sources.is_empty()
        && let [disk] = disks.as_slice()
        && paths.len() == 1
        && matches!(goal, Goal::Buffer)
    {
        return realize_metric_disk_from_distance(
            disk.center,
            options.distance,
            resolved,
            space,
            accuracy,
            DiskPolicy::Inscribed,
            budget,
        )
        .map(Some);
    }
    if sources.is_empty()
        && let Goal::Clean { context, .. } = goal
    {
        return clean::Row::new(original, paths, Vec::new(), context)
            .empty()
            .map(Some);
    }
    if sources.is_empty() && disks.is_empty() {
        return Ok(Some(Shape::empty_polygon()));
    }
    if !sources.is_empty() {
        let Some(limit) = crate::crs::normal_radius_lower_bound(&working.geodesic) else {
            return Ok(None);
        };
        if !radius.compare(DiskRadius::from_parts(limit, 0)?).is_lt() {
            return Ok(None);
        }
    }
    let mut program = CurveProgram::<Planning>::new(
        &sources,
        GeographicTravel::new(&working, GeometryModel::Spherical, budget.operation()),
        radius,
        domain,
    );
    let Some(patches) = prepare_footprints(
        &mut program,
        FootprintSources {
            pole_pairs: &pole_pairs,
            tangents: &tangents,
            carriers: None,
            paths: path_ranges.iter().map(|(edges, closed)| PathFootprint {
                edges: edges.clone(),
                closed: *closed,
                cap: options.cap,
            }),
        },
        &options,
        match goal {
            Goal::Buffer => None,
            Goal::Clean { side, .. } => Some(side),
        },
        false,
        |_, _| Ok(false),
    )?
    else {
        return Ok(None);
    };
    let publication = match goal {
        Goal::Buffer => {
            drop(paths);
            Publication::Buffer {
                composition: super::region::FaceComposition::Footprint,
                minimum_coordinates: if sources.len() == 1 && disks.is_empty() {
                    MIN_FINITE_AREAL_COORDINATES
                } else {
                    0
                },
            }
        },
        Goal::Clean { side, context } => {
            let starts: Vec<_> = tangents.iter().map(|directions| directions[0]).collect();
            let normals: Vec<_> = (0..sources.len())
                .map(|source| program.requested_normal(source, side))
                .collect();
            let requested = GeographicOffsetOptions {
                distance: if side == NormalSide::Left {
                    options.distance
                } else {
                    -options.distance
                },
                join: options.join,
                miter_limit: options.miter_limit,
                tolerance: options.tolerance,
            };
            let mut walks: Vec<_> = paths.iter().map(|_| Vec::new()).collect();
            #[expect(
                clippy::indexing_slicing,
                reason = "prepared normal source IDs address the parallel start tangent column"
            )]
            let start_tangent = |source: usize| starts[source];
            for (range, cyclic) in &path_ranges {
                let Some(walk) = super::raw::prepare_walk(
                    &mut program,
                    &normals,
                    start_tangent,
                    range.clone(),
                    *cyclic,
                    side,
                    &requested,
                    accuracy.native_tolerance(radius, radius, metric.geodesic.a)?,
                )?
                else {
                    return Ok(None);
                };
                #[expect(
                    clippy::indexing_slicing,
                    reason = "a nonempty prepared path begins with a source origin naming its original walk owner"
                )]
                let output = &mut walks[origins[range.start].owner];
                *output = walk;
            }
            Publication::Clean {
                row: clean::Row::new(original, paths, origins, context),
                walks,
            }
        },
    };
    drop(path_ranges);
    drop(pole_pairs);
    drop(tangents);
    PreparedFootprint {
        program,
        patches,
        disks,
    }
    .finish(metric, options.distance, accuracy, &publication, budget)
}

/// Path incidences and endpoint data for the program's unchanged source indices.
///
/// Paths partition those indices; each source occurs once, including cyclic seams.
struct FootprintSources<'paths, Paths> {
    pole_pairs: &'paths [[Point; 2]],
    tangents: &'paths [[[f64; 2]; 2]],
    /// Normalized areal carriers, or one actual original line edge per source.
    carriers: Option<&'paths [CarrierUse]>,
    paths: Paths,
}

/// One genuine path's incidence and endpoint style in a shared primitive scene.
struct PathFootprint {
    edges: std::ops::Range<usize>,
    closed: bool,
    cap: BufferCapStyle,
}

/// Positive primitive authority, never an original attribute record.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum CarrierUse {
    /// One actual original line edge in the composing source directory.
    InputEdge(usize),
    /// One connected carrier of normalized polygon-origin support.
    Areal(usize),
}

/// Positive source supplies and the complete strips owned by their carrier.
struct StripChannels<'source> {
    carriers: Option<&'source [CarrierUse]>,
    contributions: BTreeMap<CarrierUse, Vec<(usize, usize)>>,
}

/// Exact geometry sources and distinct occupied contributions targeted by a cut.
struct IncidentStrips {
    sources: Vec<usize>,
    patches: Vec<usize>,
}

impl<'source> StripChannels<'source> {
    const fn new(carriers: Option<&'source [CarrierUse]>) -> Self {
        Self {
            carriers,
            contributions: BTreeMap::new(),
        }
    }

    /// Normalized carrier of an admitted curve source; raw line edges own themselves.
    #[expect(
        clippy::indexing_slicing,
        reason = "primitive sources and original normalized carriers share the admitted edge roster"
    )]
    fn carrier(&self, source: usize) -> CarrierUse {
        self.carriers
            .map_or(CarrierUse::InputEdge(source), |keys| keys[source])
    }

    /// Positive strips already contributed by an incident carrier.
    #[expect(
        clippy::indexing_slicing,
        reason = "every incident source contributed its positive strip before corner construction"
    )]
    fn contributions(&self, carrier: CarrierUse) -> &[(usize, usize)] {
        &self.contributions[&carrier]
    }

    /// Associate one actual positive strip with its normalized source authority.
    fn add_source(
        &mut self,
        source: usize,
        boundary: Vec<CurveUse>,
        poles: [Point; 2],
        patches: &mut Vec<FootprintPatch>,
    ) {
        let key = self.carrier(source);
        let patch = patches.len();
        patches.push(FootprintPatch::normal(boundary, poles));
        self.contributions
            .entry(key)
            .or_default()
            .push((source, patch));
    }

    /// Resolve the two positive primitives joined by this source-directed walk.
    fn incident(&self, incoming: usize, outgoing: usize) -> IncidentStrips {
        let mut keys = [self.carrier(incoming), self.carrier(outgoing)];
        keys.sort_unstable();
        let [first, second] = keys;
        let first_group = self.contributions(first);
        let second_group = if first == second {
            &[]
        } else {
            self.contributions(second)
        };
        let count = first_group.len().wrapping_add(second_group.len());
        let mut sources = Vec::with_capacity(count);
        let mut patches = Vec::with_capacity(count);
        for &(source, patch) in first_group.iter().chain(second_group) {
            sources.push(source);
            patches.push(patch);
        }
        sources.sort_unstable();
        sources.dedup();
        IncidentStrips { sources, patches }
    }
}

/// Compose actual selected original spherical support with its boundary footprint.
fn areal_construction(
    original: &Shape,
    resolved: &ResolvedMetric,
    space: &Space,
    options: GeographicBufferOptions,
    budget: &mut ExpansionBudget,
) -> Result<Option<Shape>> {
    if !matches!(space.model(), GeometryModel::Spherical)
        || !matches!(options.side, BufferSide::Both)
        || options.distance == 0.0
    {
        return Ok(None);
    }
    let ResolvedMetric::Geodesic(metric) = resolved else {
        return Ok(None);
    };
    let frame = metric.frame;
    ReinterpretationAdmission::Spherical(frame).row(original.into())?;
    let accuracy = DiskAccuracy::new(options.tolerance, false)?;
    let erosion = options.distance < 0.0;
    // Every style consumes polygon-only support, excluding independent line and
    // point inputs. Prepare that projection in this same native construction.
    let source =
        SelectedSphericalComplex::build_original_rows(std::slice::from_ref(original), frame)?;
    let region = match super::areal::prepare(&source, erosion)? {
        super::areal::Preparation::Complete(shape) => return Ok(Some(shape)),
        super::areal::Preparation::Native(source) => source,
    };
    let options = GeographicBufferOptions {
        distance: options.distance.abs(),
        ..options
    };
    let working = metric.unit_surface();
    let radius = DiskRadius::from_parts(options.distance, 0)?.quotient(metric.geodesic.a)?;
    if metric.spherical_radius().is_none() && !region.darts.is_empty() {
        let Some(limit) = crate::crs::normal_radius_lower_bound(&working.geodesic) else {
            return Ok(None);
        };
        if !radius.compare(DiskRadius::from_parts(limit, 0)?).is_lt() {
            return Ok(None);
        }
    }
    let composition = if erosion {
        super::region::FaceComposition::Erode
    } else {
        super::region::FaceComposition::Expand
    };
    let endpoint_disks = metric.spherical_radius().is_some()
        && matches!(options.join, BufferJoinStyle::Round)
        && (matches!(options.cap, BufferCapStyle::Round)
            || (region.paths.iter().all(|(_, cyclic)| *cyclic)
                && source
                    .sources()
                    .paths
                    .iter()
                    .filter(|path| matches!(path.kind, SourcePathKind::Line { .. }))
                    .all(|path| {
                        path.coordinates.is_empty()
                            || same_position(
                                frame,
                                path.coordinates.nth_coord(0),
                                path.coordinates
                                    .nth_coord(path.coordinates.len().wrapping_sub(1)),
                            )
                    })))
        && !radius
            .compare(DiskRadius::from_parts(PI_UPPER * 0.5, 0)?)
            .is_lt();
    region.with_sections(&working, |sections| {
        let positive = if erosion {
            None
        } else {
            let Some(preparation) = lines::positive_inputs(
                source.sources(),
                &working,
                radius,
                accuracy,
                &options,
                endpoint_disks,
            )?
            else {
                return Ok(None);
            };
            match preparation {
                lines::Preparation::Full => return Ok(Some(Shape::Polygon(Polygon::full()))),
                lines::Preparation::Sources(lines) => Some(lines),
            }
        };
        let mut edges = Vec::with_capacity(sections.len());
        let mut pole_pairs = Vec::with_capacity(if endpoint_disks { 0 } else { sections.len() });
        let mut tangents = Vec::with_capacity(if endpoint_disks { 0 } else { sections.len() });
        for (&dart, section) in region.darts.iter().zip(sections) {
            let nodes = region.source.span(dart).nodes();
            let points = nodes.map(|node| {
                let ([x, y], _) = region.source.node(node);
                Point::new_raw_xy(x, y)
            });
            let edge = Edge::native(section, frame, points)?;
            if !endpoint_disks {
                let Some(exclusions) = edge.normal_exclusions(&working, radius.scaled(1.0))? else {
                    return Ok(None);
                };
                for (_, lower) in exclusions {
                    if !lower.is_finite()
                        || lower <= 0.0
                        || !radius.compare(DiskRadius::from_parts(lower, 0)?).is_lt()
                    {
                        return Ok(None);
                    }
                }
                pole_pairs.push(exclusions.map(|(point, _)| point));
                tangents.push([
                    edge.tangent_at(&working, &ExactRational::zero(), points[0])?
                        .expect("an actual nonconstant native span has an endpoint tangent"),
                    edge.tangent_at(&working, &ExactRational::one(), points[1])?
                        .expect("an actual nonconstant native span has an endpoint tangent"),
                ]);
            }
            edges.push(edge);
        }
        let native_count = edges.len();
        let mut paths = region.paths.clone();
        let mut disks = Vec::with_capacity(region.points.len());
        if let Some(lines::Sources {
            edges: line_edges,
            poles,
            tangents: directions,
            paths: line_paths,
            disks: point_disks,
            ..
        }) = positive
        {
            edges.extend(line_edges);
            pole_pairs.extend(poles);
            tangents.extend(directions);
            paths.extend(line_paths.into_iter().map(|(range, cyclic)| {
                (
                    range.start.wrapping_add(native_count)..range.end.wrapping_add(native_count),
                    cyclic,
                )
            }));
            disks.extend(point_disks);
        }
        if edges.is_empty() && disks.is_empty() && region.points.is_empty() {
            return Ok(Some(Shape::empty_polygon()));
        }
        if !endpoint_disks && !edges.is_empty() {
            let Some(limit) = crate::crs::normal_radius_lower_bound(&working.geodesic) else {
                return Ok(None);
            };
            if !radius.compare(DiskRadius::from_parts(limit, 0)?).is_lt() {
                return Ok(None);
            }
        }
        let carriers = if endpoint_disks || !options.may_consume_strips() {
            None
        } else {
            let mut uses: Vec<_> = region
                .carrier_classes()?
                .into_iter()
                .map(CarrierUse::Areal)
                .collect();
            uses.extend((native_count..edges.len()).map(CarrierUse::InputEdge));
            Some(uses)
        };
        let mut program = CurveProgram::<Planning>::new(
            &edges,
            GeographicTravel::new(&working, GeometryModel::Spherical, budget.operation()),
            radius,
            TopologyDomain::Spherical(frame),
        );
        let mut patches = if endpoint_disks {
            Vec::new()
        } else {
            let Some(patches) = prepare_footprints(
                &mut program,
                FootprintSources {
                    pole_pairs: &pole_pairs,
                    tangents: &tangents,
                    carriers: carriers.as_deref(),
                    paths: paths.iter().map(|(edges, closed)| PathFootprint {
                        edges: edges.clone(),
                        closed: *closed,
                        cap: if edges.end <= native_count {
                            BufferCapStyle::Round
                        } else {
                            options.cap
                        },
                    }),
                },
                &options,
                None,
                false,
                |incoming, outgoing| {
                    if incoming < native_count && outgoing < native_count {
                        region.continues(incoming, outgoing)
                    } else {
                        Ok(false)
                    }
                },
            )?
            else {
                return Ok(None);
            };
            patches
        };
        drop(pole_pairs);
        drop(tangents);
        drop(carriers);
        for (component, range) in &region.cycles {
            patches.push(FootprintPatch {
                boundary: range.clone().map(|edge| program.original(edge)).collect(),
                excluded: ExcludedSites::Original,
                role: PatchRole::Original {
                    component: *component,
                },
            });
        }
        if endpoint_disks {
            let mut nodes = Vec::with_capacity(region.darts.len().saturating_mul(2));
            for &dart in &region.darts {
                nodes.extend(region.source.span(dart).nodes());
            }
            nodes.sort_unstable();
            nodes.dedup();
            disks.reserve(nodes.len());
            for node in nodes {
                let ([x, y], _) = region.source.node(node);
                disks.push(PendingDisk {
                    center: Point::new_raw_xy(x, y),
                    accuracy,
                });
            }
        }
        disks.extend(
            region
                .points
                .iter()
                .map(|&center| PendingDisk { center, accuracy }),
        );
        PreparedFootprint {
            program,
            patches,
            disks,
        }
        .finish(
            metric,
            options.distance,
            accuracy,
            &Publication::Buffer {
                composition,
                minimum_coordinates: 0,
            },
            budget,
        )
    })
}

/// Prepare shared strips, caps and requested corner curves for source-directed paths.
///
/// `round_vertex_disks` means the caller supplies every two-sided round join
/// as an independent complete disk in the same selected footprint.
fn prepare_footprints(
    program: &mut CurveProgram<'_, '_, Planning>,
    source: FootprintSources<'_, impl IntoIterator<Item = PathFootprint>>,
    options: &GeographicBufferOptions,
    requested_side: Option<NormalSide>,
    round_vertex_disks: bool,
    continuation: impl Fn(usize, usize) -> Result<bool>,
) -> Result<Option<Vec<FootprintPatch>>> {
    let FootprintSources {
        pole_pairs,
        tangents,
        carriers,
        paths,
    } = source;
    let working = program.metric();
    let frame = working.frame;
    let radius = program.radius();
    let endpoint_vectors = |tangent: [f64; 2]| {
        let [east, north] = tangent;
        let right = if matches!(options.side, BufferSide::Left) {
            Point::new_raw_xy(0.0, 0.0)
        } else {
            Point::new_raw_xy(north, -east)
        };
        let left = if matches!(options.side, BufferSide::Right) {
            Point::new_raw_xy(0.0, 0.0)
        } else {
            Point::new_raw_xy(-north, east)
        };
        (right, left)
    };
    let mut patches = Vec::new();
    let mut strips = options
        .may_consume_strips()
        .then(|| StripChannels::new(carriers));
    let mut crosses = Vec::with_capacity(tangents.len());
    debug_assert_eq!(tangents.len(), pole_pairs.len());
    for (edge, ([start_direction, end_direction], &poles)) in
        tangents.iter().zip(pole_pairs).enumerate()
    {
        let start_point = program.source(edge).sample_xy(0.0)?;
        let end_point = program.source(edge).sample_xy(1.0)?;
        let right = if matches!(options.side, BufferSide::Left) {
            program.original(edge)
        } else {
            program.normal(edge, NormalSide::Right)
        };
        let left = if matches!(options.side, BufferSide::Right) {
            program.original(edge)
        } else {
            program.normal(edge, NormalSide::Left)
        };
        let (start_right, start_left) = endpoint_vectors(*start_direction);
        let (end_right, end_left) = endpoint_vectors(*end_direction);
        let end = program.cross_section(
            end_point,
            LocalCurve::Segment {
                start: end_right,
                end: end_left,
            },
            [right, left],
            true,
        );
        let start = program.cross_section(
            start_point,
            LocalCurve::Segment {
                start: start_left,
                end: start_right,
            },
            [left, right],
            false,
        );
        let boundary = vec![right, end, left.reversed(), start];
        if let Some(strips) = &mut strips {
            strips.add_source(edge, boundary, poles, &mut patches);
        } else {
            patches.push(FootprintPatch::normal(boundary, poles));
        }
        let (start_section, end_section) = match options.side {
            BufferSide::Both => {
                let [end_right, end_left] = program.split_use(end);
                let [start_left, start_right] = program.split_use(start);
                (
                    CrossSection::Both {
                        whole: start,
                        right: start_right,
                        left: start_left,
                    },
                    CrossSection::Both {
                        whole: end,
                        right: end_right,
                        left: end_left,
                    },
                )
            },
            BufferSide::Right => (CrossSection::Right(start), CrossSection::Right(end)),
            BufferSide::Left => (CrossSection::Left(start), CrossSection::Left(end)),
        };
        crosses.push(CrossSections {
            start: start_section,
            end: end_section,
        });
    }
    let Some(maximum_local) = local_style_limit(working)? else {
        return Ok(None);
    };
    #[expect(
        clippy::indexing_slicing,
        reason = "prepared path edges address these source-ordered endpoint tangents"
    )]
    let tangent = |edge: usize| tangents[edge];
    #[expect(
        clippy::indexing_slicing,
        reason = "cross sections were created in the same order as the path's source edges"
    )]
    let section = |edge: usize| &crosses[edge];
    #[expect(
        clippy::indexing_slicing,
        reason = "each path edge already carries its admitted pole pair"
    )]
    let poles = |edge: usize| pole_pairs[edge];
    for PathFootprint {
        edges,
        closed: cyclic,
        cap,
    } in paths
    {
        if !cyclic && matches!(options.side, BufferSide::Both) {
            let first = edges.start;
            let last = edges.end.wrapping_sub(1);
            for (edge, parameter, tangent, cross) in [
                (last, 1.0, tangent(last)[1], section(last).end.whole()),
                (
                    first,
                    0.0,
                    tangent(first)[0].map(|value| -value),
                    section(first).start.whole(),
                ),
            ] {
                if let Some(outer) = cap_boundary(tangent, cap) {
                    if !local_domain(&outer, radius, maximum_local)? {
                        return Ok(None);
                    }
                    let center = program.source(edge).sample_xy(parameter)?;
                    let mut ring = program.local_boundary(
                        center,
                        outer,
                        cross.reversed(),
                        cross.reversed(),
                        None,
                    );
                    ring.push(cross.reversed());
                    patches.push(FootprintPatch::normal(ring, poles(edge)));
                }
            }
        }
        let count = edges.len().saturating_sub(usize::from(!cyclic));
        for local in 0..count {
            let incoming = edges.start.wrapping_add(local);
            let outgoing = if incoming.wrapping_add(1) == edges.end {
                edges.start
            } else {
                incoming.wrapping_add(1)
            };
            let center = program.source(outgoing).sample_xy(0.0)?;
            let before = program
                .source(incoming)
                .tangent_at(working, &ExactRational::one(), center)?
                .expect("an incoming directed source has a corner tangent");
            let after = tangent(outgoing)[0];
            let turn = orientation(
                Point::new_raw_xy(0.0, 0.0),
                Point::new_raw_xy(before[0], before[1]),
                Point::new_raw_xy(after[0], after[1]),
            );
            let reversal = matches!(turn, Orientation::Collinear)
                && before[0] * after[0] + before[1] * after[1] < 0.0;
            let left_turn = matches!(turn, Orientation::CounterClockwise);
            let right_turn = matches!(turn, Orientation::Clockwise);
            if !left_turn && !right_turn && !reversal {
                continue;
            }
            let continues = !matches!(options.join, BufferJoinStyle::Round)
                && continuation(incoming, outgoing)?;
            // Native conditioning/contact subdivisions are not styled source
            // corners. Their tiny representation seam closes on the metric
            // round envelope; a small miter limit must not consume a smooth
            // original carrier at an artificial station.
            let join = if continues {
                BufferJoinStyle::Round
            } else {
                options.join
            };
            if reversal && !matches!(join, BufferJoinStyle::Round) {
                continue;
            }
            let (before, after, entry, exit) =
                if right_turn || (reversal && matches!(options.side, BufferSide::Left)) {
                    let (Some(entry), Some(exit)) = (
                        section(outgoing).start.side(NormalSide::Left),
                        section(incoming).end.side(NormalSide::Left),
                    ) else {
                        continue;
                    };
                    (
                        after.map(|value| -value),
                        before.map(|value| -value),
                        entry.reversed(),
                        exit.reversed(),
                    )
                } else {
                    let (Some(entry), Some(exit)) = (
                        section(incoming).end.side(NormalSide::Right),
                        section(outgoing).start.side(NormalSide::Right),
                    ) else {
                        continue;
                    };
                    (before, after, entry.reversed(), exit.reversed())
                };
            let (outer, clip) = match join_boundary(before, after, join, options.miter_limit)? {
                JoinBoundary::Positive(boundary) => (boundary, None),
                JoinBoundary::Consumed { boundary, line } => (boundary, Some(line)),
            };
            if round_vertex_disks {
                let mut admitted = true;
                for &curve in &outer {
                    if !chart_local_curve_admitted(program.travel(), center, curve, radius)? {
                        admitted = false;
                        break;
                    }
                }
                if !admitted {
                    // The full disk still supplies this positive neighborhood;
                    // a requested pole-facing sector needs its own port owner.
                    continue;
                }
            }
            if !local_domain(&outer, radius, maximum_local)? {
                return Ok(None);
            }
            let mut ring = vec![entry];
            let corner = match requested_side {
                Some(side)
                    if clip.is_none()
                        && !reversal
                        && ((right_turn && side == NormalSide::Left)
                            || (left_turn && side == NormalSide::Right)) =>
                {
                    Some(Corner {
                        sources: [incoming, outgoing],
                        side,
                        reversed: right_turn,
                    })
                },
                Some(_) | None => None,
            };
            ring.extend(program.local_boundary(center, outer, entry, exit, corner));
            ring.push(exit);
            let corner = patches.len();
            patches.push(FootprintPatch::normal(ring, poles(incoming)));
            if let Some(line) = clip {
                let IncidentStrips {
                    sources,
                    patches: mut targets,
                } = strips
                    .as_ref()
                    .expect("a consuming miter prepares its contribution channels")
                    .incident(incoming, outgoing);
                let Some(boundary) = program.clip_boundary(
                    center,
                    line,
                    radius.product(options.miter_limit)?,
                    Corner {
                        sources: [incoming, outgoing],
                        side: if right_turn {
                            NormalSide::Left
                        } else {
                            NormalSide::Right
                        },
                        reversed: right_turn,
                    },
                    &sources,
                )?
                else {
                    return Ok(None);
                };
                let excluded = frame
                    .canonical_computed_point(center)
                    .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
                targets.push(corner);
                patches.push(FootprintPatch {
                    boundary,
                    excluded: ExcludedSites::Corner(excluded),
                    role: PatchRole::Clip { targets },
                });
            }
        }
    }
    Ok(Some(patches))
}

/// One prepared primitive scene and the single native refinement/publication owner.
struct PreparedFootprint<'source, 'metric> {
    program: CurveProgram<'source, 'metric, Planning>,
    patches: Vec<FootprintPatch>,
    disks: Vec<PendingDisk>,
}

impl PreparedFootprint<'_, '_> {
    fn finish(
        self,
        metric: &GeodesicMetric,
        distance: f64,
        accuracy: DiskAccuracy,
        publication: &Publication<'_, '_, '_>,
        budget: &mut ExpansionBudget,
    ) -> Result<Option<Shape>> {
        let Self {
            program,
            patches,
            mut disks,
        } = self;
        let mut program = program.finish(ProgramUse::Footprint)?;
        let radius = program.radius();
        let frame = metric.frame;
        let Some(maximum_local) = local_style_limit(program.metric())? else {
            return Ok(None);
        };
        let target = accuracy.native_tolerance(radius, radius, metric.geodesic.a)?;
        let disk_radius =
            DiskRadius::from_ratio(distance, metric.geodesic.a, DiskPolicy::Inscribed)?;
        if !disks.is_empty()
            && metric.spherical_radius().is_none()
            && !disk_radius.compare(maximum_local).is_lt()
        {
            return Ok(None);
        }
        let (disk_role, spherical_cap) = match disks
            .first()
            .filter(|_| metric.spherical_radius().is_some())
        {
            None => (PatchRole::Support, None),
            Some(disk) => match SphericalDiskExtent::new(
                disk.center,
                disk_radius,
                frame,
                GeometryModel::Spherical,
                DiskPolicy::Inscribed,
                Some((distance, metric.geodesic.a)),
            )? {
                SphericalDiskExtent::Full => {
                    return publication.full_footprint().map(Some);
                },
                SphericalDiskExtent::Cap { radius, .. } => {
                    (PatchRole::Support, Some((radius, false)))
                },
                SphericalDiskExtent::Complement { radius, .. } => {
                    (PatchRole::ComplementSupport, Some((radius, true)))
                },
            },
        };
        let (composition, publication_floor) = match publication {
            Publication::Buffer {
                composition,
                minimum_coordinates,
            } => (*composition, *minimum_coordinates),
            Publication::Clean { .. } => (super::region::FaceComposition::Footprint, 0),
        };
        let disk_minimum = disks.len().saturating_mul(CAP_OBSERVATION_SITES);
        let roles: Vec<_> = patches
            .iter()
            .map(|patch| patch.role.clone())
            .chain(std::iter::repeat_n(disk_role, disks.len()))
            .collect();
        let mut refinement =
            CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
        loop {
            let capacity = budget
                .proposal_capacity(program.minimum_sites())
                .reserve(refinement.held().min(budget.remaining()))?;
            let proposal = program.propose(target, capacity)?;
            let mut observed = proposal.observed_sites();
            let InputContours {
                arcs,
                rings: mut ranges,
            } = proposal.contours(
                patches.iter().map(|patch| patch.boundary.as_slice()),
                CurveView::Original,
            );
            let requested = match publication {
                Publication::Buffer { .. } => None,
                Publication::Clean { walks, .. } => {
                    Some(proposal.contours(walks.iter().map(Vec::as_slice), CurveView::Requested))
                },
            };
            drop(proposal);
            let mut inputs = Vec::with_capacity(
                arcs.len()
                    .saturating_add(
                        patches
                            .iter()
                            .map(|patch| patch.excluded.points().len())
                            .sum::<usize>(),
                    )
                    .saturating_add(
                        disks
                            .len()
                            .saturating_mul(CAP_OBSERVATION_SITES.wrapping_add(3)),
                    ),
            );
            let mut arcs = arcs.into_iter();
            for (ring, range) in ranges.iter().enumerate() {
                for _ in range.clone() {
                    let (points, span) = arcs
                        .next()
                        .expect("ring ranges partition the input proxies");
                    inputs.push((points, Binding::Boundary { span, ring }));
                }
            }
            debug_assert_eq!(arcs.len(), 0);
            let mut proofs = 0_usize;
            for (ring, patch) in patches.iter().enumerate() {
                for point in patch.excluded.points() {
                    inputs.push(([*point; 2], Binding::Proof {
                        ring,
                        proof: proofs,
                        value: 0,
                    }));
                    proofs = proofs.wrapping_add(1);
                }
            }
            let mut optional = observed.saturating_sub(program.minimum_sites());
            for (disk, pending) in disks.iter().enumerate() {
                // The disk owner alone selects cap/complement. For a large disk
                // its excluded antipodal center verifies positive winding inside the
                // enclosing small cap; the complement role selects its zero side.
                let (center, cap_radius, complement) =
                    if let Some((radius, complement)) = spherical_cap {
                        let center = if complement {
                            super::super::metric_disk::antipodal_site(pending.center, frame)?
                        } else {
                            pending.center
                        };
                        (center, radius, complement)
                    } else {
                        // Ellipsoidal travel has no spherical period or complement
                        // rule. This proper cap was admitted in the shared local
                        // direct domain before any proposal.
                        (pending.center, disk_radius, false)
                    };
                let (excluded, policy) = if complement {
                    (center, DiskPolicy::Enclosing)
                } else {
                    let source = frame
                        .to_geodesic_point(center)
                        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
                    let excluded = frame
                        .point_from_geodesic(Point::new_raw_xy(source.x + 180.0, -source.y))
                        .map_err(|error| crate::crs::CrsError::invalid(error.to_string()))?;
                    (excluded, DiskPolicy::Inscribed)
                };
                let proposal = propose_geographic_cap(
                    center,
                    cap_radius,
                    radius,
                    maximum_local,
                    metric,
                    GeometryModel::Spherical,
                    pending.accuracy,
                    policy,
                    CapProposalPurpose::Comparison {
                        held: refinement.held().saturating_add(optional),
                    },
                    budget,
                )?;
                let coordinates = proposal.boundary();
                let open_count = coordinates.len().wrapping_sub(1);
                let observations = proposal.observations.max(CAP_OBSERVATION_SITES);
                observed = observed.saturating_add(observations);
                optional =
                    optional.saturating_add(observations.saturating_sub(CAP_OBSERVATION_SITES));
                let ring = ranges.len();
                let begin = inputs.len();
                for index in 0..open_count {
                    inputs.push((
                        [
                            coordinates.nth_coord(index),
                            coordinates.nth_coord(index.wrapping_add(1)),
                        ],
                        Binding::Disk { disk, ring },
                    ));
                }
                ranges.push(begin..inputs.len());
                for (point, value) in
                    std::iter::once((excluded, i64::from(complement))).chain(proposal.pole_values())
                {
                    inputs.push(([point; 2], Binding::Proof {
                        ring,
                        proof: proofs,
                        value,
                    }));
                    proofs = proofs.wrapping_add(1);
                }
            }
            if let Some(requested) = requested {
                clean::append_requested(
                    &mut inputs,
                    requested,
                    TopologyDomain::Spherical(frame),
                    |points, request| (points, Binding::Requested(request)),
                );
            }
            let bindings: Vec<_> = inputs.iter().map(|(_, binding)| *binding).collect();
            #[expect(
                clippy::indexing_slicing,
                reason = "the derived drawing returns requests for the input edges that issued these bindings"
            )]
            let binding_at = |edge: usize| bindings[edge];
            let drawing = match DerivedSphericalDrawing::build(frame, inputs, &ranges)? {
                MappedAttempt::Admitted(drawing) => drawing,
                MappedAttempt::Refine(requests) => {
                    let mut changed = false;
                    let mut refine_disks = vec![false; disks.len()];
                    for request in requests {
                        match request {
                            MappedSampleRequest::Curve { edge, .. } => match binding_at(edge) {
                                Binding::Boundary { span, .. }
                                | Binding::Requested(clean::RequestedInput::Arc { span, .. }) => {
                                    changed |= program.split_encoding(span);
                                },
                                Binding::Disk { disk, .. } => {
                                    mark_disk_for_refinement(&mut refine_disks, disk);
                                },
                                Binding::Proof { .. }
                                | Binding::Requested(clean::RequestedInput::Point { .. }) => {},
                            },
                            MappedSampleRequest::Vertex(_) => {
                                changed |= budget.with_reserved(publication_floor, |work| {
                                    let mut changed = false;
                                    for binding in &bindings {
                                        if let Binding::Boundary { span, .. }
                                        | Binding::Requested(clean::RequestedInput::Arc {
                                            span,
                                            ..
                                        }) = binding
                                        {
                                            changed |= program.refine_geometry(*span, work)?;
                                        }
                                    }
                                    Ok(changed)
                                })?;
                                refine_disks.fill(true);
                            },
                        }
                    }
                    for (disk, refine) in disks.iter_mut().zip(refine_disks) {
                        if refine {
                            changed |= disk.refine(distance);
                        }
                    }
                    if !changed {
                        return Err(unrepresentable(budget.operation()));
                    }
                    refinement = CapacityRefinement::new(
                        program.minimum_sites().saturating_add(disk_minimum),
                    );
                    continue;
                },
            };
            let validity: Vec<_> = drawing.ring_validity().collect();
            let invalid = validity.iter().any(|valid| !valid);
            if !invalid
                && let Some(faces) = super::region::patch_faces(
                    &drawing,
                    &roles,
                    proofs,
                    composition,
                    |binding| match binding {
                        Binding::Boundary { ring, .. } | Binding::Disk { ring, .. } => Some(*ring),
                        Binding::Proof { .. } | Binding::Requested(_) => None,
                    },
                    |binding| match binding {
                        Binding::Boundary { .. } | Binding::Disk { .. } | Binding::Requested(_) => {
                            None
                        },
                        Binding::Proof { ring, proof, value } => Some((*ring, *proof, *value)),
                    },
                )
                && (faces.iter().any(|&selected| selected)
                    || matches!(composition, super::region::FaceComposition::Erode))
            {
                match publication {
                    Publication::Buffer { .. } => {
                        let selected = super::region::select(&drawing, faces);
                        if !selected.is_empty()
                            || matches!(composition, super::region::FaceComposition::Erode)
                        {
                            let count = selected.coordinate_count();
                            if count > budget.remaining()
                                && refinement.coarsen(observed, count, budget)
                            {
                                continue;
                            }
                            return selected.publish(budget).map(Some);
                        }
                    },
                    Publication::Clean { row, .. } => {
                        let selected = row.select(&drawing, &faces, &bindings)?;
                        let count = selected.coordinate_count();
                        if count > budget.remaining() && refinement.coarsen(observed, count, budget)
                        {
                            continue;
                        }
                        return row.publish(selected, &program, budget).map(Some);
                    },
                }
            }
            // An unchanged encoded loop is not a source-curve plateau. Retain
            // its original intervals and advance the same finite row account;
            // later interior observations can reveal a previously hidden turn.
            let mut refine_disks = vec![false; disks.len()];
            let mut changed = budget.with_reserved(publication_floor, |work| {
                let mut changed = false;
                debug_assert_eq!(validity.len(), ranges.len());
                for (range, &valid) in ranges.iter().zip(&validity) {
                    if invalid && valid {
                        continue;
                    }
                    #[expect(
                        clippy::indexing_slicing,
                        reason = "ring ranges were issued while appending these input bindings"
                    )]
                    let ring_bindings = &bindings[range.clone()];
                    for binding in ring_bindings {
                        match *binding {
                            Binding::Boundary { span, .. } => {
                                changed |= program.refine_geometry(span, work)?;
                            },
                            Binding::Disk { disk, .. } => {
                                mark_disk_for_refinement(&mut refine_disks, disk);
                            },
                            Binding::Proof { .. } | Binding::Requested(_) => {},
                        }
                    }
                }
                Ok(changed)
            })?;
            for (disk, refine) in disks.iter_mut().zip(refine_disks) {
                if refine {
                    changed |= disk.refine(distance);
                }
            }
            if !changed {
                return Err(unrepresentable(budget.operation()));
            }
            refinement =
                CapacityRefinement::new(program.minimum_sites().saturating_add(disk_minimum));
        }
    }
}

/// Schedule the admitted disk named by a current footprint source binding.
#[expect(
    clippy::indexing_slicing,
    reason = "disk bindings address the disk column used to create the current drawing"
)]
const fn mark_disk_for_refinement(refine: &mut [bool], disk: usize) {
    refine[disk] = true;
}

/// One source-bound comparison ring with its primitive role and exclusion proof.
struct FootprintPatch {
    boundary: Vec<CurveUse>,
    excluded: ExcludedSites,
    role: PatchRole,
}

impl FootprintPatch {
    const fn normal(boundary: Vec<CurveUse>, poles: [Point; 2]) -> Self {
        Self {
            boundary,
            excluded: ExcludedSites::NormalPoles(poles),
            role: PatchRole::Support,
        }
    }
}

/// The fixed exterior witnesses owed by one admitted comparison primitive.
enum ExcludedSites {
    NormalPoles([Point; 2]),
    Corner(Point),
    /// Native selected original cycles carry their own side and no patch proof.
    Original,
}

impl ExcludedSites {
    const fn points(&self) -> &[Point] {
        match self {
            Self::NormalPoles(points) => points,
            Self::Corner(point) => std::slice::from_ref(point),
            Self::Original => &[],
        }
    }
}

/// One original constant path's shared disk request, never an original ring.
struct PendingDisk {
    center: Point,
    accuracy: DiskAccuracy,
}

impl PendingDisk {
    /// Ask the same metric-disk producer for a finer original-circle observation.
    fn refine(&mut self, distance: f64) -> bool {
        let previous = match self.accuracy {
            DiskAccuracy::Buffer => distance * (1.0 - (std::f64::consts::PI / 32.0).cos()),
            DiskAccuracy::Absolute(value) => value,
            DiskAccuracy::Circle => unreachable!("buffer requests never select Circle quality"),
        };
        let Some(next) = super::super::metric_disk::finer_target(previous, distance) else {
            return false;
        };
        // A positive binary64 target strictly decreases to zero. Retrying its
        // producer is not generated output; actual samples, retained source
        // knots and final publication keep their own accounting.
        self.accuracy = DiskAccuracy::Absolute(next);
        true
    }
}

/// Source-directed strip cross sections and their shared right/left halves.
struct CrossSections {
    start: CrossSection,
    end: CrossSection,
}

/// Only sides actually present in the source strip issue a half-section use.
#[derive(Clone, Copy)]
enum CrossSection {
    Both {
        whole: CurveUse,
        right: CurveUse,
        left: CurveUse,
    },
    Right(CurveUse),
    Left(CurveUse),
}

impl CrossSection {
    const fn whole(self) -> CurveUse {
        match self {
            Self::Both { whole, .. } | Self::Right(whole) | Self::Left(whole) => whole,
        }
    }

    const fn side(self, side: NormalSide) -> Option<CurveUse> {
        match (self, side) {
            (Self::Both { right, .. } | Self::Right(right), NormalSide::Right) => Some(right),
            (Self::Both { left, .. } | Self::Left(left), NormalSide::Left) => Some(left),
            (Self::Right(_), NormalSide::Left) | (Self::Left(_), NormalSide::Right) => None,
        }
    }
}

/// Univalent carried-style domain on the same selected unit measuring surface.
fn local_style_limit(metric: &GeodesicMetric) -> Result<Option<DiskRadius>> {
    let limit = if metric.spherical_radius().is_some() {
        Some(std::f64::consts::PI)
    } else {
        crate::crs::normal_radius_lower_bound(&metric.geodesic)
    };
    limit
        .map(|limit| DiskRadius::from_parts(limit, 0))
        .transpose()
}

fn local_domain(curves: &[LocalCurve], radius: DiskRadius, limit: DiskRadius) -> Result<bool> {
    for &curve in curves {
        if !curve.maximum_travel(radius)?.compare(limit).is_lt() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn unrepresentable(operation: &'static str) -> crate::error::Error {
    GeometryErrorKind::unrepresentable_output(operation)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_refinement_strictly_decreases_until_its_numerical_floor() {
        let mut disk = PendingDisk {
            center: Point::new_raw_xy(0.0, 0.0),
            accuracy: DiskAccuracy::Absolute(1.0),
        };
        let mut previous = 1.0;
        while disk.refine(1.0) {
            let DiskAccuracy::Absolute(target) = disk.accuracy else {
                panic!("refinement retains an explicit target");
            };
            assert!(target >= 0.0);
            assert!(target < previous);
            previous = target;
        }
        assert_eq!(previous, 0.0);
        assert!(!disk.refine(1.0));
    }
}
