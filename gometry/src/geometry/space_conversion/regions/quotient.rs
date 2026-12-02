//! Prescribed longitude and pole identifications of a source fundamental sheet.
//!
//! The window owner supplies aligned seam intervals and all bounded source
//! faces. Sewing identifies only declared fibers: original bounded faces retain
//! their identities, while the window's artificial exterior is removed or split
//! into two unselected caps. Source successors sew each face directly; no mapped
//! coordinate, new fan sort, source noder or target membership chooses topology.

use std::collections::BTreeMap;

use super::sewing::{SewnCells, SourceSide, SourceSpan};
use super::window::WindowSource;
use super::{PublicationCause, RegionSource};
use crate::collections::csr::{CsrBuilder, CsrRows};
use crate::error::{ResourceError, Result};
use crate::geometry::graph::support::PolygonFaces;
use crate::geometry::graph::{
    CellSelection, CellTopology, SelectedLayout, selected_layout, try_forward_dart,
};
use crate::geometry::ordinates::{
    RequestRowInput, RootCatalog as _, RootId, RootRequest, SourceParameterUncertainty,
};
use crate::geometry::segments::ordering::try_sort_by;
use crate::geometry::source_curve::parameter_interval;
use crate::geometry::sources::{OriginalScope, SourceCatalog};
use crate::geometry::topology::ExactChartPoint;
use crate::geometry::{
    Bounds, CoordinateAxes, ExactRational, GeometryErrorKind, Point, SourceCurve,
};
use crate::work::Unmetered;

/// Meaning of the two horizontal boundary fibers.
#[derive(Clone, Copy)]
pub(super) enum SheetEnds {
    /// The complete geographic latitude range: each horizontal side is a pole.
    Poles,
    /// A bounded interior latitude band: each side bounds an unselected cap.
    Caps,
}

/// Source identity of one site before prescribed fibers are identified.
#[derive(Clone, Copy)]
enum Origin {
    Native(u32),
    Span { dart: u32, parameter: f64, slot: u8 },
}

/// A conditioned interval of one unchanged source-sheet span.
struct Piece {
    nodes: [u32; 2],
    dart: u32,
    interval: [f64; 2],
}

/// One contributing sheet piece, oriented along the requested quotient dart.
struct SheetUse<'a> {
    piece: &'a Piece,
    reversed: bool,
}

impl SheetUse<'_> {
    /// Convert a local fraction in either direction between quotient and piece.
    fn orient_fraction(&self, parameter: f64) -> f64 {
        if self.reversed {
            1.0 - parameter
        } else {
            parameter
        }
    }
}

/// Source-image cells, separate from the immutable original source authority.
pub(in crate::geometry::space_conversion) struct QuotientSource<C> {
    source: WindowSource<C>,
    pieces: Vec<Piece>,
    cells: SewnCells,
    /// Source-boundary span roles; incidence itself belongs to the sewing owner.
    guards: Vec<bool>,
    /// Original-sheet sites grouped by their prescribed physical image.
    origins: CsrRows<Origin>,
    selection: CellSelection,
}

fn failure(detail: &'static str) -> crate::error::Error {
    GeometryErrorKind::message(detail)
}

fn interpolate([a, b]: [&ExactChartPoint; 2], fraction: f64) -> Result<ExactChartPoint> {
    let fraction = ExactRational::from_f64(fraction);
    let axis = |a: &ExactRational, b: &ExactRational| {
        a.try_add(&b.try_subtract(a)?.try_product(&fraction)?)
    };
    Ok(ExactChartPoint {
        x: axis(&a.x, &b.x)?,
        y: axis(&a.y, &b.y)?,
    })
}

impl<C: RegionSource> QuotientSource<C> {
    /// Bounded source-window face behind a quotient face, excluding added caps.
    ///
    /// Sewing removes the artificial window exterior and preserves its bounded
    /// face order. Original ancestry remains with the window instead of being
    /// cached here in a second face namespace.
    fn window_face(&self, face: u32) -> Option<u32> {
        ((face as usize) < self.source.face_count().wrapping_sub(1)).then(|| face.wrapping_add(1))
    }

    /// Sew one aligned source sheet after conditioning its straight carriers.
    ///
    /// `step` bounds source-coordinate travel in both axes. It prevents an
    /// entire turn or pole-to-pole carrier from disappearing merely because its
    /// endpoint fibers agree. Only the declared rectangular boundary is sewn.
    pub(super) fn build(
        source: WindowSource<C>,
        bounds: Bounds,
        step: [f64; 2],
        ends: SheetEnds,
    ) -> Result<Self> {
        debug_assert!(step.into_iter().all(|step| step.is_finite() && step > 0.0));
        let limits = [bounds.minx(), bounds.miny(), bounds.maxx(), bounds.maxy()]
            .map(ExactRational::from_f64);
        let mut points = (0..source.node_count())
            .map(|node| source.exact_site(node as u32).clone())
            .collect::<Vec<_>>();
        let mut origins = (0..source.node_count())
            .map(|node| Origin::Native(node as u32))
            .collect::<Vec<_>>();
        let mut pieces = Vec::with_capacity(source.span_count());
        let mut ranges = Vec::with_capacity(source.span_count());
        for span in 0..source.span_count() {
            let dart = try_forward_dart(span)?;
            let nodes = source.span_nodes(span);
            let [a, b] = nodes.map(|node| source.exact_site(node));
            let collapsed_pole = matches!(ends, SheetEnds::Poles)
                && a.y == b.y
                && (a.y == limits[1] || a.y == limits[3]);
            let travel = if collapsed_pole {
                1.0
            } else {
                [
                    b.x.try_subtract(&a.x)?.round()?.abs() / step[0],
                    b.y.try_subtract(&a.y)?.round()?.abs() / step[1],
                ]
                .into_iter()
                .fold(1.0_f64, f64::max)
                .ceil()
            };
            // One fundamental sheet needs at most four quarter-turn pieces in
            // ordinary geographic coordinates. Structural counts remain checked.
            let count = (travel as usize)
                .checked_next_power_of_two()
                .ok_or(ResourceError::SizeOverflow)?;
            let last_dart = pieces
                .len()
                .checked_add(count)
                .and_then(|count| count.checked_mul(2))
                .and_then(|count| count.checked_sub(1))
                .ok_or(ResourceError::SizeOverflow)?;
            u32::try_from(last_dart).map_err(|_| ResourceError::SizeOverflow)?;
            let first = pieces.len();
            let mut previous = nodes[0];
            for part in 1..=count {
                let fraction = part as f64 / count as f64;
                let node = if part == count {
                    nodes[1]
                } else {
                    let node =
                        u32::try_from(points.len()).map_err(|_| ResourceError::SizeOverflow)?;
                    points.push(interpolate([a, b], fraction)?);
                    origins.push(Origin::Span {
                        dart,
                        parameter: fraction,
                        slot: (part & 3) as u8,
                    });
                    node
                };
                pieces.push(Piece {
                    nodes: [previous, node],
                    dart,
                    interval: [part.wrapping_sub(1) as f64 / count as f64, fraction],
                });
                previous = node;
            }
            ranges.push(first..pieces.len());
        }
        // Fiber keys borrow exact coordinates; sewing need not clone rational payloads
        // to distinguish the ordering key from the original sheet spelling.
        let keys = points
            .iter()
            .map(|point| {
                let pole = matches!(ends, SheetEnds::Poles)
                    && (point.y == limits[1] || point.y == limits[3]);
                let x = if pole || point.x == limits[2] {
                    &limits[0]
                } else {
                    &point.x
                };
                [x, &point.y]
            })
            .collect::<Vec<_>>();
        #[expect(
            clippy::indexing_slicing,
            reason = "the ordering enumerates this exact fiber key column"
        )]
        let key_at = |ordinal: usize| keys[ordinal];
        let mut order = (0..points.len()).collect::<Vec<_>>();
        try_sort_by(&mut order, |&a, &b| {
            let [ax, ay] = key_at(a);
            let [bx, by] = key_at(b);
            Ok(ax.try_cmp(bx)?.then(ay.try_cmp(by)?).then(a.cmp(&b)))
        })?;
        let mut images = vec![0_u32; points.len()];
        let mut grouped = CsrBuilder::<_, usize>::with_capacity(origins.len(), 0);
        for (image, group) in order.chunk_by(|&a, &b| key_at(a) == key_at(b)).enumerate() {
            let image = u32::try_from(image).map_err(|_| ResourceError::SizeOverflow)?;
            #[expect(
                clippy::indexing_slicing,
                reason = "group ordinals index the parallel image and original spelling columns"
            )]
            let assign = |&old: &usize| {
                images[old] = image;
                origins[old]
            };
            grouped.push_row(group.iter().map(assign))?;
        }
        drop(keys);
        drop(order);
        let node_count = grouped.row_count();
        let grouped = grouped.finish_rows()?;
        let face_count = source.face_count().wrapping_sub(1);
        let caps = match ends {
            SheetEnds::Poles => 0,
            SheetEnds::Caps => 2,
        };
        let source_selection = source.selection();
        #[expect(
            clippy::indexing_slicing,
            reason = "the window always supplies its artificial exterior before the bounded faces"
        )]
        let mut faces = source_selection.faces[1..].to_vec();
        faces.extend(std::iter::repeat_n(false, caps));
        #[expect(
            clippy::indexing_slicing,
            reason = "conditioned pieces index the sheet's original and inserted sites"
        )]
        let endpoints = |piece: &Piece| piece.nodes.map(|node| &points[node as usize]);
        let seam = |a: &ExactChartPoint, b: &ExactChartPoint| {
            a.x == b.x && (a.x == limits[0] || a.x == limits[2])
        };
        let boundary = |piece: &Piece| {
            let [a, b] = endpoints(piece);
            seam(a, b) || a.y == b.y && (a.y == limits[1] || a.y == limits[3])
        };
        let mut seam_spans = BTreeMap::<[u32; 2], u32>::new();
        let mut input_spans = Vec::with_capacity(pieces.len());
        let mut identifications = Vec::new();
        let mut node_selected = vec![false; node_count];
        for (&image, &origin) in images.iter().zip(&origins) {
            if let Origin::Native(node) = origin {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "fiber grouping issued the selected node image"
                )]
                let selected = &mut node_selected[image as usize];
                *selected |= source_selection.node_selected(node as usize);
            }
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "pieces' original and inserted sites all have a quotient image"
        )]
        let native_image = |node: u32| images[node as usize];
        for (index, piece) in pieces.iter().enumerate() {
            let old_faces = [
                source.left_face(piece.dart),
                source.left_face(piece.dart ^ 1),
            ];
            let mapped_nodes @ [start, end] = piece.nodes.map(native_image);
            let collapsed = start == end;
            if collapsed {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "the collapsed piece's image is in the quotient node census"
                )]
                let selected = &mut node_selected[start as usize];
                *selected |= source_selection.span_selected((piece.dart / 2) as usize)
                    || old_faces
                        .into_iter()
                        .any(|face| source_selection.face_selected(face as usize));
            }
            let [a, b] = endpoints(piece);
            let on_seam = seam(a, b);
            let mut sides = [SourceSide::Omitted; 2];
            for (side, face) in sides.iter_mut().zip(old_faces) {
                *side = if collapsed {
                    SourceSide::Omitted
                } else if face != 0 {
                    SourceSide::Native(face.wrapping_sub(1))
                } else {
                    if on_seam {
                        continue;
                    }
                    if !matches!(ends, SheetEnds::Caps) || a.y != b.y {
                        return Err(failure(
                            "a nonseam source exterior survived the prescribed pole quotient",
                        ));
                    }
                    let cap = if a.y == limits[1] {
                        0
                    } else if a.y == limits[3] {
                        1
                    } else {
                        return Err(failure("a source exterior has no declared image cap"));
                    };
                    SourceSide::Cap(
                        u32::try_from(face_count.wrapping_add(cap))
                            .map_err(|_| ResourceError::SizeOverflow)?,
                    )
                };
            }
            if on_seam && !collapsed {
                let exterior = old_faces
                    .iter()
                    .position(|&face| face == 0)
                    .expect("each prescribed sheet edge has its artificial exterior side");
                let dart = (index as u32).wrapping_mul(2) ^ exterior as u32;
                let mut key = mapped_nodes;
                key.sort_unstable();
                if let Some(previous) = seam_spans.insert(key, dart) {
                    identifications.push([previous, dart]);
                }
            }
            input_spans.push(SourceSpan {
                nodes: piece.nodes,
                sides,
                collapsed,
            });
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "noded sheet uses name pieces in this admitted census"
        )]
        let piece_at = |ordinal: usize| &pieces[ordinal];
        #[expect(
            clippy::indexing_slicing,
            reason = "one conditioned piece range belongs to each source span"
        )]
        let piece_range = |dart: u32| &ranges[(dart / 2) as usize];
        let cells = SewnCells::build(
            &images,
            &input_spans,
            &identifications,
            face_count.wrapping_add(caps),
            |dart| {
                let piece = (dart / 2) as usize;
                let reverse = dart & 1;
                let original = piece_at(piece).dart;
                let range = piece_range(original);
                if reverse == 0 && piece.wrapping_add(1) < range.end {
                    dart.wrapping_add(2)
                } else if reverse != 0 && piece > range.start {
                    dart.wrapping_sub(2)
                } else {
                    let old_next = source.successor(original ^ reverse);
                    let range = piece_range(old_next);
                    let piece = if old_next & 1 == 0 {
                        range.start
                    } else {
                        range.end.wrapping_sub(1)
                    };
                    (piece as u32).wrapping_mul(2) ^ (old_next & 1)
                }
            },
            source.isolated_hosts().map(|(node, face)| {
                (
                    node,
                    if face == 0 {
                        SourceSide::Omitted
                    } else {
                        SourceSide::Native(face.wrapping_sub(1))
                    },
                )
            }),
        )?;
        let mut span_selected = Vec::with_capacity(cells.span_count());
        let mut guards = Vec::with_capacity(cells.span_count());
        for (_, uses) in cells.span_incidence() {
            span_selected.push(uses.iter().any(|item| {
                source_selection.span_selected((piece_at(item.span).dart / 2) as usize)
            }));
            guards.push(uses.iter().any(|item| boundary(piece_at(item.span))));
        }
        drop(input_spans);
        drop(identifications);
        drop(seam_spans);
        Ok(Self {
            source,
            pieces,
            cells,
            guards,
            origins: grouped,
            selection: CellSelection {
                faces,
                spans: span_selected,
                nodes: node_selected,
            },
        })
    }

    pub(super) fn selected_layout(&self) -> SelectedLayout {
        selected_layout(self, &self.selection)
    }

    /// The complete prescribed sheet-boundary component, retained for reference.
    #[expect(
        clippy::indexing_slicing,
        reason = "each sewn span owns its boundary guard entry"
    )]
    pub(super) fn is_guard(&self, dart: u32) -> bool {
        self.guards[(dart / 2) as usize]
    }

    pub(super) fn is_boundary(&self, dart: u32) -> bool {
        let [left, right] = self.cells.span_faces((dart / 2) as usize);
        self.selection.face_selected(left as usize) != self.selection.face_selected(right as usize)
    }

    /// Every original-sheet spelling retained at an admitted quotient node.
    fn origins(&self, node: u32) -> &[Origin] {
        self.origins.row(node as usize)
    }

    fn origin_point(&self, origin: Origin) -> Result<Point> {
        match origin {
            Origin::Native(node) => self.source.source_site(node),
            Origin::Span {
                dart, parameter, ..
            } => self.source.sample_native(dart, parameter),
        }
    }

    fn origin_requests(&self, origin: Origin, axes: CoordinateAxes) -> Result<RequestRowInput> {
        let Origin::Span { dart, .. } = origin else {
            let Origin::Native(node) = origin else {
                unreachable!()
            };
            return Ok(self
                .source
                .request_nodes(&[node], axes)?
                .pop()
                .expect("one source-origin row"));
        };
        let point = self.origin_point(origin)?;
        let mut requests = Vec::new();
        for (root, interval) in super::coalesced_intervals(self.source.source_intervals(dart)?) {
            let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                self.source
                    .source_catalog()
                    .source_root(root)
                    .expect("original image root"),
                None,
            )?;
            requests.push(RootRequest::projected_with_work(
                root,
                ExactRational::from_f64(
                    curve
                        .projection_parameter(point)?
                        .clamp(interval[0], interval[1]),
                ),
                SourceParameterUncertainty::Unqualified,
                &mut Unmetered,
            )?);
        }
        Ok(RequestRowInput { axes, requests })
    }

    /// Every piece sewn into this dart, in stable source-sheet order.
    #[expect(
        clippy::indexing_slicing,
        reason = "the sewn cells were built from this piece bank and retain its exact source ordinals"
    )]
    fn sheet_uses(&self, dart: u32) -> impl Iterator<Item = SheetUse<'_>> + '_ {
        self.cells
            .span_uses((dart / 2) as usize)
            .iter()
            .map(move |item| SheetUse {
                piece: &self.pieces[item.span],
                reversed: item.reversed ^ (dart & 1 != 0),
            })
    }

    /// Source piece used by scalar sampling, projection and bounded estimates.
    /// The remaining banks still contribute independent original support.
    fn scalar_piece(&self, dart: u32) -> SheetUse<'_> {
        self.sheet_uses(dart)
            .next()
            .expect("each sewn span has a contributing sheet piece")
    }

    /// Enclose the same ordered scalar composition used by one actual sheet piece.
    fn piece_coordinate_cover(
        &self,
        SheetUse { piece, reversed }: SheetUse<'_>,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        use crate::geometry::interval::Interval;

        let mut fraction = parameter_interval(parameters)?;
        if reversed {
            fraction = Interval::exact(1.0).sub(fraction);
        }
        let range = Interval::exact(piece.interval[0])
            .mul(Interval::exact(1.0).sub(fraction))
            .add(Interval::exact(piece.interval[1]).mul(fraction));
        let lower = ExactRational::from_f64(range.lower());
        let upper = ExactRational::from_f64(range.upper());
        self.source.source_exact_interval_coordinate_cover(
            piece.dart,
            super::SpanSampling::Native,
            [&lower, &upper],
        )
    }
}

impl<C: RegionSource> RegionSource for QuotientSource<C> {
    fn geometry_selection(&self) -> Result<CellSelection> {
        Ok(CellSelection {
            faces: self.selection.faces.clone(),
            spans: self.selection.spans.clone(),
            nodes: self.selection.nodes.clone(),
        })
    }
    fn source_parameter_resolution(
        &self,
        dart: u32,
        sampling: super::SpanSampling,
    ) -> super::source_placement::SourceParameterResolution {
        match sampling {
            // This owner explicitly calls the scalar parent sampler after its
            // native convex parameter composition. Its Cartesian catalogue
            // does not make that input clock exact.
            super::SpanSampling::Native | super::SpanSampling::Guard => {
                super::source_placement::SourceParameterResolution::NativeScalar
            },
            super::SpanSampling::Original(_) => self
                .source
                .source_parameter_resolution(self.scalar_piece(dart).piece.dart, sampling),
        }
    }
    fn native_span_coordinate_cover(&self, dart: u32) -> Result<Option<Bounds>> {
        // Whole-source bank demand retains every prescribed sheet input,
        // independently of the representative selected by scalar evaluation.
        let parameters = [ExactRational::zero(), ExactRational::one()];
        let mut cover: Option<Bounds> = None;
        for sheet in self.sheet_uses(dart) {
            let Some(bounds) = self.piece_coordinate_cover(sheet, parameters.each_ref())? else {
                return Ok(None);
            };
            if let Some(cover) = &mut cover {
                cover.include_bounds(bounds);
            } else {
                cover = Some(bounds);
            }
        }
        Ok(cover)
    }
    fn source_exact_interval_coordinate_cover(
        &self,
        dart: u32,
        sampling: super::SpanSampling,
        parameters: [&ExactRational; 2],
    ) -> Result<Option<Bounds>> {
        if let super::SpanSampling::Original(root) = sampling {
            let Some(root) = self.source_catalog().source_root(root) else {
                return Ok(None);
            };
            let Some(covers) = SourceCurve::<crate::crs::GeodesicMetric>::from_root(root, None)?
                .coordinate_bounds(parameters)?
            else {
                return Ok(None);
            };
            return Ok(covers.into_iter().reduce(|mut first, last| {
                first.include_bounds(last);
                first
            }));
        }
        // Native/Guard scalar evaluation, projection and grid inputs all choose
        // this SAME piece. Other sewn banks retain their whole-source cover,
        // original intervals and independent field uses; they are not uncertainty
        // of this one evaluator. Genuine Event inputs are included separately by
        // source_interval_coordinate_cover.
        self.piece_coordinate_cover(self.scalar_piece(dart), parameters)
    }
    fn native_grid_curve(
        &self,
        dart: u32,
    ) -> Result<Option<super::source_placement::grid::SourceGridCurve>> {
        // The actual quotient sampler selects this input piece, independently of
        // a sewn node's representative source spelling.
        let SheetUse { piece, reversed } = self.scalar_piece(dart);
        let mut interval = piece.interval;
        if reversed {
            interval.reverse();
        }
        Ok(Some(
            super::source_placement::grid::SourceGridCurve::Literal([
                self.source
                    .sample_native_fraction(piece.dart, &ExactRational::from_f64(interval[0]))?,
                self.source
                    .sample_native_fraction(piece.dart, &ExactRational::from_f64(interval[1]))?,
            ]),
        ))
    }
    fn original_native_rays(&self, span: usize) -> Option<[[f64; 3]; 2]> {
        self.source.original_native_rays(span)
    }
    fn original_native_face(&self, face: u32) -> Option<u32> {
        self.window_face(face)
            .and_then(|parent| self.source.original_native_face(parent))
    }

    fn visit_node_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        node: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for origin in self.origins(node) {
            match *origin {
                Origin::Native(original) => {
                    self.source
                        .visit_node_original_carriers(original, &mut visit)?;
                },
                Origin::Span { dart, .. } => {
                    self.source.visit_original_carriers(dart, &mut visit)?;
                },
            }
        }
        Ok(())
    }

    fn original_geometry(
        &self,
        address: &super::source_location::OriginalGeometryLocation,
    ) -> Result<[ExactRational; 2]> {
        self.source.original_geometry(address)
    }

    fn visit_original_carriers<Visitor: FnMut(usize) -> Result<()>>(
        &self,
        dart: u32,
        mut visit: Visitor,
    ) -> Result<()> {
        for SheetUse { piece, .. } in self.sheet_uses(dart) {
            self.source
                .visit_original_carriers(piece.dart, &mut visit)?;
        }
        Ok(())
    }

    fn row_selection(&self, row: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Feature(row))
    }
    fn polygon_faces(&self) -> Option<PolygonFaces<'_>> {
        Some(
            self.source.polygon_faces()?.project(
                (0..self.face_count())
                    .map(|face| self.window_face(face as u32))
                    .collect::<Vec<_>>(),
            ),
        )
    }
    fn polygon_selection(&self, polygon: usize) -> Result<CellSelection> {
        self.scoped_cells(OriginalScope::Polygon(polygon))
    }
    fn source_catalog(&self) -> &SourceCatalog {
        self.source.source_catalog()
    }
    fn restricts_original_support(&self) -> bool {
        self.source.restricts_original_support()
    }
    fn proof_only_span(&self, dart: u32) -> bool {
        let span = (dart / 2) as usize;
        if !self.is_guard(dart) {
            return false;
        }
        let [left, right] = self
            .cells
            .span_faces(span)
            .map(|face| self.selection.face_selected(face as usize));
        left == right && (left || !self.selection.span_selected(span))
    }
    fn source_site(&self, node: u32) -> Result<Point> {
        let &origin = self
            .origins(node)
            .first()
            .expect("each quotient node has an original sheet site");
        self.origin_point(origin)
    }
    fn sample_native(&self, dart: u32, parameter: f64) -> Result<Point> {
        let sheet = self.scalar_piece(dart);
        let [first, last] = sheet.piece.interval;
        self.source.sample_native(
            sheet.piece.dart,
            crate::geometry::interpolate_f64(first, last, sheet.orient_fraction(parameter)),
        )
    }
    fn project_native(&self, dart: u32, point: Point) -> Result<f64> {
        let sheet = self.scalar_piece(dart);
        let [first, last] = sheet.piece.interval;
        let parameter = ((self.source.project_native(sheet.piece.dart, point)? - first)
            / (last - first))
            .clamp(0.0, 1.0);
        Ok(sheet.orient_fraction(parameter))
    }
    fn source_intervals(&self, dart: u32) -> Result<Vec<(RootId, [f64; 2])>> {
        let mut intervals = Vec::new();
        for SheetUse { piece, .. } in self.sheet_uses(dart) {
            let [a, b] = piece
                .interval
                .map(|parameter| self.source.sample_native(piece.dart, parameter));
            let [a, b] = [a?, b?];
            for (root, interval) in self.source.source_intervals(piece.dart)? {
                let curve = SourceCurve::<crate::crs::GeodesicMetric>::from_root(
                    self.source
                        .source_catalog()
                        .source_root(root)
                        .expect("original image-span root"),
                    None,
                )?;
                let from = curve
                    .projection_parameter(a)?
                    .clamp(interval[0], interval[1]);
                let to = curve
                    .projection_parameter(b)?
                    .clamp(interval[0], interval[1]);
                intervals.push((root, [from.min(to), from.max(to)]));
            }
        }
        Ok(super::coalesced_intervals(intervals))
    }
    fn request_nodes(&self, nodes: &[u32], axes: CoordinateAxes) -> Result<Vec<RequestRowInput>> {
        nodes
            .iter()
            .map(|&node| {
                let mut requests = Vec::new();
                for &origin in self.origins(node) {
                    requests.extend(self.origin_requests(origin, axes)?.requests);
                }
                requests.sort_unstable_by_key(RootRequest::root);
                Ok(RequestRowInput { axes, requests })
            })
            .collect()
    }
    fn original_endpoints(&self, node: u32, root: RootId) -> Result<[bool; 2]> {
        let mut endpoints = [false; 2];
        for &origin in self.origins(node) {
            if let Origin::Native(node) = origin {
                let old = self.source.original_endpoints(node, root)?;
                endpoints[0] |= old[0];
                endpoints[1] |= old[1];
            }
        }
        Ok(endpoints)
    }
    fn native_publication_causes(
        &self,
        node: u32,
        _roots: &[RootRequest],
    ) -> Result<Vec<PublicationCause>> {
        let mut causes = Vec::new();
        for &origin in self.origins(node) {
            let row = self.origin_requests(origin, CoordinateAxes::XY)?;
            match origin {
                Origin::Native(old) => {
                    causes.extend(self.source.native_publication_causes(old, &row.requests)?);
                },
                Origin::Span { slot, .. } => causes.extend(row.requests.iter().map(|request| {
                    PublicationCause::LongitudeConditioning {
                        root: request.root(),
                        slot,
                    }
                })),
            }
        }
        Ok(causes)
    }
}

impl<C: RegionSource> QuotientSource<C> {
    /// Project original membership through the same prescribed quotient fibers.
    fn scoped_cells(&self, scope: OriginalScope) -> Result<CellSelection> {
        let source = self.source.scoped_selection(scope)?;
        let faces = (0..self.face_count())
            .map(|face| {
                self.window_face(face as u32)
                    .is_some_and(|parent| source.face_selected(parent as usize))
            })
            .collect();
        let spans = (0..self.span_count())
            .map(|span| {
                let dart = (span as u32).wrapping_mul(2);
                self.sheet_uses(dart)
                    .any(|item| source.span_selected((item.piece.dart / 2) as usize))
            })
            .collect();
        let nodes = (0..self.node_count())
            .map(|node| {
                self.origins(node as u32)
                    .iter()
                    .any(|origin| match *origin {
                        Origin::Native(node) => source.node_selected(node as usize),
                        Origin::Span { dart, .. } => source.span_selected((dart / 2) as usize),
                    })
            })
            .collect();
        Ok(CellSelection {
            faces,
            spans,
            nodes,
        })
    }
}

impl<C: RegionSource> CellTopology for QuotientSource<C> {
    fn node_count(&self) -> usize {
        self.cells.node_count()
    }
    fn span_count(&self) -> usize {
        self.cells.span_count()
    }
    fn face_count(&self) -> usize {
        self.cells.face_count()
    }
    fn span_nodes(&self, span: usize) -> [u32; 2] {
        self.cells.span_nodes(span)
    }
    fn left_face(&self, dart: u32) -> u32 {
        self.cells.left_face(dart)
    }
    fn successor(&self, dart: u32) -> u32 {
        self.cells.successor(dart)
    }
    fn incident_darts(&self, node: u32) -> impl Iterator<Item = u32> + '_ {
        self.cells.incident_darts(node)
    }
    fn isolated_hosts(&self) -> impl Iterator<Item = (u32, u32)> + '_ {
        self.cells.isolated_hosts()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::geometry::graph::ArealLayout;
    use crate::geometry::ordinates::RootSourceData;
    use crate::geometry::{
        ExpansionBudget, OriginalSource, TopologyDomain, same_topological_coordinate,
    };

    #[rstest::rstest]
    #[case::opposite_guard(false)]
    #[case::opposite_original(true)]
    fn scalar_interval_scope_keeps_other_bank_inventory_and_original_fields(
        #[case] other_original: bool,
    ) {
        use super::super::SpanSampling;
        use super::super::source_location::SourceSampleParameter;

        let mut rows = vec![
            crate::io::parse_wkt(
                "POLYGON ZM((2 0 11 101,3 0 13 103,3 1 17 107,2 1 19 109,2 0 11 101))",
            )
            .unwrap(),
        ];
        if other_original {
            rows.push(crate::io::parse_wkt(
                "POLYGON ZM((361 0 31 301,362 0 37 307,362 1 41 311,361 1 43 313,361 0 31 301))",
            ).unwrap());
        }
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &rows,
            &mut ExpansionBudget::new("source quotient", "scalar bank scope"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let bounds = Bounds::new_raw(2.0, -1.0, 362.0, 2.0);
        let window = WindowSource::fundamental_domain(
            Arc::clone(source),
            bounds,
            &source.conversion_selection(),
        )
        .unwrap();
        let quotient =
            QuotientSource::build(window, bounds, [90.0, 80.0], SheetEnds::Caps).unwrap();
        let span = (0..quotient.span_count())
            .find(|&span| {
                let dart = (span as u32).wrapping_mul(2);
                let point = quotient.sample_native(dart, 0.5).unwrap();
                same_topological_coordinate(point.x, 2.0)
                    && same_topological_coordinate(point.y, 0.5)
                    && !quotient.source_ranges(dart).unwrap().is_empty()
            })
            .expect("the actual original seam wall is retained");
        for dart in [
            (span as u32).wrapping_mul(2),
            (span as u32).wrapping_mul(2) ^ 1,
        ] {
            let whole = quotient
                .native_span_coordinate_cover(dart)
                .unwrap()
                .unwrap();
            assert!(
                whole.minx() <= 2.0 && whole.maxx() >= 362.0,
                "whole-bank demand keeps both prescribed longitude spellings"
            );
            let limits = [
                SourceSampleParameter::endpoint(false, ExactRational::zero()),
                SourceSampleParameter::endpoint(true, ExactRational::one()),
            ];
            for sampling in [SpanSampling::Native, SpanSampling::Guard] {
                let cover = quotient
                    .source_interval_coordinate_cover(dart, sampling, limits.each_ref())
                    .unwrap()
                    .unwrap();
                assert!(
                    cover.minx() <= 2.0 && cover.maxx() < 3.0,
                    "this scalar sampler's complete cover does not import another bank"
                );
                for parameter in [0.0, 0.25, 0.5, 0.75, 1.0] {
                    let point = quotient.sample_native(dart, parameter).unwrap();
                    assert!(cover.minx() <= point.x && point.x <= cover.maxx());
                    assert!(cover.miny() <= point.y && point.y <= cover.maxy());
                }
            }
        }
        let dart = (span as u32).wrapping_mul(2);
        let other_root = quotient
            .source_ranges(dart)
            .unwrap()
            .into_iter()
            .find_map(
                |(root, _)| match quotient.source_catalog().source_root(root) {
                    Some(RootSourceData::PlanarEdge(points))
                        if points
                            .iter()
                            .all(|point| same_topological_coordinate(point.x, 362.0)) =>
                    {
                        Some(root)
                    },
                    _ => None,
                },
            );
        assert_eq!(
            other_root.is_some(),
            other_original,
            "a genuine opposite original is retained; a guard invents no Root"
        );
        if let Some(root) = other_root {
            let parameters = [0.25, 0.75].map(ExactRational::from_f64);
            let cover = quotient
                .source_exact_interval_coordinate_cover(
                    dart,
                    SpanSampling::Original(root),
                    parameters.each_ref(),
                )
                .unwrap()
                .unwrap();
            assert!(
                cover.minx() > 361.0 && cover.maxx() >= 362.0,
                "the opposite Root still owns its actual input bank"
            );
        }
        let mut opposite_field = false;
        for node in quotient.span_nodes(span) {
            let row = quotient
                .request_nodes(&[node], CoordinateAxes::XYZM)
                .unwrap()
                .pop()
                .unwrap();
            quotient
                .visit_node_field_sources(node, &row.requests, |_, point| {
                    opposite_field |= same_topological_coordinate(point.x, 362.0);
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(
            opposite_field, other_original,
            "retained originals keep their literal input for independent Z/M execution"
        );
        assert!(std::ptr::eq(quotient.source_catalog(), original.catalog()));
    }

    #[test]
    fn quotient_faces_keep_window_rows_and_native_ancestry_in_their_own_namespaces() {
        let rows = [
            crate::io::parse_wkt(
                "MULTIPOLYGON(\
                 ((-500 0,-499 0,-499 1,-500 1,-500 0)),\
                 ((-400 0,-399 0,-399 1,-400 1,-400 0)),\
                 ((-300 0,-299 0,-299 1,-300 1,-300 0)))",
            )
            .unwrap(),
            crate::io::parse_wkt("POLYGON((0 0,1 0,1 1,0 1,0 0))").unwrap(),
        ];
        let original = OriginalSource::build_rows(
            TopologyDomain::Cartesian,
            &rows,
            &mut ExpansionBudget::new("source quotient", "original faces"),
        )
        .unwrap();
        let OriginalSource::Planar(source) = &original else {
            unreachable!()
        };
        let bounds = Bounds::new_raw(-180.0, -80.0, 180.0, 80.0);
        let window = WindowSource::fundamental_domain(
            Arc::clone(source),
            bounds,
            &source.conversion_selection(),
        )
        .unwrap();
        let quotient =
            QuotientSource::build(window, bounds, [90.0, 80.0], SheetEnds::Caps).unwrap();
        let omitted = quotient.row_selection(0).unwrap();
        assert!(omitted.faces.iter().all(|selected| !selected));
        let retained = quotient.row_selection(1).unwrap();
        assert!(retained.faces.iter().any(|&selected| selected));
        assert_eq!(
            retained.faces, quotient.selection.faces,
            "only the inside original row contributes occupied quotient faces"
        );
        let layouts = quotient.polygon_faces().unwrap().layouts(&quotient);
        assert_eq!(layouts.len(), 4);
        for (polygon, layout) in layouts[..3].iter().enumerate() {
            assert!(matches!(layout.areal, ArealLayout::Empty));
            assert!(
                quotient
                    .polygon_selection(polygon)
                    .unwrap()
                    .faces
                    .iter()
                    .all(|selected| !selected)
            );
        }
        assert!(matches!(
            &layouts[3].areal,
            ArealLayout::Boundaries(walks) if !walks.is_empty()
        ));
        assert_eq!(quotient.polygon_selection(3).unwrap().faces, retained.faces);
        let native_row = source.conversion_row_selection(1);
        for (face, &selected) in retained.faces.iter().enumerate() {
            let parent = quotient.original_native_face(face as u32);
            assert_eq!(
                selected,
                parent.is_some_and(|parent| native_row.faces[parent as usize])
            );
        }
        let cap_start = quotient.source.face_count().wrapping_sub(1);
        assert!(quotient.face_count() > cap_start);
        for face in cap_start..quotient.face_count() {
            assert_eq!(
                quotient.original_native_face(face as u32),
                None,
                "a generated cap cannot borrow native-original face zero"
            );
        }
        assert!(std::ptr::eq(quotient.source_catalog(), original.catalog()));
        for span in 0..quotient.span_count() {
            for dart in [
                (span as u32).wrapping_mul(2),
                (span as u32).wrapping_mul(2) ^ 1,
            ] {
                assert!(
                    quotient
                        .native_span_coordinate_cover(dart)
                        .unwrap()
                        .is_some()
                );
                assert!(matches!(
                    quotient.source_parameter_resolution(dart, super::super::SpanSampling::Native),
                    super::super::source_placement::SourceParameterResolution::NativeScalar
                ));
                let limits = [0.25, 0.75].map(ExactRational::from_f64);
                let cover = quotient
                    .source_exact_interval_coordinate_cover(
                        dart,
                        super::super::SpanSampling::Native,
                        limits.each_ref(),
                    )
                    .unwrap()
                    .expect("a conditioned quotient piece retains a complete source cover");
                for parameter in [0.25, 0.5, 0.75] {
                    let point = quotient.sample_native(dart, parameter).unwrap();
                    assert!(cover.minx() <= point.x && point.x <= cover.maxx());
                    assert!(cover.miny() <= point.y && point.y <= cover.maxy());
                }
            }
        }
    }
}
