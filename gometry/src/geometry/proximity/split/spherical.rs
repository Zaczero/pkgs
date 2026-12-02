//! Canonical spherical cutter locations and original-recipient publication.
//!
//! One source complex owns every node/span and original fragment traversal.
//! Piece assembly retains original records; field requests resolve in one batch.

use super::{
    CoordSeq, GeodesicMetric, GeometryErrorKind, LineSeq, MOrdinate, Point, RequestRowInput,
    Result, RootCatalog, RootId, RootRequest, Shape, SourceArcContext, Unmetered, ZOrdinate,
    resolve_request_rows, try_dedup_by, try_sort_by,
};
use crate::geometry::topology::{
    SelectedSphericalComplex, SphericalSourceLocation, SphericalWalkPosition, SphericalWalkVisit,
};
use crate::geometry::{CoordinateAxes, SelectedNormalSearch};

#[cfg(test)]
mod tests;

/// A requested cut with its original occurrence and same-owner geometry.
struct NativeCut {
    location: usize,
    visit: SphericalWalkVisit,
}

/// Geometric sampling is shared across visits; fields remain recipient-specific.
struct CutLocation<'a> {
    source: SphericalSourceLocation<'a>,
    point: Point,
}

/// Fields are either complete original records or pending original-root requests.
enum PendingPoint {
    Original(Point),
    Source {
        point: Point,
        axes: CoordinateAxes,
        request: RootRequest,
    },
}

/// Operation-owned publication state cannot escape before all fields resolve.
struct PointPool {
    points: Vec<PendingPoint>,
}

/// Unchanged original paths retain their columns; edited pieces use the pool.
enum Piece {
    Original(LineSeq),
    Computed(Vec<usize>),
}

impl PointPool {
    fn original(&mut self, point: Point) -> usize {
        let index = self.points.len();
        self.points.push(PendingPoint::Original(point));
        index
    }

    fn source(
        &mut self,
        location: &SphericalSourceLocation<'_>,
        point: Point,
        visit: &SphericalWalkVisit,
        axes: CoordinateAxes,
    ) -> Result<usize> {
        let index = self.points.len();
        self.points.push(if axes.has_z() || axes.has_m() {
            PendingPoint::Source {
                point,
                axes,
                request: location.field_request(visit)?,
            }
        } else {
            PendingPoint::Original(point.to_xy())
        });
        Ok(index)
    }

    fn finish(
        self,
        sources: &impl RootCatalog,
        context: &SourceArcContext<'_, '_, GeodesicMetric>,
    ) -> Result<Vec<Point>> {
        let mut points = Vec::with_capacity(self.points.len());
        let mut requests = Vec::new();
        let mut slots = Vec::new();
        for item in self.points {
            match item {
                PendingPoint::Original(point) => points.push(point),
                PendingPoint::Source {
                    point,
                    axes,
                    request,
                } => {
                    slots.push(points.len());
                    requests.push(RequestRowInput {
                        axes,
                        requests: vec![request],
                    });
                    points.push(point);
                },
            }
        }
        if !requests.is_empty() {
            let fields =
                resolve_request_rows(&requests, sources, context.metric_access(), &mut Unmetered)?;
            for (slot, fields) in slots.into_iter().zip(fields) {
                #[expect(
                    clippy::indexing_slicing,
                    reason = "field destinations were recorded while writing this exact point column"
                )]
                let point = &mut points[slot];
                *point = Point::new_raw_axes(
                    point.x,
                    point.y,
                    ZOrdinate(fields.z.value()),
                    MOrdinate(fields.m.value()),
                );
            }
        }
        Ok(points)
    }
}

fn close_piece(pieces: &mut Vec<Piece>, current: &mut Vec<usize>) {
    let last = *current.last().expect("a source piece retains its start");
    if current.len() >= 2 {
        pieces.push(Piece::Computed(std::mem::take(current)));
    } else {
        current.clear();
    }
    current.push(last);
}

/// Locate all cutters against one canonical source, then publish each original
/// occurrence in catalog order with its own original field requests.
pub(super) fn split(
    source: &Shape,
    cutters: &[Point],
    tolerance: f64,
    metric: &GeodesicMetric,
    frame: crate::geographic::GeographicFrame,
    context: &SourceArcContext<'_, '_, GeodesicMetric>,
) -> Result<Vec<Shape>> {
    source.lineal().ok_or(GeometryErrorKind::LinealRequired)?;
    let complex = SelectedSphericalComplex::build(source, frame)?;
    let support = complex.support_view();
    let walks = support.source_walks()?;
    let sources = walks.sources();
    let mut query = SelectedNormalSearch::new(support, metric)?;
    let mut locations = Vec::new();
    let mut cuts = std::iter::repeat_with(Vec::new)
        .take(sources.edge_count())
        .collect::<Vec<Vec<NativeCut>>>();
    let mut visits = Vec::new();
    for &cutter in cutters {
        let Some(located) = query.locate_source(cutter, tolerance, &walks)? else {
            continue;
        };
        let location = locations.len();
        let point = located.point;
        walks.visits(&located.location, &mut visits)?;
        #[expect(
            clippy::iter_with_drain,
            reason = "move owned visit stations into the cuts without discarding the buffer reused by the next cutter"
        )]
        for visit in visits.drain(..) {
            #[expect(
                clippy::indexing_slicing,
                reason = "the source walk issues the original roots that size this cut table"
            )]
            let bucket = &mut cuts[visit.root.index()];
            bucket.push(NativeCut { location, visit });
        }
        locations.push(CutLocation {
            source: located.location,
            point,
        });
    }
    drop(query);
    for root_cuts in &mut cuts {
        try_sort_by(root_cuts, |a, b| {
            a.visit.position.compare(&b.visit.position)
        })?;
        try_dedup_by(root_cuts, |later, earlier| {
            Ok(earlier
                .visit
                .position
                .compare(&later.visit.position)?
                .is_eq())
        })?;
    }
    let mut pool = PointPool { points: Vec::new() };
    let mut pieces = Vec::new();
    #[expect(
        clippy::indexing_slicing,
        reason = "a cut stores the shared location issued for its own accepted cutter"
    )]
    let cut_location = |cut: &NativeCut| &locations[cut.location];
    for path in &sources.paths {
        if path.coordinates.len() < 2 {
            continue;
        }
        let root =
            |index| RootId::from_index(u32::try_from(index).expect("native original-root width"));
        let first_live = path
            .edges
            .clone()
            .find(|&index| !walks.stationary(root(index)));
        let last_live = path
            .edges
            .clone()
            .rfind(|&index| !walks.stationary(root(index)));
        let mut changed = false;
        #[expect(
            clippy::indexing_slicing,
            reason = "the path owns a contiguous root range in this same original cut table"
        )]
        let path_cuts = &mut cuts[path.edges.clone()];
        for (original, root_cuts) in path.edges.clone().zip(&mut *path_cuts) {
            let range = walks.root_range(root(original));
            root_cuts.retain(|cut| {
                let Some(first_live) = first_live else {
                    return false;
                };
                let last_live = last_live.expect("a live traversal has both bounds");
                match cut.visit.position {
                    SphericalWalkPosition::Boundary(boundary) if boundary == range.start => {
                        original > first_live
                            && original <= last_live
                            && (original == path.edges.start
                                || !walks.stationary_suffix(root(original.wrapping_sub(1))))
                    },
                    SphericalWalkPosition::Boundary(boundary) if boundary == range.end => {
                        original != last_live && !walks.original_end(&cut.visit)
                    },
                    SphericalWalkPosition::Boundary(_) | SphericalWalkPosition::Interior { .. } => {
                        true
                    },
                }
            });
            changed |= !root_cuts.is_empty();
        }
        if !changed {
            pieces.push(Piece::Original(LineSeq::try_new(path.coordinates.clone())?));
            continue;
        }
        let axes = path.coordinates.axes();
        let mut current = vec![pool.original(path.coordinates.point_at(0))];
        for (original, root_cuts) in path.edges.clone().zip(path_cuts) {
            let id = root(original);
            let range = walks.root_range(id);
            let mut root_cuts = root_cuts.iter().peekable();
            if root_cuts.peek().is_some_and(|cut| matches!(
                cut.visit.position, SphericalWalkPosition::Boundary(boundary) if boundary == range.start,
            )) {
                root_cuts.next();
                close_piece(&mut pieces, &mut current);
            }
            for span in range.clone() {
                while root_cuts.peek().is_some_and(|cut| matches!(
                    cut.visit.position, SphericalWalkPosition::Interior { span: cut_span, .. } if cut_span == span,
                )) {
                    let cut = root_cuts.next().expect("peeked native interior cut");
                    let location = cut_location(cut);
                    let point = pool.source(&location.source, location.point, &cut.visit, axes)?;
                    current.push(point);
                    close_piece(&mut pieces, &mut current);
                }
                let boundary = span.wrapping_add(1);
                let cut = root_cuts.peek().filter(|cut| matches!(
                    cut.visit.position, SphericalWalkPosition::Boundary(index) if index == boundary,
                )).copied();
                if let Some(cut) = cut {
                    root_cuts.next();
                    let location = cut_location(cut);
                    let point = pool.source(&location.source, location.point, &cut.visit, axes)?;
                    current.push(point);
                    close_piece(&mut pieces, &mut current);
                } else if boundary != range.end {
                    let location = walks.boundary_location(id, boundary);
                    let visit = walks.boundary_visit(id, boundary);
                    current.push(pool.source(&location, location.point_xy()?, &visit, axes)?);
                }
            }
            // Mandatory original records survive stationary intervals, including
            // distinct pole-bank spellings and active-distinct source fields.
            current.push(
                pool.original(
                    path.coordinates
                        .point_at(original.wrapping_sub(path.edges.start).wrapping_add(1)),
                ),
            );
        }
        if current.len() >= 2 {
            pieces.push(Piece::Computed(current));
        }
    }
    drop(locations);
    drop(cuts);
    drop(walks);
    let points = pool.finish(sources, context)?;
    drop(complex);
    #[expect(
        clippy::indexing_slicing,
        reason = "computed pieces retain point IDs issued by the finished point pool"
    )]
    let published = |index: usize| points[index];
    pieces
        .into_iter()
        .map(|piece| match piece {
            Piece::Original(line) => Ok(Shape::LineString(line)),
            Piece::Computed(piece) => {
                let values = piece.into_iter().map(published).collect::<Vec<_>>();
                Ok(Shape::LineString(LineSeq::try_new(
                    CoordSeq::try_from_points(&values)?,
                )?))
            },
        })
        .collect()
}
