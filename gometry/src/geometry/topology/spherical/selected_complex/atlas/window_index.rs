//! Conservative nominations for repeated computational-window queries.
//!
//! Semantic carriers reuse the existing native index over their actual original
//! rays and a conservative enclosure of the actual represented side coefficients.
//! Pure wall pieces use ordered restrictions of the existing cube walls,
//! whose count is independent of source size. Neither path indexes angularly
//! published computational endpoints or establishes contact incidence.

use super::{SphericalAtlas, SphericalWindowParameter};
use crate::collections::try_partition_point;
use crate::error::Result;
use crate::geographic::cube_basis::SignedAxis;
use crate::geometry::graph::{CellTopology as _, forward_dart};
use crate::geometry::segments::ordering::try_sort_by_with_work;
use crate::geometry::topology::spherical::query::SphericalWindowQuery;
use crate::geometry::{ExactDyadic, ExactRational};
use crate::work::Unmetered;

/// Existing computational interval in one full cube wall's projective clock.
struct WallPiece {
    span: usize,
    interval: [ExactRational; 2],
}

/// One existing cube edge and its ordered source-free computational pieces.
struct Wall {
    mask: u16,
    endpoints: [[ExactDyadic; 3]; 2],
    variable: SignedAxis,
    fixed: SignedAxis,
    pieces: Vec<WallPiece>,
}

impl Wall {
    fn new(atlas: SphericalAtlas<'_>, mask: u16) -> Self {
        let mut normals = atlas
            .complex
            .cells
            .computation
            .subdivision
            .faces
            .iter()
            .enumerate()
            .filter_map(|(chart, face)| (mask & (1 << chart) != 0).then_some(face.axes.depth()));
        let [Some(fixed), Some(other), None] = std::array::from_fn(|_| normals.next()) else {
            unreachable!("a nondegenerate cube-wall span has exactly two incident cubes");
        };
        let variable = [SignedAxis::X, SignedAxis::Y, SignedAxis::Z]
            .into_iter()
            .find(|&axis| !axis.same_component(fixed) && !axis.same_component(other))
            .expect("two distinct cube normals leave one variable axis");
        let endpoints = [-1.0, 1.0].map(|value| {
            let mut direction = std::array::from_fn(|_| ExactDyadic::zero());
            for normal in [fixed, other] {
                *normal.select_mut(&mut direction) =
                    ExactDyadic::from_f64(if normal.is_negative() { -1.0 } else { 1.0 });
            }
            *variable.select_mut(&mut direction) = ExactDyadic::from_f64(value);
            direction
        });
        Self {
            mask,
            endpoints,
            variable,
            fixed,
            pieces: Vec::new(),
        }
    }

    fn parameter(&self, direction: &[ExactDyadic; 3]) -> Result<ExactRational> {
        let scale = self.fixed.select(direction).clone();
        let scale = if self.fixed.is_negative() {
            scale.neg()
        } else {
            scale
        };
        ExactRational::new(
            ExactDyadic::try_add_refs(self.variable.select(direction), &scale)?,
            scale.try_product(&ExactDyadic::from_f64(2.0))?,
        )
    }

    /// First piece whose closed interval does not precede an actual root.
    fn first_at(&self, root: &SphericalWindowParameter) -> Result<usize> {
        try_partition_point(&self.pieces, |piece| {
            Ok(root.compare_rational(&piece.interval[1])?.is_gt())
        })
    }

    fn nominate(
        &self,
        contacts: &[SphericalWindowParameter],
        coincident: bool,
        output: &mut Vec<usize>,
    ) -> Result<()> {
        let Some(first) = contacts.first() else {
            return Ok(());
        };
        if coincident {
            // A full cube edge can coincide with a meridian only when Z is
            // its variable axis; latitude is then monotone. A cube edge cannot
            // coincide with a nondegenerate parallel. Thus the closed first/
            // last admitted contacts bound precisely one coincident interval.
            let last = contacts.last().expect("a first wall contact exists");
            for piece in &self.pieces[self.first_at(first)?..] {
                if last.compare_rational(&piece.interval[0])?.is_lt() {
                    break;
                }
                output.push(piece.span);
            }
        } else {
            for root in contacts {
                for piece in &self.pieces[self.first_at(root)?..] {
                    if root.compare_rational(&piece.interval[0])?.is_lt() {
                        break;
                    }
                    output.push(piece.span);
                }
            }
        }
        Ok(())
    }
}

/// Operation-local sparse nomination borrowing the unchanged source authority.
pub(super) struct WindowIndex<'a> {
    atlas: SphericalAtlas<'a>,
    semantic: SphericalWindowQuery<'a>,
    walls: Vec<Wall>,
}

impl<'a> WindowIndex<'a> {
    pub(super) fn new(atlas: SphericalAtlas<'a>) -> Result<Self> {
        let mut walls: Vec<Wall> = Vec::new();
        for span in 0..atlas.span_count() {
            if atlas.complex.cells.computation.span_parents[span].is_some() {
                continue;
            }
            let mask = atlas.span(forward_dart(span)).chart_mask();
            let wall = if let Some(index) = walls.iter().position(|wall| wall.mask == mask) {
                &mut walls[index]
            } else {
                walls.push(Wall::new(atlas, mask));
                walls.last_mut().expect("the wall was just inserted")
            };
            let nodes = atlas.span_nodes(span);
            let mut interval = [
                wall.parameter(atlas.node(nodes[0]).direction())?,
                wall.parameter(atlas.node(nodes[1]).direction())?,
            ];
            if interval[0].try_cmp(&interval[1])?.is_gt() {
                interval.swap(0, 1);
            }
            wall.pieces.push(WallPiece { span, interval });
        }
        for wall in &mut walls {
            try_sort_by_with_work(&mut wall.pieces, &mut Unmetered, |a, b, work| {
                a.interval[0].try_cmp_with_work(&b.interval[0], work)
            })?;
        }
        Ok(Self {
            atlas,
            semantic: atlas.original_source().window_query()?,
            walls,
        })
    }

    /// Conservative nominated computational spans, sorted and deduplicated.
    ///
    /// The callback computes exact prescribed contacts on each full existing
    /// cube edge. Actual nominated pieces are subsequently refined by the same
    /// carrier contact owner as semantic pieces.
    #[expect(
        clippy::panic_in_result_fn,
        reason = "the native query nominates only endpoint pairs from the same semantic span directory used to construct it"
    )]
    pub(super) fn candidates(
        &mut self,
        bounds: [f64; 4],
        directions: &[gometry_spherical_sys::Ray; 4],
        wall_contacts: impl Fn([&[ExactDyadic; 3]; 2]) -> Result<(Vec<SphericalWindowParameter>, bool)>,
    ) -> Result<Vec<usize>> {
        let complex = self.atlas.original_source();
        let mut output = Vec::new();
        for mut endpoints in self.semantic.candidate_edges(bounds, directions)? {
            endpoints.sort_unstable();
            // NativeAtoms and its span subsequence are already ordered by
            // canonical endpoint pair; no second source-identity directory.
            let (mut low, mut high) = (0, complex.span_count());
            while low < high {
                let middle = low.midpoint(high);
                if complex.cells.span_nodes(middle) < endpoints {
                    low = middle.wrapping_add(1);
                } else {
                    high = middle;
                }
            }
            assert!(
                low < complex.span_count() && complex.cells.span_nodes(low) == endpoints,
                "native candidate endpoints belong to this semantic span index"
            );
            output.extend_from_slice(complex.cells.computation.pieces(low));
        }
        for wall in &self.walls {
            let (contacts, coincident) = wall_contacts([&wall.endpoints[0], &wall.endpoints[1]])?;
            wall.nominate(&contacts, coincident, &mut output)?;
        }
        output.sort_unstable();
        output.dedup();
        Ok(output)
    }
}
