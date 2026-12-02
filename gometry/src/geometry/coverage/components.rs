//! Uncovered open-face components over an existing coverage incidence product.
//!
//! Overlap ownership assigns every occupied face and therefore preserves this
//! complement. Components cross transparent seams, not closed source support or
//! point-only contact. Dense labels are shared; face lists are sparse per gap.

use crate::geometry::graph::FaceDual;
use crate::geometry::graph::support::RowSupport;

/// Connected uncovered faces, labelled in first-face order.
pub(in crate::geometry) struct GapComponents {
    /// The component of each admitted face; occupied faces have no label.
    pub(in crate::geometry) labels: Vec<Option<usize>>,
    /// Faces of each component, in native dual traversal order.
    pub(in crate::geometry) faces: Vec<Vec<usize>>,
}

/// Derive all component labels from one owner's original closed row support.
///
/// `dual` uses that same owner's face and span namespaces.
pub(in crate::geometry) fn uncovered_components(
    rows: &RowSupport,
    dual: &FaceDual,
) -> GapComponents {
    let mut labels = vec![None; rows.faces.len()];
    let mut components = Vec::new();
    for (seed, &root) in rows.faces.iter().enumerate() {
        if rows.sets.count(root) != 0 {
            continue;
        }
        #[expect(
            clippy::indexing_slicing,
            reason = "labels were allocated in the issuing face column's order"
        )]
        let seed_label = &mut labels[seed];
        if seed_label.is_some() {
            continue;
        }
        let label = components.len();
        let mut faces = vec![seed];
        *seed_label = Some(label);
        let mut cursor = 0_usize;
        while let Some(&face) = faces.get(cursor) {
            for arc in dual.arcs_from(face) {
                if rows.any_span(arc.span) || rows.any_face(arc.to) {
                    continue;
                }
                let next = arc.to as usize;
                #[expect(
                    clippy::indexing_slicing,
                    reason = "dual neighbors name faces of the aligned label column"
                )]
                let next_label = &mut labels[next];
                if next_label.is_none() {
                    *next_label = Some(label);
                    faces.push(next);
                }
            }
            cursor = cursor.wrapping_add(1);
        }
        components.push(faces);
    }
    GapComponents {
        labels,
        faces: components,
    }
}
