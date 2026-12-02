//! Operation-local predicates borrowing canonical rays and Rust-selected cells.
//!
//! Native preparation indexes selected identities without re-noding or encoding
//! geometry. Source ray storage remains borrowed until this query owner drops.

use std::ffi::{c_char, c_int};
use std::marker::PhantomData;
use std::ptr::NonNull;

use crate::{Edge, Ray};

/// Closed source support against one nonempty native spherical cell.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QueryRelation {
    /// Source and cell have no closed-support contact.
    Outside,
    /// Closed support meets the cell without covering the complete cell.
    Boundary,
    /// Source covers the complete closed cell.
    Interior,
}

/// Sound candidate admission, distinct from a refined native-cell relation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RectangleCandidateClass {
    /// An outer bound proves the complete candidate disjoint from source.
    Outside,
    /// A candidate remains; neither contact nor coverage has been established.
    Unresolved,
    /// Source covers the complete closed candidate.
    Interior,
}

/// One operand's source feature at a selected-support contact.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SelectedContactFeature {
    /// Contact is in occupied area rather than on a selected edge.
    Interior,
    /// An existing selected node in this query's canonical ray storage.
    Node(u32),
    /// Selected edge endpoint identities in this query's canonical storage.
    Edge([u32; 2]),
}

/// A numerical contact direction and source features on both operands.
///
/// A constructed crossing direction is numerical; it does not qualify an
/// inverse parameter on either original source edge.
#[derive(Clone, Copy, Debug)]
pub struct SelectedContact {
    /// Approximate unit direction of the contact.
    pub point: Ray,
    /// Source feature belonging to the left query.
    pub left: SelectedContactFeature,
    /// Source feature belonging to the right query.
    pub right: SelectedContactFeature,
}

/// Source identity of a rectangle-boundary contact.
#[derive(Clone, Copy, Debug)]
pub enum WindowContactSite {
    /// An existing source node, identified explicitly by the native producer.
    Node(u32),
    /// A constructed point on this directed source edge.
    ///
    /// Numerical barycentric weights of the start/end ray. Keeping both avoids
    /// losing a small endpoint distance when the other weight rounds to one.
    /// Their ratio does not qualify an original source-field parameter.
    Edge {
        /// Finite nonnegative start/end weights, not both zero. The numerical
        /// normalized-linear fraction is `weights[1] / weights.sum()`.
        weights: [f64; 2],
    },
}

/// A true-parallel or meridian contact on unchanged indexed source geometry.
#[derive(Clone, Copy, Debug)]
pub struct WindowContact {
    /// Original directed carrier, including when `site` is one of its endpoints.
    pub edge: [u32; 2],
    /// Original source node or numerical source-edge position.
    pub site: WindowContactSite,
    /// Greenwich/north-positive degrees. The contacted boundary axis is literal.
    pub coordinates: [f64; 2],
    /// Contacted west/south/east/north sides, using bits 1/2/4/8.
    pub sides: u8,
    /// Working-native coincident meridians or equator, in the same side bits.
    pub coincident_sides: u8,
}

/// Layout shared with `GometrySphericalWindowContact` in selected_query.h.
#[repr(C)]
#[derive(Clone, Copy)]
struct NativeWindowContact {
    edge: Edge,
    weights: [f64; 2],
    coordinates: [f64; 2],
    sides: u8,
    endpoint: u8,
    coincident_sides: u8,
}

const _: () = {
    assert!(std::mem::size_of::<NativeWindowContact>() == 48);
    assert!(std::mem::offset_of!(NativeWindowContact, weights) == 8);
    assert!(std::mem::offset_of!(NativeWindowContact, coordinates) == 24);
    assert!(std::mem::offset_of!(NativeWindowContact, sides) == 40);
    assert!(std::mem::offset_of!(NativeWindowContact, endpoint) == 41);
    assert!(std::mem::offset_of!(NativeWindowContact, coincident_sides) == 42);
};

impl NativeWindowContact {
    fn decode(self) -> Result<WindowContact, Vec<u8>> {
        let site = match self.endpoint {
            0 => WindowContactSite::Edge {
                weights: self.weights,
            },
            1 => WindowContactSite::Node(self.edge.endpoints[0]),
            2 => WindowContactSite::Node(self.edge.endpoints[1]),
            _ => return Err(b"invalid native source-window endpoint identity".to_vec()),
        };
        Ok(WindowContact {
            edge: self.edge.endpoints,
            site,
            coordinates: self.coordinates,
            sides: self.sides,
            coincident_sides: self.coincident_sides,
        })
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct NativeSelectedFeature {
    kind: u8,
    nodes: [u32; 2],
}

impl NativeSelectedFeature {
    fn decode(self) -> Result<SelectedContactFeature, Vec<u8>> {
        let [first, second] = self.nodes;
        match self.kind {
            0 => Ok(SelectedContactFeature::Interior),
            1 => Ok(SelectedContactFeature::Node(first)),
            2 => Ok(SelectedContactFeature::Edge([first, second])),
            _ => Err(b"invalid native selected-contact feature".to_vec()),
        }
    }
}

#[repr(C)]
struct NativeSelectedContact {
    point: Ray,
    left: NativeSelectedFeature,
    right: NativeSelectedFeature,
}

/// Read-only selected-cell index tied to its canonical source ray storage.
///
/// The owner stays on its constructing thread. Native calls are synchronous;
/// failures return diagnostic bytes, and allocator exhaustion is process-fatal.
#[derive(Debug)]
pub struct SelectedQuery<'a> {
    owner: NonNull<NativeSelectedQuery>,
    rays: PhantomData<&'a [Ray]>,
}

impl<'a> SelectedQuery<'a> {
    /// Index already-selected area, residual spans and isolated points.
    ///
    /// Polygon CSR offsets include zero and the final area-edge count. Empty
    /// and Full are distinct even when there are no area edges. The native
    /// index copies endpoint identities and borrows the actual rays.
    ///
    /// # Safety
    /// Rays are finite approximately unit canonical directions. Every index
    /// belongs to `rays`, and counts fit the native signed 32-bit edge/chain
    /// namespace. Polygon chains are closed, noncrossing selected boundaries
    /// with occupied support on their left. Residual spans and isolated points
    /// have already undergone closure and dimensional absorption. Every
    /// nondegenerate edge is a non-antipodal minor arc. Full has no area edges.
    pub unsafe fn build(
        rays: &'a [Ray],
        area: &[Edge],
        starts: &[usize],
        full: bool,
        lines: &[Edge],
        points: &[u32],
    ) -> Result<Self, Vec<u8>> {
        // SAFETY: caller establishes selected-cell and index admission. All
        // inputs stay borrowed through creation; only rays remain borrowed
        // afterward, represented by this owner's lifetime.
        let owner = unsafe {
            gometry_spherical_selected_query(
                rays.as_ptr(),
                area.as_ptr(),
                area.len(),
                starts.as_ptr(),
                starts.len(),
                u8::from(full),
                lines.as_ptr(),
                lines.len(),
                points.as_ptr(),
                points.len(),
            )
        };
        let query = Self {
            owner: NonNull::new(owner).expect("native selected queries return an owner"),
            rays: PhantomData,
        };
        let error = query.error();
        if error.is_empty() {
            Ok(query)
        } else {
            Err(error)
        }
    }

    /// Copy the cached enclosure of selected support in geographic radians.
    ///
    /// Coordinates are `[west, south, east, north]`, Greenwich/north-positive.
    /// `west > east` denotes longitude wrapping at ±π. Pole closure includes
    /// every longitude at a selected pole. Empty returns `None`; Full returns
    /// `[-π, -π/2, π, π/2]`.
    ///
    /// This can be a loose candidate bound, not a membership or intersection
    /// result. It encloses native curves and selected area, rather than only
    /// stored endpoints. Consumers converting units or frames must preserve
    /// outward bounds and wrapped-longitude semantics.
    pub fn bounds_radians(&self) -> Option<[f64; 4]> {
        let mut bounds = [0.0; 4];
        // SAFETY: this owner retains the immutable native index and its cached
        // enclosure. Native synchronously initializes this complete output
        // array on success and retains no pointer.
        match unsafe {
            gometry_spherical_selected_query_bounds_radians(
                self.owner.as_ptr(),
                bounds.as_mut_ptr(),
            )
        } {
            0 => None,
            1 => Some(bounds),
            _ => unreachable!("native cached bounds return only Empty or an initialized enclosure"),
        }
    }

    /// Test closed membership, including interiors of residual curve spans.
    ///
    /// # Safety
    /// The point is a finite approximately unit normal-sphere direction.
    pub unsafe fn covers_point(&mut self, point: Ray) -> Result<bool, Vec<u8>> {
        // SAFETY: the caller admits the point; this exclusive borrow contains
        // native index scratch and diagnostic mutation.
        let result = unsafe {
            gometry_spherical_selected_query_point(self.owner.as_ptr(), &raw const point)
        };
        self.boolean(result)
    }

    /// Locate an input direction on this query's unchanged selected support.
    ///
    /// Returns an existing canonical node, the endpoint identities of a
    /// containing edge, or occupied area. `None` means ordinary absence.
    /// Membership and feature lookup share the native selected index and exact
    /// predicates; no source graph or closest-point approximation is constructed.
    /// A feature describes this input, not the provenance of a numerical
    /// nearest-witness sample or an original field parameter.
    ///
    /// # Safety
    /// The input is a finite approximately unit normal-sphere direction.
    pub unsafe fn locate_source_point(
        &mut self,
        point: Ray,
    ) -> Result<Option<SelectedContactFeature>, Vec<u8>> {
        let mut feature = std::mem::MaybeUninit::<NativeSelectedFeature>::uninit();
        // SAFETY: the caller admits the direction and this exclusive borrow
        // contains native scratch. Native writes the feature only on success
        // and retains neither input nor output pointer after this call.
        let result = unsafe {
            gometry_spherical_selected_query_locate_point(
                self.owner.as_ptr(),
                &raw const point,
                feature.as_mut_ptr(),
            )
        };
        match result {
            0 => Ok(None),
            1 => {
                // SAFETY: a successful native lookup initializes every field.
                unsafe { feature.assume_init() }.decode().map(Some)
            },
            _ => Err(self.error()),
        }
    }

    /// Test closed-support intersection against another retained selected index.
    ///
    /// Both queries retain their own borrowed canonical rays. Exclusive access
    /// contains native index initialization, scratch and error state for the
    /// duration of the synchronous comparison.
    pub fn intersects(&mut self, other: &mut SelectedQuery<'_>) -> Result<bool, Vec<u8>> {
        // SAFETY: both owners were built from admitted selected cells and
        // retain their ray storage. Distinct exclusive borrows prevent aliasing;
        // the native call retains neither owner beyond this invocation.
        let result = unsafe {
            gometry_spherical_selected_query_intersects(self.owner.as_ptr(), other.owner.as_ptr())
        };
        self.boolean(result)
    }

    /// Find one closed-support contact without building another graph.
    ///
    /// Node and edge identities remain relative to their respective owners.
    /// Constructed crossing coordinates are numerical source positions.
    pub fn contact(
        &mut self,
        other: &mut SelectedQuery<'_>,
    ) -> Result<Option<SelectedContact>, Vec<u8>> {
        let mut contact = std::mem::MaybeUninit::<NativeSelectedContact>::uninit();
        // SAFETY: both owners retain their admitted rays; exclusive access
        // prevents aliasing. Native writes the complete value exactly when
        // it returns one and retains no pointer after this synchronous call.
        let result = unsafe {
            gometry_spherical_selected_query_contact(
                self.owner.as_ptr(),
                other.owner.as_ptr(),
                contact.as_mut_ptr(),
            )
        };
        match result {
            0 => Ok(None),
            1 => {
                // SAFETY: native returns one only after writing every field.
                let contact = unsafe { contact.assume_init() };
                Ok(Some(SelectedContact {
                    point: contact.point,
                    left: contact.left.decode()?,
                    right: contact.right.decode()?,
                }))
            },
            _ => Err(self.error()),
        }
    }

    /// Relate a true native spherical cell without re-encoding its vertices.
    /// Grid identity, projection and uncertainty in constructing that boundary
    /// remain with the caller; enclosure midpoints are not native vertices.
    ///
    /// # Safety
    /// Vertices are finite approximately unit directions bounding a positive-
    /// area cell in a noncrossing, interior-left loop without a closing duplicate.
    /// Adjacent pairs are non-antipodal; the count fits the native signed
    /// 32-bit namespace.
    pub unsafe fn classify_polygon(&mut self, vertices: &[Ray]) -> Result<QueryRelation, Vec<u8>> {
        // SAFETY: the caller establishes the cell-loop contract; this
        // synchronous call retains no target storage.
        let result = unsafe {
            gometry_spherical_selected_query_polygon(
                self.owner.as_ptr(),
                vertices.as_ptr(),
                vertices.len(),
            )
        };
        self.relation(result)
    }

    /// Conservative candidate filter for a degree rectangle.
    ///
    /// Unresolved denotes a candidate, not proved intersection.
    /// Interior is returned only for boundary-free Full. Other negatives use
    /// the native selected-support index's enclosing spherical rectangle,
    /// including physical pole closure.
    ///
    /// # Safety
    /// Bounds are finite `[west, south, east, north]` Greenwich/north-positive
    /// geographic degrees, with `west <= east` in `[-180,180]` and
    /// `south <= north` in `[-90,90]`.
    pub unsafe fn rectangle_candidate(
        &mut self,
        bounds: [f64; 4],
    ) -> Result<RectangleCandidateClass, Vec<u8>> {
        // SAFETY: caller admits the rectangle; native reads this array only
        // during the synchronous call.
        let result = unsafe {
            gometry_spherical_selected_query_rectangle_candidate(
                self.owner.as_ptr(),
                bounds.as_ptr(),
            )
        };
        self.candidate(result)
    }

    /// Prove exclusion or coverage through a native outer S2 cell union.
    ///
    /// Bounds are `[west, south, east, north]` Greenwich/north-positive
    /// geographic degrees. Finite ordered bounds within `[-180,180]` longitude
    /// and `[-90,90]` latitude admit closed, possibly degenerate rectangles.
    /// Other inputs return Unresolved, even for Empty or Full source.
    ///
    /// Native conversion rounds outward and preserves physical seam and pole
    /// aliases. Only unanimous exclusion or coverage of the enclosing cells
    /// proves Outside or Interior; Unresolved establishes neither intersection
    /// nor absence. This is a pruning operation, not exact rectangle membership.
    ///
    /// The synchronous call reuses this query's selected source index and
    /// retains no target storage. Native failures return diagnostic bytes;
    /// allocator exhaustion remains process-fatal.
    pub fn rectangle_enclosure(
        &mut self,
        bounds: [f64; 4],
    ) -> Result<RectangleCandidateClass, Vec<u8>> {
        // SAFETY: the live owner and four initialized doubles remain borrowed
        // through the synchronous call. Native validates all numeric inputs.
        let result = unsafe {
            gometry_spherical_selected_query_rectangle_enclosure(
                self.owner.as_ptr(),
                bounds.as_ptr(),
            )
        };
        self.candidate(result)
    }

    /// Test closed overlap with the actual latitude/longitude rectangle.
    ///
    /// Latitude boundaries are parallels, not endpoint chords. Contact at an
    /// edge, corner or physical pole counts, including degenerate rectangles.
    /// A rectangle reaching a pole retains its requested longitude wedge at
    /// other latitudes. This is overlap only, not complete rectangle coverage.
    /// Normal-arc/parallel intersections use the native binary64 latitude solve.
    /// The source index and its edge-query scratch remain operation-local.
    ///
    /// # Safety
    /// Bounds are finite `[west, south, east, north]` Greenwich/north-positive
    /// geographic degrees, with `west <= east` in `[-180,180]` and
    /// `south <= north` in `[-90,90]`.
    pub unsafe fn intersects_rectangle(&mut self, bounds: [f64; 4]) -> Result<bool, Vec<u8>> {
        // SAFETY: the caller admits these bounds. The synchronous native query
        // retains no rectangle storage and borrows this same live source index.
        let result = unsafe {
            gometry_spherical_selected_query_rectangle_intersects(
                self.owner.as_ptr(),
                bounds.as_ptr(),
            )
        };
        self.boolean(result)
    }

    /// Test complete closed coverage of a positive-area rectangle.
    ///
    /// Only occupied area can cover the rectangle. Selected area boundaries
    /// entering its open interior disprove coverage; coincident sides and
    /// corner-only touches do not. The query uses the same source index and
    /// binary64 normal-arc/parallel evaluation as rectangle overlap.
    ///
    /// # Safety
    /// Bounds define a positive-area admitted rectangle in Greenwich/north-
    /// positive geographic degrees: `-180 <= west < east <= 180` and
    /// `-90 <= south < north <= 90`. Conversion retains positive extents.
    pub unsafe fn covers_rectangle(&mut self, bounds: [f64; 4]) -> Result<bool, Vec<u8>> {
        // SAFETY: the caller admits the finite positive-area rectangle. Native
        // traversal borrows the existing selected index and retains no target.
        let result = unsafe {
            gometry_spherical_selected_query_rectangle_covers(self.owner.as_ptr(), bounds.as_ptr())
        };
        self.boolean(result)
    }

    /// Collect original-edge contacts with actual parallels and meridians.
    ///
    /// The existing source index supplies candidates. No source graph is built,
    /// re-noded or encoded. Results own their inert metadata; native scratch is
    /// copied before another mutable query call can invalidate it. Coincident
    /// source spans retain endpoint incidences; caller-known side overlap remains
    /// a property of the unchanged original carrier, not of these point samples.
    ///
    /// # Safety
    /// Bounds are finite Greenwich/north-positive degrees and define a
    /// positive-area rectangle: `-180 <= west < east <= 180` and
    /// `-90 <= south < north <= 90`. A polar parallel is a single physical
    /// point: native endpoint incidence and meridian contacts supply it, rather
    /// than an interior latitude root.
    pub unsafe fn window_contacts(
        &mut self,
        bounds: [f64; 4],
    ) -> Result<Vec<WindowContact>, Vec<u8>> {
        let mut data = std::ptr::null();
        let mut count = 0;
        // SAFETY: caller admits bounds. This exclusive query borrow keeps native
        // scratch and its borrowed source rays alive throughout the synchronous
        // call. Both output slots are exclusive initialized locals.
        let status = unsafe {
            gometry_spherical_selected_query_window_contacts(
                self.owner.as_ptr(),
                bounds.as_ptr(),
                &raw mut data,
                &raw mut count,
            )
        };
        match status {
            -1 => Err(self.error()),
            0 if count == 0 => Ok(Vec::new()),
            0 => {
                // SAFETY: the native owner lends this single initialized vector.
                // The self borrow prevents another mutable call until the copy
                // finishes; vector extent fits ptrdiff_t and hence Rust's slice
                // bound. No native pointer is retained by the decoded results.
                unsafe { std::slice::from_raw_parts(data, count) }
                    .iter()
                    .copied()
                    .map(NativeWindowContact::decode)
                    .collect()
            },
            _ => unreachable!("native source-window collection has a closed status domain"),
        }
    }

    /// Nominate original indexed edges near a closed degree window.
    ///
    /// `directions` are the represented west/south/east/north side coefficients:
    /// approximately unit `(cos,sin,0)` meridians and `(cos,0,sin)` parallels,
    /// with nonnegative parallel cosine. Their actual ratios bound nomination,
    /// alongside outward degree conversion and pole/seam closure.
    /// This reuses the conservative native cell-cover visitor. It does not classify a contact
    /// or infer endpoint identity. The caller refines the nominated existing
    /// carriers in its own represented geometry. Results copy query-owned
    /// scratch before another mutable call can invalidate it.
    ///
    /// Bounds use Greenwich/north-positive degrees with
    /// `-180 <= west <= east <= 180` and `-90 <= south <= north <= 90`.
    /// Nonfinite or out-of-domain bounds return a diagnostic.
    pub fn window_candidate_edges(
        &mut self,
        bounds: [f64; 4],
        directions: &[Ray; 4],
    ) -> Result<Vec<Edge>, Vec<u8>> {
        let mut data = std::ptr::null();
        let mut count = 0;
        // SAFETY: native validates all numeric bounds before constructing its
        // rectangle. The exclusive query borrow retains scratch and canonical
        // rays during this synchronous call; both output slots are exclusive
        // initialized locals.
        let status = unsafe {
            gometry_spherical_selected_query_window_candidate_edges(
                self.owner.as_ptr(),
                bounds.as_ptr(),
                directions.as_ptr(),
                &raw mut data,
                &raw mut count,
            )
        };
        match status {
            -1 => Err(self.error()),
            0 if count == 0 => Ok(Vec::new()),
            0 => {
                // SAFETY: native lends its one initialized edge vector, whose
                // extent fits ptrdiff_t. This exclusive borrow prevents mutation
                // until the copy completes; no native pointer escapes.
                Ok(unsafe { std::slice::from_raw_parts(data, count) }.to_vec())
            },
            _ => unreachable!("native window nominations have a closed status domain"),
        }
    }

    fn boolean(&self, result: c_int) -> Result<bool, Vec<u8>> {
        match result {
            0 => Ok(false),
            1 => Ok(true),
            -1 => Err(self.error()),
            _ => unreachable!("native Boolean queries have a closed integer result domain"),
        }
    }

    fn candidate(&self, result: c_int) -> Result<RectangleCandidateClass, Vec<u8>> {
        match result {
            0 => Ok(RectangleCandidateClass::Outside),
            1 => Ok(RectangleCandidateClass::Unresolved),
            2 => Ok(RectangleCandidateClass::Interior),
            -1 => Err(self.error()),
            _ => unreachable!("native rectangle candidates have a closed integer result domain"),
        }
    }

    fn relation(&self, result: c_int) -> Result<QueryRelation, Vec<u8>> {
        match result {
            0 => Ok(QueryRelation::Outside),
            1 => Ok(QueryRelation::Boundary),
            2 => Ok(QueryRelation::Interior),
            -1 => Err(self.error()),
            _ => unreachable!("native cell relation has a closed integer result domain"),
        }
    }

    fn error(&self) -> Vec<u8> {
        let mut count = 0;
        // SAFETY: the live query owns its initialized diagnostic string.
        let bytes =
            unsafe { gometry_spherical_selected_query_error(self.owner.as_ptr(), &raw mut count) };
        if count == 0 {
            Vec::new()
        } else {
            // SAFETY: native returned one live string's initialized byte range.
            // It is copied before any subsequent mutable query call.
            unsafe { std::slice::from_raw_parts(bytes.cast::<u8>(), count) }.to_vec()
        }
    }
}

impl Drop for SelectedQuery<'_> {
    fn drop(&mut self) {
        // SAFETY: this sole owner releases the native index before its borrow
        // of canonical ray storage can end.
        unsafe {
            gometry_spherical_selected_query_drop(self.owner.as_ptr());
        }
    }
}

/// Opaque native query pointer target.
#[repr(C)]
struct NativeSelectedQuery {
    private: [u8; 0],
}

unsafe extern "C" {
    fn gometry_spherical_selected_query(
        rays: *const Ray,
        area: *const Edge,
        area_count: usize,
        starts: *const usize,
        starts_count: usize,
        full: u8,
        lines: *const Edge,
        line_count: usize,
        points: *const u32,
        point_count: usize,
    ) -> *mut NativeSelectedQuery;
    fn gometry_spherical_selected_query_drop(owner: *mut NativeSelectedQuery);
    fn gometry_spherical_selected_query_error(
        owner: *const NativeSelectedQuery,
        count: *mut usize,
    ) -> *const c_char;
    fn gometry_spherical_selected_query_bounds_radians(
        owner: *const NativeSelectedQuery,
        bounds: *mut f64,
    ) -> c_int;
    fn gometry_spherical_selected_query_point(
        owner: *mut NativeSelectedQuery,
        point: *const Ray,
    ) -> c_int;
    fn gometry_spherical_selected_query_locate_point(
        owner: *mut NativeSelectedQuery,
        point: *const Ray,
        feature: *mut NativeSelectedFeature,
    ) -> c_int;
    fn gometry_spherical_selected_query_intersects(
        left: *mut NativeSelectedQuery,
        right: *mut NativeSelectedQuery,
    ) -> c_int;
    fn gometry_spherical_selected_query_contact(
        left: *mut NativeSelectedQuery,
        right: *mut NativeSelectedQuery,
        contact: *mut NativeSelectedContact,
    ) -> c_int;
    fn gometry_spherical_selected_query_polygon(
        owner: *mut NativeSelectedQuery,
        points: *const Ray,
        count: usize,
    ) -> c_int;
    fn gometry_spherical_selected_query_rectangle_candidate(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
    ) -> c_int;
    fn gometry_spherical_selected_query_rectangle_enclosure(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
    ) -> c_int;
    fn gometry_spherical_selected_query_rectangle_intersects(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
    ) -> c_int;
    fn gometry_spherical_selected_query_rectangle_covers(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
    ) -> c_int;
    fn gometry_spherical_selected_query_window_contacts(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
        contacts: *mut *const NativeWindowContact,
        count: *mut usize,
    ) -> c_int;
    fn gometry_spherical_selected_query_window_candidate_edges(
        owner: *mut NativeSelectedQuery,
        bounds: *const f64,
        directions: *const Ray,
        edges: *mut *const Edge,
        count: *mut usize,
    ) -> c_int;
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Degree probes with structural seam and pole aliases, not sin(pi) residues.
    fn degree_ray(longitude: f64, latitude: f64) -> Ray {
        if latitude.abs().to_bits() == 90.0_f64.to_bits() {
            return Ray {
                coordinates: [0.0, 0.0, latitude.signum()],
            };
        }
        let (sin_lon, cos_lon) = if longitude.abs().to_bits() == 180.0_f64.to_bits() {
            (0.0, -1.0)
        } else {
            longitude.to_radians().sin_cos()
        };
        let (sin_lat, cos_lat) = latitude.to_radians().sin_cos();
        Ray {
            coordinates: [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat],
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn compact_rectangle_enclosure_excludes_north_and_reuses_selected_support() {
        let rays = [degree_ray(0.0, 90.0), degree_ray(-122.0, 0.0)];
        // SAFETY: distinct isolated unit rays, with indices into retained storage.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &[], &[0, 1]) }.unwrap();
        let bounds = query.bounds_radians();
        let san_francisco = [-122.50, 37.70, -122.40, 37.80];
        // SAFETY: this positive-area window has canonical finite degree bounds.
        let candidate = unsafe { query.rectangle_candidate(san_francisco) }.unwrap();
        assert_eq!(
            candidate,
            RectangleCandidateClass::Unresolved,
            "the pole-closed source rectangle alone cannot prune this window"
        );
        assert_eq!(
            query.rectangle_enclosure(san_francisco).unwrap(),
            RectangleCandidateClass::Outside,
            "the compact local cover excludes both north and equatorial source"
        );
        for window in [[-140.0, 89.9, -139.0, 90.0], [-122.0, 0.0, -122.0, 0.0], [
            -180.0, -90.0, 180.0, 90.0,
        ]] {
            assert_eq!(
                query.rectangle_enclosure(window).unwrap(),
                RectangleCandidateClass::Unresolved,
                "point support meets but cannot cover the outer cells: {window:?}"
            );
        }
        for (node, ray) in rays.into_iter().enumerate() {
            // SAFETY: these are the original retained canonical unit directions.
            let located = unsafe { query.locate_source_point(ray) }.unwrap();
            assert_eq!(
                located,
                Some(SelectedContactFeature::Node(u32::try_from(node).unwrap()))
            );
        }
        assert_eq!(query.bounds_radians(), bounds);
        assert_eq!(
            query.rectangle_enclosure(san_francisco).unwrap(),
            RectangleCandidateClass::Outside
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn rectangle_enclosures_retain_closed_face_seam_pole_and_degenerate_contacts() {
        for [west, south, east, north] in [
            [-122.50, 37.70, -122.40, 37.80],
            [44.99, -0.01, 45.01, 0.01],
            [44.99, 35.25, 45.01, 35.28],
            [179.99, -0.01, 180.0, 0.01],
            [-180.0, -0.01, -179.99, 0.01],
            [180.0, 0.0, 180.0, 0.0],
            [-180.0, 0.0, -180.0, 0.0],
            [180.0_f64.next_down(), 0.0, 180.0, 0.0],
            [-180.0, 0.0, (-180.0_f64).next_up(), 0.0],
            [13.0, 90.0, 17.0, 90.0],
            [-42.0, -90.0, -40.0, -89.9],
            [45.0, -1.0, 45.0, 1.0],
            [-1.0, 0.0, 1.0, 0.0],
            [-180.0, -90.0, 180.0, 90.0],
        ] {
            let window = [west, south, east, north];
            for (longitude, latitude) in [
                (west, south),
                (west, north),
                (east, south),
                (east, north),
                (west.midpoint(east), south.midpoint(north)),
            ] {
                let rays = [degree_ray(longitude, latitude)];
                // SAFETY: one isolated finite unit probe in retained storage.
                let mut query =
                    unsafe { SelectedQuery::build(&rays, &[], &[0], false, &[], &[0]) }.unwrap();
                assert_eq!(
                    query.rectangle_enclosure(window).unwrap(),
                    RectangleCandidateClass::Unresolved,
                    "outer cover {window:?} must retain ({longitude}, {latitude})"
                );
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn rectangle_enclosure_proves_area_interior_without_reclassifying_contact() {
        let rays = [
            degree_ray(0.0, 0.0),
            Ray {
                coordinates: [0.0, 1.0, 0.0],
            },
            degree_ray(0.0, 90.0),
        ];
        let boundary = [
            Edge { endpoints: [0, 1] },
            Edge { endpoints: [1, 2] },
            Edge { endpoints: [2, 0] },
        ];
        // SAFETY: exact axes bound the positive octant in an interior-left
        // noncrossing loop; all indices name the retained unit ray storage.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &boundary, &[0, 3], false, &[], &[]) }.unwrap();
        assert_eq!(
            query.rectangle_enclosure([35.0, 30.0, 36.0, 31.0]).unwrap(),
            RectangleCandidateClass::Interior
        );
        assert_eq!(
            query
                .rectangle_enclosure([-145.0, -35.0, -144.0, -34.0])
                .unwrap(),
            RectangleCandidateClass::Outside
        );
        for window in [[-0.01, 30.0, 0.01, 31.0], [-0.01, 30.0, 0.0, 31.0]] {
            assert_eq!(
                query.rectangle_enclosure(window).unwrap(),
                RectangleCandidateClass::Unresolved,
                "crossing or touching the closed meridian is neither proof: {window:?}"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn invalid_enclosures_stay_unresolved_before_full_empty_shortcuts() {
        // SAFETY: Empty and Full need no source rays or selected boundaries.
        let mut empty = unsafe { SelectedQuery::build(&[], &[], &[0], false, &[], &[]) }.unwrap();
        // SAFETY: boundary-free Full has an empty retained ray borrow.
        let mut full = unsafe { SelectedQuery::build(&[], &[], &[0], true, &[], &[]) }.unwrap();
        for (query, valid) in [
            (&mut empty, RectangleCandidateClass::Outside),
            (&mut full, RectangleCandidateClass::Interior),
        ] {
            for invalid in [
                [f64::NAN, 0.0, 1.0, 1.0],
                [0.0, 0.0, f64::INFINITY, 1.0],
                [1.0, 0.0, 0.0, 1.0],
                [0.0, 1.0, 1.0, 0.0],
                [-181.0, 0.0, 0.0, 1.0],
                [0.0, -91.0, 1.0, 0.0],
                [0.0, 0.0, 181.0, 1.0],
                [0.0, 0.0, 1.0, 91.0],
            ] {
                assert_eq!(
                    query.rectangle_enclosure(invalid).unwrap(),
                    RectangleCandidateClass::Unresolved,
                    "{invalid:?}"
                );
            }
            for window in [[-180.0, -90.0, 180.0, 90.0], [0.0, 0.0, 0.0, 0.0]] {
                assert_eq!(query.rectangle_enclosure(window).unwrap(), valid);
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn selected_bounds_enclose_wrapped_curves_interior_extrema_and_poles() {
        let ray = |longitude: f64, latitude: f64| {
            let (sin_lon, cos_lon) = longitude.to_radians().sin_cos();
            let (sin_lat, cos_lat) = latitude.to_radians().sin_cos();
            Ray {
                coordinates: [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat],
            }
        };
        let edges = [Edge { endpoints: [0, 1] }];
        let wrapped = [ray(170.0, 0.0), ray(-170.0, 0.0)];
        // SAFETY: retained unit rays and admitted indices form one minor arc.
        let wrapped =
            unsafe { SelectedQuery::build(&wrapped, &[], &[0], false, &edges, &[]) }.unwrap();
        let [west, south, east, north] = wrapped.bounds_radians().unwrap();
        assert!(west > east, "a seam-crossing enclosure remains wrapped");
        assert!(west <= 170.0_f64.to_radians());
        assert!(east >= (-170.0_f64).to_radians());
        assert!(south <= 0.0 && north >= 0.0);

        let bowed = [ray(-60.0, 60.0), ray(60.0, 60.0)];
        // SAFETY: retained unit rays form one non-antipodal minor arc.
        let bowed = unsafe { SelectedQuery::build(&bowed, &[], &[0], false, &edges, &[]) }.unwrap();
        assert!(
            bowed.bounds_radians().unwrap()[3] > 70.0_f64.to_radians(),
            "the arc reaches above 70 degrees between its 60-degree endpoints"
        );

        let polar = [
            Ray {
                coordinates: [1.0, 0.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 0.0, 1.0],
            },
        ];
        // SAFETY: the exact unit axes and indices form one closed minor arc.
        let polar = unsafe { SelectedQuery::build(&polar, &[], &[0], false, &edges, &[]) }.unwrap();
        let [west, _, east, north] = polar.bounds_radians().unwrap();
        assert_eq!(west, -std::f64::consts::PI);
        assert_eq!(east, std::f64::consts::PI);
        assert_eq!(north, std::f64::consts::FRAC_PI_2);
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn selected_bounds_keep_empty_and_full_distinct() {
        // SAFETY: Empty and Full need no rays or indexed boundaries.
        let empty = unsafe { SelectedQuery::build(&[], &[], &[0], false, &[], &[]) }.unwrap();
        // SAFETY: boundary-free Full retains an empty ray borrow.
        let full = unsafe { SelectedQuery::build(&[], &[], &[0], true, &[], &[]) }.unwrap();
        assert_eq!(empty.bounds_radians(), None);
        assert_eq!(
            full.bounds_radians(),
            Some([
                -std::f64::consts::PI,
                -std::f64::consts::FRAC_PI_2,
                std::f64::consts::PI,
                std::f64::consts::FRAC_PI_2,
            ])
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn selected_bounds_follow_a_cube_seam_parcel_and_its_complement() {
        let ray = |longitude: f64, latitude: f64| {
            let (sin_lon, cos_lon) = longitude.to_radians().sin_cos();
            let (sin_lat, cos_lat) = latitude.to_radians().sin_cos();
            Ray {
                coordinates: [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat],
            }
        };
        let rays = [
            ray(44.0, -0.5),
            ray(46.0, -0.5),
            ray(46.0, 0.5),
            ray(44.0, 0.5),
        ];
        let edges = [
            Edge { endpoints: [0, 1] },
            Edge { endpoints: [1, 2] },
            Edge { endpoints: [2, 3] },
            Edge { endpoints: [3, 0] },
        ];
        // SAFETY: admitted unit rays and the closed CCW minor-arc boundary
        // define the parcel's left interior and remain borrowed by the query.
        let parcel =
            unsafe { SelectedQuery::build(&rays, &edges, &[0, 4], false, &[], &[]) }.unwrap();
        let [west, south, east, north] = parcel.bounds_radians().unwrap();
        assert!(west > 0.0 && east < std::f64::consts::FRAC_PI_2);
        assert!(south > -std::f64::consts::FRAC_PI_4);
        assert!(north < std::f64::consts::FRAC_PI_4);
        assert!(west < std::f64::consts::FRAC_PI_4 && east > std::f64::consts::FRAC_PI_4);
        assert!(south < 0.0 && north > 0.0);

        let mixed_rays = [rays[0], rays[1], rays[2], rays[3], ray(120.0, -40.0)];
        // SAFETY: the same parcel and the admitted point index borrow unit rays
        // from mixed_rays for the whole query lifetime.
        let mixed = unsafe { SelectedQuery::build(&mixed_rays, &edges, &[0, 4], false, &[], &[4]) }
            .unwrap();
        let [_, mixed_south, mixed_east, _] = mixed.bounds_radians().unwrap();
        assert!(mixed_south < -std::f64::consts::FRAC_PI_6);
        assert!(mixed_east > std::f64::consts::FRAC_PI_2);

        let mut reversed = edges.map(|edge| Edge {
            endpoints: [edge.endpoints[1], edge.endpoints[0]],
        });
        reversed.reverse();
        // SAFETY: reversing the same boundary selects its large left complement;
        // the original borrowed rays still outlive this query.
        let complement =
            unsafe { SelectedQuery::build(&rays, &reversed, &[0, 4], false, &[], &[]) }.unwrap();
        assert_eq!(
            complement.bounds_radians(),
            Some([
                -std::f64::consts::PI,
                -std::f64::consts::FRAC_PI_2,
                std::f64::consts::PI,
                std::f64::consts::FRAC_PI_2,
            ])
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn input_locations_retain_canonical_nodes_and_directed_span_identity() {
        let rays = [
            Ray {
                coordinates: [0.0, 1.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 0.0, 1.0],
            },
            Ray {
                coordinates: [1.0, 0.0, 0.0],
            },
        ];
        let lines = [Edge { endpoints: [2, 0] }];
        // SAFETY: admitted unit rays form a non-antipodal minor arc and one
        // isolated point outside it; all indices name the retained ray owner.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[1]) }.unwrap();
        let diagonal = std::f64::consts::FRAC_1_SQRT_2;
        for (coordinates, expected) in [
            ([1.0, 0.0, 0.0], Some(SelectedContactFeature::Node(2))),
            ([0.0, 1.0, 0.0], Some(SelectedContactFeature::Node(0))),
            ([0.0, 0.0, 1.0], Some(SelectedContactFeature::Node(1))),
            (
                [diagonal, diagonal, 0.0],
                Some(SelectedContactFeature::Edge([2, 0])),
            ),
            ([-1.0, 0.0, 0.0], None),
        ] {
            let point = Ray { coordinates };
            // SAFETY: every case supplies a finite approximately unit input.
            let feature = unsafe { query.locate_source_point(point) }.unwrap();
            assert_eq!(feature, expected, "input {coordinates:?}");
            // SAFETY: the same admitted point also exercises Boolean membership.
            let covered = unsafe { query.covers_point(point) }.unwrap();
            assert_eq!(covered, expected.is_some(), "input {coordinates:?}");
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn input_locations_distinguish_area_interior_boundary_full_and_empty() {
        let rays = [
            Ray {
                coordinates: [1.0, 0.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 1.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 0.0, 1.0],
            },
        ];
        let boundary = [
            Edge { endpoints: [0, 1] },
            Edge { endpoints: [1, 2] },
            Edge { endpoints: [2, 0] },
        ];
        // SAFETY: the positive octant is a closed, noncrossing interior-left
        // boundary, with admitted indices and retained unit rays.
        let mut area =
            unsafe { SelectedQuery::build(&rays, &boundary, &[0, 3], false, &[], &[]) }.unwrap();
        let unit = 1.0 / 3.0_f64.sqrt();
        for (coordinates, expected) in [
            ([unit, unit, unit], Some(SelectedContactFeature::Interior)),
            ([1.0, 0.0, 0.0], Some(SelectedContactFeature::Node(0))),
            (
                [
                    std::f64::consts::FRAC_1_SQRT_2,
                    std::f64::consts::FRAC_1_SQRT_2,
                    0.0,
                ],
                Some(SelectedContactFeature::Edge([0, 1])),
            ),
            ([-unit, -unit, -unit], None),
        ] {
            // SAFETY: the cases supply finite approximately unit directions.
            let located = unsafe { area.locate_source_point(Ray { coordinates }) }.unwrap();
            assert_eq!(located, expected, "input {coordinates:?}");
        }
        // SAFETY: Empty and Full have no indexed boundary or point identities.
        let mut empty = unsafe { SelectedQuery::build(&[], &[], &[0], false, &[], &[]) }.unwrap();
        // SAFETY: Full has no boundary; its ray borrow is empty.
        let mut full = unsafe { SelectedQuery::build(&[], &[], &[0], true, &[], &[]) }.unwrap();
        let point = rays[0];
        // SAFETY: the original octant node is an exact unit direction.
        let empty_located = unsafe { empty.locate_source_point(point) }.unwrap();
        assert_eq!(empty_located, None);
        // SAFETY: the same admitted direction belongs to boundary-free Full.
        let full_located = unsafe { full.locate_source_point(point) }.unwrap();
        assert_eq!(full_located, Some(SelectedContactFeature::Interior));
    }

    #[test]
    fn numerical_endpoint_weights_do_not_establish_retained_node_identity() {
        for weights in [[1.0, 0.0], [0.0, 1.0]] {
            let raw = NativeWindowContact {
                edge: Edge { endpoints: [3, 7] },
                weights,
                coordinates: [20.0, 10.0],
                sides: 2,
                endpoint: 0,
                coincident_sides: 0,
            };
            let contact = raw.decode().unwrap();
            assert!(
                matches!(contact.site, WindowContactSite::Edge { weights: decoded } if decoded.map(f64::to_bits) == weights.map(f64::to_bits))
            );
            assert_eq!(contact.edge, [3, 7]);
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn source_window_contacts_outlive_query_scratch_without_endpoint_inference() {
        let contacts = {
            let rays = [-10.0_f64, 10.0].map(|latitude| {
                let (sine, cosine) = latitude.to_radians().sin_cos();
                Ray {
                    coordinates: [cosine, 0.0, sine],
                }
            });
            let lines = [Edge { endpoints: [0, 1] }];
            // SAFETY: finite approximately unit rays, one non-antipodal edge,
            // no area/point buffers, and all borrowed rays outlive the query.
            let mut query =
                unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
            // SAFETY: positive-area, finite nonpolar Greenwich degree window.
            let contacts = unsafe { query.window_contacts([-1.0, -5.0, 1.0, 5.0]) }.unwrap();
            // A subsequent mutable query may invalidate native contact scratch.
            // SAFETY: this exact finite unit direction stays borrowed through call.
            let covered = unsafe {
                query.covers_point(Ray {
                    coordinates: [1.0, 0.0, 0.0],
                })
            }
            .unwrap();
            assert!(covered);
            contacts
        };
        assert_eq!(contacts.len(), 2);
        let mut contacts = contacts;
        contacts.sort_unstable_by(|a, b| a.coordinates[1].total_cmp(&b.coordinates[1]));
        for (contact, (latitude, side)) in contacts.into_iter().zip([(-5.0, 2), (5.0, 8)]) {
            assert_eq!(contact.coordinates, [0.0, latitude]);
            assert_eq!(contact.sides, side);
            let WindowContactSite::Edge { weights } = contact.site else {
                panic!("an interior root must not become a retained endpoint");
            };
            assert_eq!(contact.edge, [0, 1]);
            assert!(
                weights
                    .into_iter()
                    .all(|weight| weight > 0.0 && weight < 1.0)
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn conservative_window_edge_nominations_are_owned_and_remain_separate_from_contacts() {
        let sides = |[west, south, east, north]: [f64; 4]| {
            [
                degree_ray(west, 0.0),
                degree_ray(0.0, south),
                degree_ray(east, 0.0),
                degree_ray(0.0, north),
            ]
        };
        let rays = [degree_ray(-10.0, 0.0), degree_ray(10.0, 0.0)];
        let lines = [Edge { endpoints: [0, 1] }];
        // SAFETY: admitted unit rays and one existing minor arc remain borrowed
        // until the operation-local native index is dropped.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
        let nearby = query
            .window_candidate_edges([-1.0, -1.0, 1.0, 1.0], &sides([-1.0, -1.0, 1.0, 1.0]))
            .unwrap();
        assert!(nearby.iter().any(|edge| edge.endpoints == [0, 1]));
        let distant = query
            .window_candidate_edges([170.0, -1.0, 179.0, 1.0], &sides([170.0, -1.0, 179.0, 1.0]))
            .unwrap();
        assert!(distant.is_empty());
        drop(
            query
                .window_candidate_edges([f64::NAN, -1.0, 1.0, 1.0], &sides([-1.0, -1.0, 1.0, 1.0]))
                .unwrap_err(),
        );
        let mut invalid = sides([-1.0, -1.0, 1.0, 1.0]);
        invalid[1].coordinates[2] = f64::NAN;
        drop(
            query
                .window_candidate_edges([-1.0, -1.0, 1.0, 1.0], &invalid)
                .unwrap_err(),
        );
        assert!(
            query
                .window_candidate_edges([-1.0, -1.0, 1.0, 1.0], &sides([-1.0, -1.0, 1.0, 1.0]))
                .unwrap()
                .iter()
                .any(|edge| edge.endpoints == [0, 1]),
            "a rejected call leaves the prepared owner reusable"
        );
        drop(query);
        assert!(
            nearby.iter().any(|edge| edge.endpoints == [0, 1]),
            "later calls and owner destruction cannot invalidate copied edge identities"
        );
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn represented_parallel_sides_nominate_an_actual_near_tangent_carrier() {
        let rays = [-1.0, 1.0].map(|sign| Ray {
            coordinates: [0.5, sign * std::f64::consts::FRAC_1_SQRT_2, 0.5],
        });
        let lines = [Edge { endpoints: [0, 1] }];
        // SAFETY: the two approximately unit rays define one minor arc on z=x.
        // All index input buffers outlive this synchronous borrowed owner.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
        let directions = [
            degree_ray(-0.01, 0.0),
            Ray {
                coordinates: [
                    std::f64::consts::FRAC_1_SQRT_2,
                    0.0,
                    std::f64::consts::FRAC_1_SQRT_2,
                ],
            },
            degree_ray(0.01, 0.0),
            degree_ray(0.0, 46.0),
        ];
        // The represented lower parallel has z/r=1, tangent to z=x at y=0.
        // First distinguish coefficient authority from presentation labels,
        // then exercise the ordinary one-ulp-above tangent degree nomination.
        for south in [60.0, 45.0_f64.next_up()] {
            let edges = query
                .window_candidate_edges([-0.01, south, 0.01, 61.0], &directions)
                .unwrap();
            assert!(
                edges.iter().any(|edge| edge.endpoints == [0, 1]),
                "represented side enclosure cannot omit its tangent carrier"
            );
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn source_window_endpoint_contacts_retain_explicit_original_node_identity() {
        let rays = [
            Ray {
                coordinates: [1.0, 0.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 1.0, 0.0],
            },
        ];
        let lines = [Edge { endpoints: [0, 1] }];
        // SAFETY: exact finite unit rays form one minor arc; edge/CSR buffers
        // are admitted and the ray owner outlives this query.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
        // SAFETY: finite positive-area window with nonpolar latitude bounds.
        let contacts = unsafe { query.window_contacts([0.0, -5.0, 90.0, 5.0]) }.unwrap();
        assert_eq!(contacts.len(), 2);
        assert!(contacts.iter().any(
            |contact| matches!(contact.site, WindowContactSite::Node(0)) && contact.sides == 1
        ));
        assert!(contacts.iter().any(
            |contact| matches!(contact.site, WindowContactSite::Node(1)) && contact.sides == 4
        ));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn represented_equator_contacts_keep_whole_curve_and_endpoint_sides_consistent() {
        let rays = [
            Ray {
                coordinates: [1.0, 0.0, 0.0],
            },
            Ray {
                coordinates: [0.0, 1.0, 0.0],
            },
        ];
        let lines = [Edge { endpoints: [0, 1] }];
        // SAFETY: exact unit axes and admitted indices supply a quarter equator;
        // the immutable ray owner outlives the borrowed native query.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
        let smallest = f64::from_bits(1);
        for (window, side) in [
            ([0.0, -smallest, 90.0, 1.0], 2),
            ([0.0, -1.0, 90.0, smallest], 8),
        ] {
            // SAFETY: finite positive-area windows stay within the native
            // degree domain; each near-zero side is represented at zero radians.
            let contacts = unsafe { query.window_contacts(window) }.unwrap();
            for node in [0, 1] {
                let contact = contacts
                    .iter()
                    .find(|contact| {
                        matches!(contact.site, WindowContactSite::Node(found) if found == node)
                    })
                    .expect("both admitted source endpoints remain native contacts");
                assert_ne!(contact.sides & side, 0);
                assert_ne!(contact.coincident_sides & side, 0);
            }
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn polar_window_contacts_keep_the_native_pole_and_the_nonpolar_parallel_cut() {
        for sign in [-1.0_f64, 1.0] {
            let latitude = sign * 80.0_f64.to_radians();
            let rays = [
                Ray {
                    coordinates: [latitude.cos(), 0.0, latitude.sin()],
                },
                Ray {
                    coordinates: [0.0, 0.0, sign],
                },
            ];
            let lines = [Edge { endpoints: [0, 1] }];
            // SAFETY: finite unit rays name one minor native arc; the edge
            // indices and empty area/point buffers borrow these same live rays.
            let mut query =
                unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
            let (south, north, pole_side, parallel_side) = if sign > 0.0 {
                (85.0, 90.0, 8, 2)
            } else {
                (-90.0, -85.0, 2, 8)
            };
            // SAFETY: this finite positive-area rectangle includes its polar
            // boundary; the native owner retains the pole as endpoint identity
            // and does not attempt to solve a degenerate polar latitude root.
            let contacts = unsafe { query.window_contacts([-10.0, south, 10.0, north]) }.unwrap();
            assert!(contacts.iter().any(|contact| {
                matches!(contact.site, WindowContactSite::Node(1)) && contact.sides & pole_side != 0
            }));
            assert!(contacts.iter().any(|contact| {
                matches!(contact.site, WindowContactSite::Edge { .. })
                    && contact.coordinates[1].to_bits() == (sign * 85.0).to_bits()
                    && contact.sides & parallel_side != 0
            }));
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn polar_wedge_keeps_an_interior_pole_contact_without_widening_its_parallel() {
        for sign in [-1.0_f64, 1.0] {
            let endpoint_latitude = sign * 80.0_f64.to_radians();
            let endpoint_pole = [
                Ray {
                    coordinates: [endpoint_latitude.cos(), 0.0, endpoint_latitude.sin()],
                },
                Ray {
                    coordinates: [0.0, 0.0, sign],
                },
            ];
            let lines = [Edge { endpoints: [0, 1] }];
            // SAFETY: these finite unit rays form one minor meridian arc whose
            // true source endpoint is the physical pole.
            let mut query =
                unsafe { SelectedQuery::build(&endpoint_pole, &[], &[0], false, &lines, &[]) }
                    .unwrap();
            let (south, north, pole_latitude, pole_side) = if sign > 0.0 {
                (85.0, 90.0, 90.0, 8)
            } else {
                (-90.0, -85.0, -90.0, 2)
            };
            // Its canonical native longitude is 0, outside this requested
            // wedge, but the physical pole endpoint belongs to both meridians.
            // SAFETY: this is a finite positive-area closed-pole rectangle.
            let contacts = unsafe { query.window_contacts([40.0, south, 50.0, north]) }.unwrap();
            assert_eq!(contacts.len(), 1);
            assert_eq!(contacts[0].edge, [0, 1]);
            assert_eq!(contacts[0].coordinates, [40.0, pole_latitude]);
            assert_eq!(contacts[0].sides, 1 | 4 | pole_side);
            assert!(matches!(contacts[0].site, WindowContactSite::Node(1)));

            // A latitude range containing both poles reports only the actual
            // endpoint's parallel side; the opposite polar side is not incident.
            // SAFETY: this is a finite positive-area full-latitude wedge.
            let contacts = unsafe { query.window_contacts([40.0, -90.0, 50.0, 90.0]) }.unwrap();
            assert_eq!(contacts.len(), 1);
            assert_eq!(contacts[0].edge, [0, 1]);
            assert_eq!(contacts[0].coordinates, [40.0, pole_latitude]);
            assert_eq!(contacts[0].sides, 1 | 4 | pole_side);
            assert!(matches!(contacts[0].site, WindowContactSite::Node(1)));

            let interior_pole_arc = [
                Ray {
                    coordinates: [0.0, -0.6, sign * 0.8],
                },
                Ray {
                    coordinates: [0.0, 0.6, sign * 0.8],
                },
            ];
            let lines = [Edge { endpoints: [0, 1] }];
            // SAFETY: these finite unit rays define one non-antipodal minor arc
            // through the physical pole; its source IDs are retained unchanged.
            let mut query =
                unsafe { SelectedQuery::build(&interior_pole_arc, &[], &[0], false, &lines, &[]) }
                    .unwrap();
            // The physical pole belongs to every longitude wedge, although its
            // canonical native longitude is zero. It is an interior source-edge
            // contact, not an endpoint node.
            // SAFETY: this is a finite positive-area closed-pole rectangle.
            let contacts = unsafe { query.window_contacts([40.0, south, 50.0, north]) }.unwrap();
            assert_eq!(contacts.len(), 2, "one contact for each wedge meridian");
            for (contact, (longitude, meridian_side)) in
                contacts.iter().zip([(40.0, 1_u8), (50.0, 4_u8)])
            {
                assert_eq!(contact.edge, [0, 1]);
                assert_eq!(contact.coordinates, [longitude, pole_latitude]);
                assert_eq!(contact.sides, meridian_side | pole_side);
                let WindowContactSite::Edge { weights } = contact.site else {
                    panic!("an interior pole contact must not acquire endpoint identity");
                };
                assert!(weights.iter().all(|weight| *weight > 0.0 && *weight < 1.0));
            }

            // The same interior source pole in a full-latitude window must not
            // acquire the opposite pole's side bit or its publication latitude.
            // SAFETY: this is a finite positive-area full-latitude wedge.
            let contacts = unsafe { query.window_contacts([40.0, -90.0, 50.0, 90.0]) }.unwrap();
            assert_eq!(contacts.len(), 2, "one contact for each wedge meridian");
            for (contact, (longitude, meridian_side)) in
                contacts.iter().zip([(40.0, 1_u8), (50.0, 4_u8)])
            {
                assert_eq!(contact.edge, [0, 1]);
                assert_eq!(contact.coordinates, [longitude, pole_latitude]);
                assert_eq!(contact.sides, meridian_side | pole_side);
                assert!(matches!(contact.site, WindowContactSite::Edge { .. }));
            }

            // A separate nonpolar edge on meridian zero crosses latitude 85,
            // but that crossing is outside the [40,50] wedge. Pole closure must
            // not widen the whole lower-latitude parallel.
            let latitudes = if sign > 0.0 {
                [80.0_f64, 88.0]
            } else {
                [-80.0_f64, -88.0]
            };
            let rays = latitudes.map(|latitude| {
                let (sin_latitude, cos_latitude) = latitude.to_radians().sin_cos();
                Ray {
                    coordinates: [cos_latitude, 0.0, sin_latitude],
                }
            });
            // SAFETY: finite unit rays define one meridian minor arc.
            let mut query =
                unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
            // SAFETY: finite positive-area wedge includes both closed poles.
            let outside_contacts =
                unsafe { query.window_contacts([40.0, -90.0, 50.0, 90.0]) }.unwrap();
            assert!(outside_contacts.is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn source_window_parallel_tangency_keeps_one_contact_and_both_real_crossings() {
        let unit = 1.0 / 3.0_f64.sqrt();
        for sign in [-1.0_f64, 1.0] {
            // The exact plane x = sign*z intersects longitude zero at latitude
            // sign*45 degrees. Equal components retain this native plane even
            // when independently rounded sine and normalization disagree.
            let rays = [-unit, unit].map(|y| Ray {
                coordinates: [unit, y, sign * unit],
            });
            let lines = [Edge { endpoints: [0, 1] }];
            // SAFETY: finite approximately unit rays define a non-antipodal
            // minor arc; indices borrow these same live endpoint buffers.
            let mut query =
                unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
            let window = |latitude: f64| {
                if sign > 0.0 {
                    [-70.0, latitude, 70.0, 80.0]
                } else {
                    [-70.0, -80.0, 70.0, -latitude]
                }
            };
            // SAFETY: finite positive-area nonpolar degree windows.
            let tangent = unsafe { query.window_contacts(window(45.0)) }.unwrap();
            assert_eq!(tangent.len(), 1, "one actual angular tangent");
            assert_eq!(tangent[0].coordinates, [0.0, sign * 45.0]);
            assert_eq!(tangent[0].edge, [0, 1]);
            assert_eq!(tangent[0].sides, if sign > 0.0 { 2 } else { 8 });
            let WindowContactSite::Edge { weights } = tangent[0].site else {
                panic!("an interior tangent has no original endpoint identity");
            };
            assert_eq!(weights, [0.5, 0.5]);
            // SAFETY: the lower parallel intersects both halves of this same
            // admitted native arc inside the finite longitude window.
            let crossings = unsafe { query.window_contacts(window(44.0)) }.unwrap();
            assert_eq!(crossings.len(), 2, "both genuine crossings remain");
            assert!(crossings.iter().any(|contact| contact.coordinates[0] < 0.0));
            assert!(crossings.iter().any(|contact| contact.coordinates[0] > 0.0));
            for contact in crossings {
                assert_eq!(contact.coordinates[1], sign * 44.0);
                assert_eq!(contact.sides, if sign > 0.0 { 2 } else { 8 });
                let WindowContactSite::Edge { weights } = contact.site else {
                    panic!("a genuine interior crossing has no endpoint identity");
                };
                assert!(weights.iter().all(|&weight| weight > 0.0 && weight < 1.0));
            }
            // SAFETY: this finite positive-area window is beyond the actual
            // angular maximum/minimum of the retained native arc.
            let beyond_contacts = unsafe { query.window_contacts(window(46.0)) }.unwrap();
            assert!(beyond_contacts.is_empty());
        }
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn source_window_literal_parallel_ends_are_not_resolved_again_as_interior_roots() {
        let rays = [-5.0_f64, 5.0].map(|latitude| {
            let (sine, cosine) = latitude.to_radians().sin_cos();
            Ray {
                coordinates: [cosine, 0.0, sine],
            }
        });
        let lines = [Edge { endpoints: [0, 1] }];
        // SAFETY: finite unit rays form one minor arc; all borrowed rays remain
        // alive throughout the query and the edge/chain columns are admitted.
        let mut query =
            unsafe { SelectedQuery::build(&rays, &[], &[0], false, &lines, &[]) }.unwrap();
        // SAFETY: this finite positive-area degree window has nonpolar bounds.
        let contacts = unsafe { query.window_contacts([-1.0, -5.0, 1.0, 5.0]) }.unwrap();
        assert_eq!(contacts.len(), 2);
        assert!(contacts.iter().any(|contact| {
            matches!(contact.site, WindowContactSite::Node(0)) && contact.sides == 2
        }));
        assert!(contacts.iter().any(|contact| {
            matches!(contact.site, WindowContactSite::Node(1)) && contact.sides == 8
        }));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn retained_indexes_intersect_as_closed_support() {
        let ray = |longitude: f64, latitude: f64| {
            let (sin_lon, cos_lon) = longitude.to_radians().sin_cos();
            let (sin_lat, cos_lat) = latitude.to_radians().sin_cos();
            Ray {
                coordinates: [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat],
            }
        };
        let horizontal = [ray(-10.0, 0.0), ray(10.0, 0.0)];
        let vertical = [ray(0.0, -10.0), ray(0.0, 10.0)];
        let distant = [ray(40.0, -10.0), ray(40.0, 10.0)];
        let overlap = [ray(0.0, 0.0), ray(20.0, 0.0)];
        let collinear_gap = [ray(20.0, 0.0), ray(30.0, 0.0)];
        let endpoint = [horizontal[1]];
        let edge = [Edge { endpoints: [0, 1] }];
        let vertical_edge = [Edge { endpoints: [1, 0] }];
        let starts = [0];
        let octant = [ray(0.0, 0.0), ray(90.0, 0.0), ray(0.0, 90.0)];
        let boundary = [
            Edge { endpoints: [0, 1] },
            Edge { endpoints: [1, 2] },
            Edge { endpoints: [2, 0] },
        ];
        let interior = [ray(45.0, 35.0)];

        // SAFETY: all rays are unit directions; each index names its own
        // buffers and the nondegenerate lines are minor arcs.
        let mut horizontal =
            unsafe { SelectedQuery::build(&horizontal, &[], &starts, false, &edge, &[]) }.unwrap();
        // SAFETY: this line uses the same admitted minor-arc construction.
        let mut vertical =
            unsafe { SelectedQuery::build(&vertical, &[], &starts, false, &vertical_edge, &[]) }
                .unwrap();
        // SAFETY: this line uses the same admitted minor-arc construction.
        let mut distant =
            unsafe { SelectedQuery::build(&distant, &[], &starts, false, &edge, &[]) }.unwrap();
        // SAFETY: this line uses the same admitted minor-arc construction.
        let mut overlap =
            unsafe { SelectedQuery::build(&overlap, &[], &starts, false, &edge, &[]) }.unwrap();
        // SAFETY: this line uses the same admitted minor-arc construction.
        let mut collinear_gap =
            unsafe { SelectedQuery::build(&collinear_gap, &[], &starts, false, &edge, &[]) }
                .unwrap();
        // SAFETY: index zero identifies the admitted endpoint ray.
        let mut endpoint =
            unsafe { SelectedQuery::build(&endpoint, &[], &starts, false, &[], &[0]) }.unwrap();
        // SAFETY: empty support has no rays, edges or point indices.
        let mut empty =
            unsafe { SelectedQuery::build(&[], &[], &starts, false, &[], &[]) }.unwrap();
        // SAFETY: Full has no area edges or point indices.
        let mut full = unsafe { SelectedQuery::build(&[], &[], &starts, true, &[], &[]) }.unwrap();
        // SAFETY: Full has no area edges or point indices.
        let mut other_full =
            unsafe { SelectedQuery::build(&[], &[], &starts, true, &[], &[]) }.unwrap();
        // SAFETY: the oriented octant is one closed noncrossing selected
        // boundary, and the interior point is a valid isolated site.
        let mut octant =
            unsafe { SelectedQuery::build(&octant, &boundary, &[0, 3], false, &[], &[]) }.unwrap();
        // SAFETY: index zero identifies the admitted interior ray.
        let mut interior =
            unsafe { SelectedQuery::build(&interior, &[], &starts, false, &[], &[0]) }.unwrap();

        assert!(horizontal.intersects(&mut vertical).unwrap());
        let crossing = horizontal.contact(&mut vertical).unwrap().unwrap();
        assert_eq!(crossing.left, SelectedContactFeature::Edge([0, 1]));
        assert_eq!(crossing.right, SelectedContactFeature::Edge([1, 0]));
        assert!((crossing.point.coordinates[0] - 1.0).abs() < 1e-14);
        assert!(crossing.point.coordinates[1].abs() < 1e-14);
        assert!(crossing.point.coordinates[2].abs() < 1e-14);
        let reversed = vertical.contact(&mut horizontal).unwrap().unwrap();
        assert_eq!(reversed.left, SelectedContactFeature::Edge([1, 0]));
        assert_eq!(reversed.right, SelectedContactFeature::Edge([0, 1]));
        assert!(horizontal.intersects(&mut endpoint).unwrap());
        let shared = horizontal.contact(&mut endpoint).unwrap().unwrap();
        assert_eq!(shared.left, SelectedContactFeature::Node(1));
        assert_eq!(shared.right, SelectedContactFeature::Node(0));
        assert!(!horizontal.intersects(&mut distant).unwrap());
        assert!(horizontal.contact(&mut distant).unwrap().is_none());
        assert!(!horizontal.intersects(&mut collinear_gap).unwrap());
        assert!(horizontal.contact(&mut collinear_gap).unwrap().is_none());
        let collinear = horizontal.contact(&mut overlap).unwrap().unwrap();
        assert!(matches!(
            collinear.left,
            SelectedContactFeature::Node(1) | SelectedContactFeature::Edge([0, 1])
        ));
        assert!(matches!(
            collinear.right,
            SelectedContactFeature::Node(0) | SelectedContactFeature::Edge([0, 1])
        ));
        if matches!(collinear.left, SelectedContactFeature::Node(_)) {
            assert_eq!(collinear.point.coordinates, ray(10.0, 0.0).coordinates);
        }
        if matches!(collinear.right, SelectedContactFeature::Node(_)) {
            assert_eq!(collinear.point.coordinates, ray(0.0, 0.0).coordinates);
        }
        // SAFETY: the native contact returns an admitted unit direction.
        assert!(unsafe { horizontal.covers_point(collinear.point) }.unwrap());
        // SAFETY: the same contact direction is valid for both indexes.
        assert!(unsafe { overlap.covers_point(collinear.point) }.unwrap());
        let [x, y, z] = collinear.point.coordinates;
        let longitude = y.atan2(x).to_degrees();
        assert!(z.abs() < 1e-14);
        assert!((-1e-12..=10.0 + 1e-12).contains(&longitude));
        assert!(full.intersects(&mut horizontal).unwrap());
        let full_line = full.contact(&mut horizontal).unwrap().unwrap();
        assert_eq!(full_line.left, SelectedContactFeature::Interior);
        assert!(matches!(full_line.right, SelectedContactFeature::Node(_)));
        assert!(!full.intersects(&mut empty).unwrap());
        assert!(full.contact(&mut empty).unwrap().is_none());
        let full_full = full.contact(&mut other_full).unwrap().unwrap();
        assert_eq!(full_full.left, SelectedContactFeature::Interior);
        assert_eq!(full_full.right, SelectedContactFeature::Interior);
        assert!(octant.intersects(&mut interior).unwrap());
        let containment = octant.contact(&mut interior).unwrap().unwrap();
        assert_eq!(containment.left, SelectedContactFeature::Interior);
        assert_eq!(containment.right, SelectedContactFeature::Node(0));
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri cannot execute the native spherical query")]
    fn closed_point_on_edge_is_covered_without_snapping() {
        let ray = |longitude: f64, latitude: f64| {
            let (sin_lon, cos_lon) = longitude.to_radians().sin_cos();
            let (sin_lat, cos_lat) = latitude.to_radians().sin_cos();
            Ray {
                coordinates: [cos_lat * cos_lon, cos_lat * sin_lon, sin_lat],
            }
        };
        let line = [ray(0.0, 0.0), ray(20.0, 0.0)];
        let point = [ray(10.0, 0.0)];
        let off_edge = [ray(10.0, 1e-14)];
        let edge = [Edge { endpoints: [0, 1] }];
        let starts = [0];
        // SAFETY: the finite unit rays and edge indices define one minor arc.
        let mut line =
            unsafe { SelectedQuery::build(&line, &[], &starts, false, &edge, &[]) }.unwrap();
        // SAFETY: index zero identifies the admitted point ray.
        let mut point =
            unsafe { SelectedQuery::build(&point, &[], &starts, false, &[], &[0]) }.unwrap();
        // SAFETY: index zero identifies the admitted off-edge direction.
        let mut off_edge =
            unsafe { SelectedQuery::build(&off_edge, &[], &starts, false, &[], &[0]) }.unwrap();
        // SAFETY: each probe is a finite unit direction.
        assert!(unsafe { line.covers_point(ray(10.0, 0.0)) }.unwrap());
        // SAFETY: the same admitted condition holds for the outside probes.
        assert!(!unsafe { line.covers_point(ray(30.0, 0.0)) }.unwrap());
        // SAFETY: the off-edge probe is finite and unit length.
        assert!(!unsafe { line.covers_point(ray(10.0, 1e-14)) }.unwrap());
        assert!(line.intersects(&mut point).unwrap());
        assert!(point.intersects(&mut line).unwrap());
        assert!(!line.intersects(&mut off_edge).unwrap());
        assert!(!off_edge.intersects(&mut line).unwrap());
        assert!(line.contact(&mut off_edge).unwrap().is_none());
        assert!(off_edge.contact(&mut line).unwrap().is_none());
        let contact = line.contact(&mut point).unwrap().unwrap();
        assert_eq!(contact.left, SelectedContactFeature::Edge([0, 1]));
        assert_eq!(contact.right, SelectedContactFeature::Node(0));
        let reverse = point.contact(&mut line).unwrap().unwrap();
        assert_eq!(reverse.left, SelectedContactFeature::Node(0));
        assert_eq!(reverse.right, SelectedContactFeature::Edge([0, 1]));
        assert_eq!(reverse.point.coordinates, contact.point.coordinates);
        let [x, y, z] = contact.point.coordinates;
        assert!((y.atan2(x).to_degrees() - 10.0).abs() < 1e-12);
        assert!(z.abs() < 1e-14);
    }
}
