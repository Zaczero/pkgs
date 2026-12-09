//! Move producer Arrow shells, snapshot selected buffers, then decode owned data.
//!
//! Intermediate shells remain non-`Send` RAII owners; only native-owned trees
//! escape admission and enter detached decoding.
use std::ffi::CStr;
use std::marker::PhantomData;
use std::ptr::{self, NonNull};
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyTypeError;
use pyo3::ffi;
use pyo3::prelude::*;
use pyo3::types::PyCapsule;

use crate::geometry::space::GeometryModel;
use crate::py::arrow::WkbOffsetWidth;
use crate::py::arrow_c::import::schema_metadata_pairs_owned;
use crate::py::arrow_c::native::buffers::checked_byte_span;
use crate::py::arrow_c::{
    ArrowReleaseSlot, ArrowSchema, arc_from_str, arc_from_string, arc_from_vec,
    schema_capsule_name,
};
use crate::py::geoarrow::GeometryEncoding;
use crate::py::{arrow, geoarrow};

/// Geometry decoding selected from an owned Arrow schema tree.
#[derive(Clone, Debug)]
pub(crate) struct ClassifiedGeometrySchema {
    pub(crate) encoding: GeometryEncoding,
    pub(crate) wkb_offset_width: WkbOffsetWidth,
    pub(crate) crs: Option<String>,
    pub(crate) epoch: Option<f64>,
    pub(crate) model: GeometryModel,
    pub(crate) model_declared: bool,
    /// The geometry child when the root is a table/record-batch struct.
    pub(crate) struct_child: Option<usize>,
}

/// Maximum selected Arrow schema nesting admitted by the recursive snapshot.
///
/// Geometry storage itself is shallow (at most the GeoArrow list nesting plus
/// its coordinate struct); this bound protects the native stack from an
/// arbitrarily nested selected executable-provider schema. Non-selected table
/// siblings remain shallow-captured and never consume this budget.
const MAX_SELECTED_SCHEMA_CAPTURE_DEPTH: usize = 128;

/// Serializes Gometry's check-and-move transitions and borrowed schema reads on
/// Arrow `PyCapsule` shells so concurrent free-threaded calls on the same
/// capsule cannot double-move or read a shell mid-release. No producer
/// callbacks or Python re-entry happen while this lock is held.
static ARROW_CAPSULE_LOCK: Mutex<()> = Mutex::new(());

/// Atomically validate a named Arrow `PyCapsule` and move its C shell into a
/// non-`Send` consumer owner, leaving the capsule's release slot NULL.
pub(crate) fn take_arrow_capsule<T: ArrowReleaseSlot>(
    capsule: &Bound<'_, PyAny>,
    name: *const std::ffi::c_char,
) -> PyResult<MovedArrowShell<T>> {
    if !capsule.is_instance_of::<PyCapsule>() {
        return Err(PyTypeError::new_err("expected Arrow PyCapsule"));
    }
    let _guard = ARROW_CAPSULE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // SAFETY: CPython validates the capsule name and returns the stored
    // pointer or sets an exception. We never dereference a null result.
    let ptr = unsafe { ffi::PyCapsule_GetPointer(capsule.as_ptr(), name).cast::<T>() };
    if ptr.is_null() {
        return Err(PyErr::fetch(capsule.py()));
    }
    // SAFETY: `ptr` comes from a named Arrow capsule; `_guard` serializes the
    // check-and-move against other Gometry entry points on the same capsule.
    unsafe { MovedArrowShell::take(ptr) }
}

/// Borrow a named `arrow_schema` `PyCapsule` under `ARROW_CAPSULE_LOCK` without
/// consuming it. Returns `Ok(None)` if the object is not a valid unreleased
/// `arrow_schema` capsule.
pub(crate) fn with_borrowed_schema_capsule<R>(
    capsule: &Bound<'_, PyAny>,
    f: impl FnOnce(&ArrowSchema) -> PyResult<R>,
) -> PyResult<Option<R>> {
    if !capsule.is_instance_of::<PyCapsule>() {
        return Ok(None);
    }
    let _guard = ARROW_CAPSULE_LOCK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    // SAFETY: `capsule` is a live `PyCapsule`; `PyCapsule_IsValid` checks its
    // name without dereferencing its payload.
    if unsafe { ffi::PyCapsule_IsValid(capsule.as_ptr(), schema_capsule_name()) } == 0 {
        return Ok(None);
    }
    // SAFETY: name validated above.
    let schema = unsafe {
        ffi::PyCapsule_GetPointer(capsule.as_ptr(), schema_capsule_name()).cast::<ArrowSchema>()
    };
    if schema.is_null() {
        return Err(PyErr::fetch(capsule.py()));
    }
    // SAFETY: `_guard` serializes against concurrent Gometry moves; reject
    // already-released shells rather than inspecting freed fields.
    let schema_ref = unsafe { &*schema };
    if schema_ref.release.is_none() {
        return Ok(None);
    }
    f(schema_ref).map(Some)
}

/// One-shot consumer-owned Arrow base shell. Neither `Send` nor `Sync`.
pub(crate) struct MovedArrowShell<T: ArrowReleaseSlot> {
    ptr: NonNull<T>,
    _not_send_sync: PhantomData<Rc<()>>,
}

impl<T: ArrowReleaseSlot> MovedArrowShell<T> {
    /// Move a live producer shell into a non-`Send` consumer owner.
    ///
    /// # Safety
    ///
    /// `source` must be a live ABI-conforming base structure. After return the
    /// producer source has a null release slot; this owner releases exactly once
    /// on drop. Access through the owner is exclusive, and producer-backed
    /// borrows must not outlive the operation that created them.
    pub(crate) unsafe fn take(source: *mut T) -> PyResult<Self> {
        if source.is_null() {
            return Err(PyTypeError::new_err("Arrow base structure pointer is null"));
        }
        // SAFETY: probe release slot before moving; already-released shells
        // must not be re-admitted (double-move / use-after-release).
        let release = unsafe { *T::release_slot(source) };
        if release.is_none() {
            return Err(PyTypeError::new_err(
                "Arrow base structure is already released",
            ));
        }
        // SAFETY: caller guarantees a live base structure for the move.
        let ptr = unsafe { move_arrow_shell(source) };
        Ok(Self {
            ptr,
            _not_send_sync: PhantomData,
        })
    }

    pub(crate) const fn as_ptr(&self) -> *const T {
        self.ptr.as_ptr()
    }

    /// Return the owned shell for one serialized producer callback.
    ///
    /// The caller must not retain a borrow of the shell after the callback or
    /// access it concurrently. A stream owner may remain live while detached
    /// batch decoding runs, provided that decoding does not access the stream.
    #[expect(
        clippy::needless_pass_by_ref_mut,
        reason = "a mutable raw pointer is handed out under exclusive access, as with `Vec::as_mut_ptr`"
    )]
    pub(crate) const fn as_mut_ptr(&mut self) -> *mut T {
        self.ptr.as_ptr()
    }
}

impl<T: ArrowReleaseSlot> Drop for MovedArrowShell<T> {
    fn drop(&mut self) {
        // SAFETY: unique ownership of the moved shell.
        unsafe { drop_moved_arrow(self.ptr) }
    }
}

/// Shallow-move one Arrow base structure, leaving the producer's source shell
/// released without invoking its callback.
///
/// # Safety
///
/// `source` must be a live producer-owned base structure. The caller takes
/// ownership of the returned shell and must pass it to `drop_moved_arrow`.
unsafe fn move_arrow_shell<T: ArrowReleaseSlot>(source: *mut T) -> NonNull<T> {
    // SAFETY: the caller guarantees a live base structure. A bytewise copy is
    // the Arrow-specified move operation; nulling source release leaves its
    // capsule-owned shell inert.
    unsafe {
        let moved = Box::new(ptr::read(source));
        *T::release_slot(source) = None;
        NonNull::from(Box::leak(moved))
    }
}

/// Release and deallocate the one consumer-owned shell returned by
/// `move_arrow_shell`.
///
/// # Safety
///
/// `shell` must be owned exactly once by this consumer.
unsafe fn drop_moved_arrow<T: ArrowReleaseSlot>(shell: NonNull<T>) {
    let shell = shell.as_ptr();
    // SAFETY: the caller transfers the single moved-shell allocation here.
    // Arrow requires the producer release callback to receive the LIVE structure
    // (with `release` still non-null) and mark it released itself. Clearing the
    // slot before the call made a conforming observing callback see NULL.
    unsafe {
        let release = *T::release_slot(shell);
        if let Some(release) = release {
            release(shell);
            // Conforming producers null the slot. Defensively clear so a
            // non-conforming callback cannot be observed twice from this shell.
            *T::release_slot(shell) = None;
        }
        drop(Box::from_raw(shell));
    }
}

#[derive(Clone, Copy)]
struct SchemaChildCount(usize);

impl SchemaChildCount {
    fn parse(count: i64) -> PyResult<Self> {
        usize::try_from(count)
            .map(Self)
            .map_err(|_| PyTypeError::new_err("Arrow schema n_children is negative or too large"))
    }

    const fn is_empty(self) -> bool {
        self.0 == 0
    }

    /// Borrow a producer-owned child-pointer table under the moved schema shell.
    ///
    /// # Safety
    ///
    /// `children` must be the child-table field of a schema in `owner`'s live
    /// tree. For a nonempty table, the Arrow producer must keep `self.0`
    /// initialized, aligned pointer entries in one allocation, unchanged until
    /// `owner` drops.
    unsafe fn borrowed_table(
        self,
        _owner: &MovedArrowShell<ArrowSchema>,
        children: *mut *mut ArrowSchema,
    ) -> PyResult<&[*mut ArrowSchema]> {
        if self.is_empty() {
            return Ok(&[]);
        }
        if children.is_null() {
            return Err(PyTypeError::new_err(
                "Arrow schema children pointer is null while n_children > 0",
            ));
        }
        checked_byte_span(
            self.0,
            std::mem::size_of::<*mut ArrowSchema>(),
            "Arrow schema child table byte span overflows",
        )
        .map_err(|_| PyTypeError::new_err("Arrow schema n_children is negative or too large"))?;
        // SAFETY: owner pins the producer's table; the byte-span check ensures
        // the requested slice size is representable before pointer traversal.
        Ok(unsafe { std::slice::from_raw_parts(children.cast_const(), self.0) })
    }
}

/// Keep a live callback-bearing output shell owned until moved admission takes
/// over. The guard itself performs no allocation, so it can be installed
/// immediately after a foreign callback returns.
pub(crate) struct ArrowReleaseGuard<T: ArrowReleaseSlot> {
    ptr: NonNull<T>,
    _not_send_sync: PhantomData<Rc<()>>,
}

impl<T: ArrowReleaseSlot> ArrowReleaseGuard<T> {
    /// Borrow a callback output whose release slot may be populated by the
    /// producer. A missing slot is the Arrow empty/end-of-stream state and is
    /// harmless on drop.
    ///
    /// # Safety
    ///
    /// `source` must point to a writable, ABI-conforming Arrow base structure
    /// whose callback and owned fields remain valid until this guard drops or a
    /// moved shell takes over.
    pub(crate) unsafe fn from_raw(source: *mut T) -> PyResult<Self> {
        let ptr = NonNull::new(source)
            .ok_or_else(|| PyTypeError::new_err("Arrow base structure pointer is null"))?;
        Ok(Self {
            ptr,
            _not_send_sync: PhantomData,
        })
    }

    pub(crate) const fn as_ptr(&self) -> *mut T {
        self.ptr.as_ptr()
    }
}

impl<T: ArrowReleaseSlot> Drop for ArrowReleaseGuard<T> {
    fn drop(&mut self) {
        // SAFETY: the guard owns the callback-bearing output until a moved
        // shell clears this source release slot.
        unsafe {
            if let Some(release) = *T::release_slot(self.ptr.as_ptr()) {
                release(self.ptr.as_ptr());
                *T::release_slot(self.ptr.as_ptr()) = None;
            }
        }
    }
}

/// Owned schema tree — no producer pointers after capture.
#[derive(Clone, Debug)]
pub(crate) struct AdmittedArrowSchema {
    #[expect(
        clippy::rc_buffer,
        reason = "the sharing handle must remain Arc<String> so capacity stays part of heap accounting"
    )]
    pub(crate) format: Arc<String>,
    #[expect(
        clippy::rc_buffer,
        reason = "the sharing handle must remain Arc<String> so capacity stays part of heap accounting"
    )]
    pub(crate) name: Arc<String>,
    pub(crate) metadata: Arc<OwnedMetadataPairs>,
    pub(crate) flags: i64,
    pub(crate) dictionary: AdmittedDictionary,
    #[expect(
        clippy::rc_buffer,
        reason = "the sharing handle must remain Arc<Vec<T>> so capacity stays part of heap accounting"
    )]
    pub(crate) children: Arc<Vec<Self>>,
}

#[derive(Clone, Debug)]
pub(crate) enum AdmittedDictionary {
    Absent,
    Unselected,
    Captured(Box<AdmittedArrowSchema>),
}

impl AdmittedArrowSchema {
    /// Capture all fields and dictionaries for immutable attribute ownership.
    ///
    /// # Safety
    ///
    /// Same producer lifetime and quiescence obligations as [`Self::capture`].
    pub(crate) unsafe fn capture_values(owner: &MovedArrowShell<ArrowSchema>) -> PyResult<Self> {
        // SAFETY: the owner pins the complete producer schema tree.
        unsafe { Self::capture_node(owner, owner.as_ptr(), CaptureDepth::Values, 0) }
    }

    pub(crate) const fn has_dictionary(&self) -> bool {
        !matches!(self.dictionary, AdmittedDictionary::Absent)
    }

    /// Snapshot the schema needed for geometry admission from a moved shell.
    ///
    /// For a bare geometry array this is a full recursive capture of that tree.
    /// For a struct/table root, only the **selected geometry child's** subtree is
    /// captured deeply; sibling columns are shallow (name/format/metadata only).
    /// That keeps an irrelevant 50k-deep Struct sibling off the consumer stack
    /// (C12) while still allowing column selection by name/extension/format.
    ///
    /// # Safety
    ///
    /// See module contract: shell pins producer allocation; no writers during
    /// capture; no nested provider calls; only owned result escapes.
    pub(crate) unsafe fn capture(owner: &MovedArrowShell<ArrowSchema>) -> PyResult<Self> {
        // SAFETY: shell is live for this call; owner witnesses the root pointer.
        unsafe { Self::capture_for_geometry_admission(owner, owner.as_ptr()) }
    }

    /// Capture a schema that is already known to be the selected geometry
    /// storage.  A bare `+s` is a valid point coordinate struct in this mode;
    /// table/record-batch selection is an attached caller concern and must use
    /// [`Self::capture`] instead.
    ///
    /// # Safety
    ///
    /// Same as [`Self::capture`].
    pub(crate) unsafe fn capture_geometry(owner: &MovedArrowShell<ArrowSchema>) -> PyResult<Self> {
        // SAFETY: shell is live for this call; owner witnesses the root pointer.
        unsafe { Self::capture_node(owner, owner.as_ptr(), CaptureDepth::Deep, 0) }
    }

    /// Root-aware capture: deep only along the geometry selection path.
    ///
    /// # Safety
    ///
    /// Same as [`Self::capture`].
    unsafe fn capture_for_geometry_admission(
        owner: &MovedArrowShell<ArrowSchema>,
        schema: *const ArrowSchema,
    ) -> PyResult<Self> {
        if schema.is_null() {
            return Err(PyTypeError::new_err("Arrow schema pointer is null"));
        }
        // SAFETY: shell pins root for the format/metadata probe.
        let raw = unsafe { &*schema };
        let format = owned_c_str(raw.format, "Arrow schema format")?;
        // SAFETY: metadata live under shell for this copy only.
        let root_meta = unsafe { owned_schema_metadata(raw) }?;
        let root_has_extension = root_meta
            .iter()
            .any(|(k, _)| k.as_ref() == b"ARROW:extension:name");
        // Geometry array first (same order as classify): extension-tagged roots
        // include GeoArrow struct points (`+s` of x/y) and nested list types —
        // those are NOT table wrappers and must deep-capture wholly. Binary WKB
        // formats are also bare geometry.
        let is_table_wrapper = format.as_ref() == "+s" && !root_has_extension;
        if !is_table_wrapper {
            // SAFETY: shell pins this geometry root for deep capture.
            return unsafe { Self::capture_node(owner, schema, CaptureDepth::Deep, 0) };
        }
        // Table/struct root without extension: shallow-capture every top-level
        // child for selection, then deep-capture only the selected geometry.
        let child_count = SchemaChildCount::parse(raw.n_children)?;
        if child_count.is_empty() {
            return Err(PyTypeError::new_err(
                "Arrow table or record batch has no columns",
            ));
        }
        // SAFETY: owner pins the root schema and producer-owned child table for
        // the full owned-capture operation.
        let child_ptrs = unsafe { child_count.borrowed_table(owner, raw.children)? };
        let mut shallow_children = Vec::with_capacity(child_ptrs.len());
        for &child_ptr in child_ptrs {
            if child_ptr.is_null() {
                return Err(PyTypeError::new_err("Arrow child schema is null"));
            }
            // SAFETY: child_ptr live under shell; shallow capture only.
            shallow_children
                .push(unsafe { Self::capture_node(owner, child_ptr, CaptureDepth::Shallow, 0) }?);
        }
        let selected = select_geometry_child_index_from_shallow(&shallow_children)?;
        let mut children = Vec::with_capacity(child_ptrs.len());
        for (i, (child_ptr, shallow)) in
            child_ptrs.iter().copied().zip(shallow_children).enumerate()
        {
            if i == selected {
                // SAFETY: this pointer came from the shell-pinned table above.
                children
                    .push(unsafe { Self::capture_node(owner, child_ptr, CaptureDepth::Deep, 0) }?);
            } else {
                // Already-built shallow sibling (no nested payload).
                children.push(shallow);
            }
        }
        let name = if raw.name.is_null() {
            arc_from_str("")
        } else {
            owned_c_str(raw.name, "Arrow field name")?
        };
        // SAFETY: metadata live under shell for this copy only.
        let metadata = unsafe { owned_schema_metadata(raw) }?;
        Ok(Self {
            format,
            name,
            metadata: arc_from_vec(metadata),
            flags: raw.flags,
            dictionary: if raw.dictionary.is_null() {
                AdmittedDictionary::Absent
            } else {
                AdmittedDictionary::Unselected
            },
            children: arc_from_vec(children),
        })
    }

    /// Owner-witnessed schema snapshot with explicit recursion depth.
    ///
    /// # Safety
    ///
    /// Same as [`Self::capture`] for the duration of this call only. `owner`
    /// must pin the root schema tree that contains `schema` (or `schema` itself).
    unsafe fn capture_node(
        owner: &MovedArrowShell<ArrowSchema>,
        schema: *const ArrowSchema,
        depth: CaptureDepth,
        nesting: usize,
    ) -> PyResult<Self> {
        if nesting >= MAX_SELECTED_SCHEMA_CAPTURE_DEPTH {
            return Err(PyTypeError::new_err(format!(
                "Arrow selected schema nesting exceeds maximum depth of {MAX_SELECTED_SCHEMA_CAPTURE_DEPTH}"
            )));
        }
        if schema.is_null() {
            return Err(PyTypeError::new_err("Arrow schema pointer is null"));
        }
        // Owner witness: shell must still be live for this pointer's tree.
        debug_assert!(
            !owner.as_ptr().is_null(),
            "MovedArrowShell always holds a non-null base"
        );
        // SAFETY: caller + shell pin this schema for the capture.
        let schema = unsafe { &*schema };
        // Capture sibling formats verbatim, including LargeList `+L` so its
        // checked i64 offsets remain available to selected-geometry admission.
        let format = owned_c_str(schema.format, "Arrow schema format")?;
        let name = if schema.name.is_null() {
            arc_from_str("")
        } else {
            owned_c_str(schema.name, "Arrow field name")?
        };
        // SAFETY: metadata blob is live under the owner shell for this copy only.
        let metadata = unsafe { owned_schema_metadata(schema) }?;
        let dictionary = if schema.dictionary.is_null() {
            AdmittedDictionary::Absent
        } else if matches!(depth, CaptureDepth::Values) {
            // SAFETY: the producer dictionary schema is pinned by the owner.
            AdmittedDictionary::Captured(Box::new(unsafe {
                Self::capture_node(owner, schema.dictionary, depth, nesting.wrapping_add(1))
            }?))
        } else {
            AdmittedDictionary::Unselected
        };
        let child_count = SchemaChildCount::parse(schema.n_children)?;
        let children = match depth {
            CaptureDepth::Shallow => Vec::new(),
            CaptureDepth::Deep | CaptureDepth::Values => {
                // SAFETY: owner pins this schema's producer-owned child table.
                let child_ptrs = unsafe { child_count.borrowed_table(owner, schema.children)? };
                let mut children = Vec::with_capacity(child_ptrs.len());
                for &child in child_ptrs {
                    if child.is_null() {
                        return Err(PyTypeError::new_err("Arrow child schema is null"));
                    }
                    // SAFETY: this child pointer came from the checked table
                    // kept alive by `owner`.
                    children.push(unsafe {
                        Self::capture_node(owner, child, depth, nesting.wrapping_add(1))
                    }?);
                }
                children
            },
        };
        Ok(Self {
            format,
            name,
            metadata: arc_from_vec(metadata),
            flags: schema.flags,
            dictionary,
            children: arc_from_vec(children),
        })
    }

    pub(crate) fn format(&self) -> &str {
        self.format.as_str()
    }

    pub(crate) fn name(&self) -> &str {
        self.name.as_str()
    }

    pub(crate) fn metadata_value(&self, key: &[u8]) -> Option<&[u8]> {
        self.metadata
            .iter()
            .find(|(k, _)| k.as_ref() == key)
            .map(|(_, v)| v.as_ref())
    }

    pub(crate) fn extension_name(&self) -> PyResult<Option<String>> {
        let Some(raw) = self.metadata_value(b"ARROW:extension:name") else {
            return Ok(None);
        };
        arrow::decode_extension_name(raw.to_vec()).map(Some)
    }

    pub(crate) fn extension_metadata_bytes(&self) -> Vec<u8> {
        let Some(raw) = self.metadata_value(b"ARROW:extension:metadata") else {
            return Vec::new();
        };
        raw.to_vec()
    }
}

/// How deep to walk child schema nodes during admission capture.
#[derive(Clone, Copy)]
enum CaptureDepth {
    /// Name/format/metadata only — no grandchildren. Used for non-selected
    /// table siblings so a 50k-deep unused Struct cannot stack-overflow.
    Shallow,
    /// Full recursive capture of the geometry subtree.
    Deep,
    /// Full recursive capture including dictionaries.
    Values,
}

/// Select a geometry column index from shallow-captured top-level children.
///
/// Uses name `"geometry"`, extension metadata, or binary/WKB storage formats —
/// the same preference order as [`select_admitted_geometry_child`], without
/// requiring deep nested structure on non-geometry siblings.
fn select_geometry_child_index_from_shallow(children: &[AdmittedArrowSchema]) -> PyResult<usize> {
    if children.is_empty() {
        return Err(PyTypeError::new_err(
            "Arrow table or record batch has no columns",
        ));
    }
    let mut geometry_name = None;
    for (index, child) in children.iter().enumerate() {
        if child.name() == "geometry" {
            if geometry_name.is_some() {
                return Err(PyTypeError::new_err(
                    "Arrow table or record batch has multiple columns named 'geometry'; select one column explicitly",
                ));
            }
            geometry_name = Some(index);
        }
    }
    if let Some(index) = geometry_name {
        return Ok(index);
    }
    let mut found = None;
    for (index, child) in children.iter().enumerate() {
        if shallow_child_looks_like_geometry(child)? {
            if found.is_some() {
                return Err(PyTypeError::new_err(
                    "Arrow table or record batch has multiple geometry-like columns; use table['geometry'] or select one column explicitly",
                ));
            }
            found = Some(index);
        }
    }
    found.ok_or_else(|| {
        PyTypeError::new_err(
            "expected an Arrow geometry array, chunked array, or table/record batch with a 'geometry' column or exactly one geometry-like column",
        )
    })
}

/// Whether a shallow child is a geometry candidate (extension name or WKB wire).
fn shallow_child_looks_like_geometry(child: &AdmittedArrowSchema) -> PyResult<bool> {
    if child.extension_name()?.is_some() {
        return Ok(true);
    }
    Ok(matches!(child.format(), "z" | "Z" | "vz"))
}

#[expect(
    clippy::rc_buffer,
    reason = "the sharing handle must remain Arc<String> so capacity stays part of heap accounting"
)]
fn owned_c_str(ptr: *const std::ffi::c_char, what: &str) -> PyResult<Arc<String>> {
    if ptr.is_null() {
        return Err(PyTypeError::new_err(format!("{what} is null")));
    }
    // SAFETY: caller pins NUL-terminated C string for capture.
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_str()
        .map_err(|_| PyTypeError::new_err(format!("{what} is not valid UTF-8")))?;
    Ok(arc_from_string(s.to_owned()))
}

type OwnedMetadataPairs = Vec<(Box<[u8]>, Box<[u8]>)>;

/// # Safety
/// `schema` metadata blob is live and quiescent for the full copy.
unsafe fn owned_schema_metadata(schema: &ArrowSchema) -> PyResult<OwnedMetadataPairs> {
    // SAFETY: forwarded from capture_raw under the owner shell.
    unsafe { schema_metadata_pairs_owned(schema) }
}

/// Classify against an owned schema tree (no raw `ArrowSchema`).
pub(crate) fn classify_admitted_geometry_schema(
    schema: &AdmittedArrowSchema,
) -> PyResult<ClassifiedGeometrySchema> {
    classify_stream_geometry_schema_admitted(schema)
}

/// Adapter: classify stream schema that was already admitted.
fn classify_stream_geometry_schema_admitted(
    schema: &AdmittedArrowSchema,
) -> PyResult<ClassifiedGeometrySchema> {
    // Temporary bridge: reconstruct a minimal walk over owned fields using the
    // same rules as classify_stream_geometry_schema without raw pointers.
    if schema.has_dictionary() {
        return Err(PyTypeError::new_err(
            "Arrow dictionary-encoded arrays are not supported for geometry import",
        ));
    }

    let extension = schema.extension_name()?;
    let format = schema.format();

    // Geometry array first, even when its storage is a struct.
    if extension.is_some() || matches!(format, "z" | "Z" | "vz") {
        return classify_admitted_geometry_array(schema);
    }

    if format == "+s" {
        let (child, index) = select_admitted_geometry_child(schema)?;
        let mut classified = classify_admitted_geometry_array(child)?;
        classified.struct_child = Some(index);
        return Ok(classified);
    }

    classify_admitted_geometry_array(schema)
}

fn classify_admitted_geometry_array(
    schema: &AdmittedArrowSchema,
) -> PyResult<ClassifiedGeometrySchema> {
    if schema.has_dictionary() {
        return Err(PyTypeError::new_err(
            "Arrow dictionary-encoded arrays are not supported for geometry import",
        ));
    }
    let format = schema.format();
    if let Some(name) = schema.extension_name()? {
        let encoding = GeometryEncoding::from_extension_name(&name)
            .ok_or_else(|| PyTypeError::new_err(GeometryEncoding::EXPECTED_EXTENSION))?;
        let metadata = schema.extension_metadata_bytes();
        let (crs, epoch, model, model_declared) =
            arrow::parse_geoarrow_extension_metadata_with_model_declaration(&metadata)?;
        validate_admitted_encoding_storage(schema, encoding)?;
        let width = if matches!(encoding, GeometryEncoding::Wkb) {
            wkb_width_from_format(format)?
        } else {
            WkbOffsetWidth::Int32
        };
        return Ok(ClassifiedGeometrySchema {
            encoding,
            wkb_offset_width: width,
            crs,
            epoch,
            model,
            model_declared,
            struct_child: None,
        });
    }
    if matches!(format, "z" | "Z" | "vz") {
        if !schema.children.is_empty() {
            return Err(PyTypeError::new_err(
                "Arrow binary schema requires 0 children",
            ));
        }
        return Ok(ClassifiedGeometrySchema {
            encoding: GeometryEncoding::Wkb,
            wkb_offset_width: wkb_width_from_format(format)?,
            crs: None,
            epoch: None,
            model: GeometryModel::Planar,
            model_declared: false,
            struct_child: None,
        });
    }
    Err(PyTypeError::new_err(
        "expected a geoarrow point, multipoint, linestring, multilinestring, polygon, multipolygon, WKB, binary, or large_binary Arrow array",
    ))
}

fn wkb_width_from_format(format: &str) -> PyResult<WkbOffsetWidth> {
    Ok(match format {
        "vz" => WkbOffsetWidth::View,
        "Z" => WkbOffsetWidth::Int64,
        "z" => WkbOffsetWidth::Int32,
        _ => {
            return Err(PyTypeError::new_err(
                "geoarrow.wkb storage must be binary, large_binary, or binary_view",
            ));
        },
    })
}

fn select_admitted_geometry_child(
    schema: &AdmittedArrowSchema,
) -> PyResult<(&AdmittedArrowSchema, usize)> {
    if schema.children.is_empty() {
        return Err(PyTypeError::new_err(
            "Arrow table or record batch has no columns",
        ));
    }
    let mut geometry_name = None;
    for (index, child) in schema.children.iter().enumerate() {
        if child.name() == "geometry" {
            if geometry_name.is_some() {
                return Err(PyTypeError::new_err(
                    "Arrow table or record batch has multiple columns named 'geometry'; select one column explicitly",
                ));
            }
            geometry_name = Some((child, index));
        }
    }
    if let Some(found) = geometry_name {
        return Ok(found);
    }
    let mut found = None;
    for (index, child) in schema.children.iter().enumerate() {
        if classify_admitted_geometry_array(child).is_ok() {
            if found.is_some() {
                return Err(PyTypeError::new_err(
                    "Arrow table or record batch has multiple geometry-like columns; use table['geometry'] or select one column explicitly",
                ));
            }
            found = Some((child, index));
        }
    }
    found.ok_or_else(|| {
        PyTypeError::new_err(
            "expected an Arrow geometry array, chunked array, or table/record batch with a 'geometry' column or exactly one geometry-like column",
        )
    })
}

pub(crate) fn validate_admitted_encoding_storage(
    schema: &AdmittedArrowSchema,
    encoding: GeometryEncoding,
) -> PyResult<()> {
    match encoding {
        GeometryEncoding::Point => validate_admitted_coordinate_storage(schema),
        GeometryEncoding::MultiPoint | GeometryEncoding::LineString => {
            require_admitted_list(schema)?;
            let [child] = schema.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow list geometry requires exactly one child",
                ));
            };
            validate_admitted_coordinate_storage(child)
        },
        GeometryEncoding::MultiLineString | GeometryEncoding::Polygon => {
            require_admitted_list(schema)?;
            let [child] = schema.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow list geometry requires exactly one child",
                ));
            };
            require_admitted_list(child)?;
            let [coordinates] = child.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow nested list geometry requires exactly one child",
                ));
            };
            validate_admitted_coordinate_storage(coordinates)
        },
        GeometryEncoding::MultiPolygon => {
            require_admitted_list(schema)?;
            let [polygons] = schema.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow list geometry requires exactly one child",
                ));
            };
            require_admitted_list(polygons)?;
            let [rings] = polygons.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow nested list geometry requires exactly one child",
                ));
            };
            require_admitted_list(rings)?;
            let [coordinates] = rings.children.as_slice() else {
                return Err(PyTypeError::new_err(
                    "Arrow nested list geometry requires exactly one child",
                ));
            };
            validate_admitted_coordinate_storage(coordinates)
        },
        GeometryEncoding::Wkb => {
            if !matches!(schema.format(), "z" | "Z" | "vz") {
                return Err(PyTypeError::new_err(
                    "geoarrow.wkb storage must be binary, large_binary, or binary_view",
                ));
            }
            if !schema.children.is_empty() {
                return Err(PyTypeError::new_err(
                    "Arrow binary schema requires 0 children",
                ));
            }
            Ok(())
        },
    }
}

/// Validate GeoArrow's two coordinate carriers: separated struct fields or
/// one interleaved fixed-size-list child.  The native capsule lane must use
/// the same accepted storage as direct PyArrow admission.
fn validate_admitted_coordinate_storage(schema: &AdmittedArrowSchema) -> PyResult<()> {
    if let Some(size) = schema
        .format()
        .strip_prefix("+w:")
        .and_then(|size| size.parse::<usize>().ok())
    {
        return validate_admitted_interleaved_coordinates(schema, size);
    }
    require_admitted_format(schema, "+s")?;
    let mut fields = Vec::with_capacity(schema.children.len());
    for child in schema.children.iter() {
        if child.has_dictionary() {
            return Err(PyTypeError::new_err(
                "Arrow dictionary-encoded arrays are not supported for geometry import",
            ));
        }
        if !child.children.is_empty() {
            return Err(PyTypeError::new_err(
                "geoarrow point ordinate children must be leaves",
            ));
        }
        let name = child.name().to_owned();
        fields.push((name, child.format() == "g"));
    }
    geoarrow::classify_geoarrow_ordinates(fields).map_err(PyTypeError::new_err)?;
    Ok(())
}

/// Validate `FixedSizeList<float64>[2|3|4]` coordinates from owned schema
/// data. The child name carries the optional GeoArrow dimension spelling.
fn validate_admitted_interleaved_coordinates(
    schema: &AdmittedArrowSchema,
    size: usize,
) -> PyResult<()> {
    if !(2..=4).contains(&size) {
        return Err(PyTypeError::new_err(
            "geoarrow interleaved coordinates require fixed_size_list of length 2, 3, or 4",
        ));
    }
    let [values] = schema.children.as_slice() else {
        return Err(PyTypeError::new_err(
            "Arrow fixed-size-list coordinates require exactly one value child",
        ));
    };
    if values.has_dictionary() || !values.children.is_empty() || values.format() != "g" {
        return Err(PyTypeError::new_err(
            "geoarrow interleaved coordinates require a float64 value leaf",
        ));
    }
    let name = values.name();
    if name.is_empty() || name == "item" {
        return Ok(());
    }
    let allowed = match size {
        2 => &["xy"][..],
        3 => &["xyz", "xym"][..],
        4 => &["xyzm"][..],
        _ => unreachable!("size is checked above"),
    };
    if !allowed.contains(&name) {
        return Err(PyTypeError::new_err(format!(
            "geoarrow interleaved fixed_size_list[{size}] field name must be one of {allowed:?} (or default 'item'), got {name:?}"
        )));
    }
    Ok(())
}

fn require_admitted_format(schema: &AdmittedArrowSchema, expected: &str) -> PyResult<()> {
    if schema.format() != expected {
        return Err(PyTypeError::new_err(format!(
            "unsupported Arrow schema format '{}' for geometry storage (expected {expected})",
            schema.format()
        )));
    }
    Ok(())
}

fn require_admitted_list(schema: &AdmittedArrowSchema) -> PyResult<()> {
    if !matches!(schema.format(), "+l" | "+L") {
        return Err(PyTypeError::new_err(format!(
            "unsupported Arrow schema format '{}' for geometry storage (expected +l or +L)",
            schema.format()
        )));
    }
    Ok(())
}

/// Capture a live producer schema into owned storage, release the shell, and
/// classify. Direct-capsule paths that do not need the raw schema after admit.
pub(crate) fn admit_and_classify_raw_schema(
    schema: *mut ArrowSchema,
) -> PyResult<(AdmittedArrowSchema, ClassifiedGeometrySchema)> {
    // SAFETY: caller guarantees a live schema base structure.
    let shell = unsafe { MovedArrowShell::take(schema) }?;
    // SAFETY: shell pins the moved allocation for capture only.
    let admitted = unsafe { AdmittedArrowSchema::capture(&shell) }?;
    drop(shell);
    let classified = classify_admitted_geometry_schema(&admitted)?;
    Ok((admitted, classified))
}
