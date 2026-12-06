//! A controlled external range-I/O provider for PROJ's actual NetworkFile.
//!
//! No socket is used. Response ETags exercise native hasChanged/reopen rather
//! than a test-only mutation entry point on a reader or pipeline.

use std::cell::Cell;
use std::ffi::{CStr, c_char, c_void};

use super::*;

struct RangeSource {
    versions: [Vec<u8>; 2],
    current: Cell<usize>,
    reads: Cell<usize>,
    handles: Cell<usize>,
}

struct Handle {
    source: *const RangeSource,
    version: Cell<usize>,
    range: RefCell<CString>,
}

unsafe fn transfer(handle: &Handle, offset: u64, count: usize, buffer: *mut c_void) -> usize {
    // SAFETY: the fixture keeps its source alive until the owning context closes.
    let source = unsafe { &*handle.source };
    let version = source.current.get();
    let Ok(offset) = usize::try_from(offset) else {
        return 0;
    };
    let bytes = source.versions[version].get(offset..).unwrap_or_default();
    let size = bytes.len().min(count);
    if size == 0 {
        return 0;
    }
    // SAFETY: the native range callback lends count writable bytes. Source bytes
    // are a distinct immutable fixture allocation; size fits both allocations.
    unsafe {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), buffer.cast::<u8>(), size);
    }
    handle.version.set(version);
    *handle.range.borrow_mut() = CString::new(format!(
        "bytes {offset}-{}/{}",
        offset.wrapping_add(size).wrapping_sub(1),
        source.versions[version].len(),
    ))
    .unwrap();
    source.reads.set(source.reads.get().wrapping_add(1));
    size
}

unsafe extern "C" fn open(
    _ctx: *mut proj_sys::PJ_CONTEXT,
    _url: *const c_char,
    offset: u64,
    count: usize,
    buffer: *mut c_void,
    read: *mut usize,
    _error_size: usize,
    _error: *mut c_char,
    data: *mut c_void,
) -> *mut proj_sys::PROJ_NETWORK_HANDLE {
    let handle = Box::new(Handle {
        source: data.cast(),
        version: Cell::new(0),
        range: RefCell::new(CString::new("").unwrap()),
    });
    // SAFETY: native supplies initialized callback arguments; this handle owns
    // its response metadata and borrows the enclosing fixture's immutable data.
    let size = unsafe { transfer(&handle, offset, count, buffer) };
    if size == 0 {
        return std::ptr::null_mut();
    }
    // SAFETY: native passes a live writable result pointer to open.
    unsafe {
        *read = size;
    }
    // SAFETY: user data is the live boxed RangeSource registered on this context.
    let source = unsafe { &*data.cast::<RangeSource>() };
    source.handles.set(source.handles.get().wrapping_add(1));
    Box::into_raw(handle).cast()
}

unsafe extern "C" fn close(
    _ctx: *mut proj_sys::PJ_CONTEXT,
    handle: *mut proj_sys::PROJ_NETWORK_HANDLE,
    _data: *mut c_void,
) {
    // SAFETY: native closes each successful open's uniquely owned handle once.
    let handle = unsafe { Box::from_raw(handle.cast::<Handle>()) };
    // SAFETY: the fixture source outlives context destruction and every handle.
    let source = unsafe { &*handle.source };
    source.handles.set(source.handles.get().wrapping_sub(1));
}

unsafe extern "C" fn header(
    _ctx: *mut proj_sys::PJ_CONTEXT,
    handle: *mut proj_sys::PROJ_NETWORK_HANDLE,
    name: *const c_char,
    _data: *mut c_void,
) -> *const c_char {
    // SAFETY: native lends this open handle and a terminated header name.
    let (handle, name) = unsafe { (&*handle.cast::<Handle>(), CStr::from_ptr(name)) };
    match name.to_bytes() {
        b"Content-Range" => handle.range.borrow().as_ptr(),
        b"ETag" => {
            if handle.version.get() == 0 {
                c"fixture-v1".as_ptr()
            } else {
                c"fixture-v2".as_ptr()
            }
        },
        b"Last-Modified" => c"Wed, 21 Oct 2015 07:28:00 GMT".as_ptr(),
        _ => std::ptr::null(),
    }
}

unsafe extern "C" fn read(
    _ctx: *mut proj_sys::PJ_CONTEXT,
    handle: *mut proj_sys::PROJ_NETWORK_HANDLE,
    offset: u64,
    count: usize,
    buffer: *mut c_void,
    _error_size: usize,
    _error: *mut c_char,
    _data: *mut c_void,
) -> usize {
    // SAFETY: native lends the open handle and the count-byte destination.
    unsafe { transfer(&*handle.cast::<Handle>(), offset, count, buffer) }
}

#[rstest::rstest]
#[case::single(false)]
#[case::joint(true)]
#[cfg_attr(miri, ignore = "Miri cannot execute native PROJ/CPython")]
fn native_reported_replacement_ends_visit_and_rebuilds_reader_facts(#[case] joint: bool) {
    crate::test_support::initialize_python();
    Python::attach(|py| {
        let (_first_owner, first) = fixtures(py, "tiled", false, false, 1.0 / 4096.0);
        let (_second_owner, second) = fixtures(py, "tiled", false, false, 2.0 / 4096.0);
        let source = Box::new(RangeSource {
            versions: [
                std::fs::read(&first).unwrap(),
                std::fs::read(&second).unwrap(),
            ],
            current: Cell::new(0),
            reads: Cell::new(0),
            handles: Cell::new(0),
        });
        let plan = TransformPlan::new("OGC:CRS84", "OGC:CRS84").unwrap();
        let url = format!("https://grid-request.invalid/{first}");
        {
            struct Unpublished<'a>(&'a Cell<bool>);
            impl Drop for Unpublished<'_> {
                fn drop(&mut self) {
                    self.0.set(true);
                }
            }

            // The context/PJ are dropped before source. Every callback and open
            // network handle therefore retains its fixture allocation.
            let pipeline = literal_configured(
                &plan,
                &grid_map(&url, "gridshift", false, false),
                |context| {
                    // SAFETY: this fresh thread-bound context has no PJ yet.
                    // Callback data outlives the pipeline and context below.
                    unsafe {
                        assert_ne!(
                            proj_sys::proj_context_set_network_callbacks(
                                context.as_ptr(),
                                Some(open),
                                Some(close),
                                Some(header),
                                Some(read),
                                std::ptr::from_ref(&*source).cast_mut().cast(),
                            ),
                            0
                        );
                        proj_sys::proj_grid_cache_set_enable(context.as_ptr(), 0);
                        assert_ne!(
                            proj_sys::proj_context_set_enable_network(context.as_ptr(), 1),
                            0
                        );
                    }
                },
            );
            let mut held = request(&plan, &pipeline);
            // Reading the child leaves the parent's separate padded TIFF tile
            // unrequested. A later parent visit must issue a new range read.
            let mut x = [0.0];
            held.execute(&mut x, &mut [0.0], crate::Zt::None).unwrap();
            approx::assert_abs_diff_eq!(x[0], 1.5 / 4096.0, epsilon = 1e-12);
            let revision = held.grid_revision();
            let reads = source.reads.get();
            source.current.set(1);
            let position = 1.0_f64.to_radians();
            let mut replaced = false;
            let dropped = Cell::new(false);
            let mut run = |mut held: TransformRequest<'_>| {
                held.visit_stages(ProjDirection::Forward, |stage| {
                    if stage.event() == StageEvent::Kernel
                        && stage.method().is_some_and(|m| m.to_bytes() == b"gridshift")
                    {
                        replaced |= stage.visit_grid_window(
                            GridPhase::Main,
                            [position, position, position, position],
                            |_| Ok(()),
                        )? == InspectionOutcome::ResourceChanged;
                    }
                    Ok(())
                })?;
                Ok(Unpublished(&dropped))
            };
            let discarded = if joint {
                let unchanged = literal(&plan, "+proj=noop");
                TransformRequest::with_stable_requests(
                    vec![request(&plan, &unchanged), held],
                    |mut requests| run(requests.pop().unwrap()),
                )
            } else {
                held.with_stable_resources(run)
            };
            assert!(
                source.reads.get() > reads,
                "the control must issue real uncached range I/O"
            );
            assert!(
                replaced,
                "native NetworkFile must report the response version change"
            );
            let mut held = request(&plan, &pipeline);
            assert_ne!(held.grid_revision(), revision);
            assert!(discarded.is_err());
            assert!(
                dropped.get(),
                "the resource gate must discard the unpublished result"
            );
            let mut fresh = false;
            held.visit_stages(ProjDirection::Forward, |stage| {
                if stage.event() == StageEvent::Kernel
                    && stage.method().is_some_and(|m| m.to_bytes() == b"gridshift")
                {
                    assert_eq!(
                        stage.visit_grid_window(
                            GridPhase::Main,
                            [position, position, position, position],
                            |view| {
                                if let GridView::Support(support) = view {
                                    assert_eq!(support.status(), GridSupportStatus::Present);
                                    let shift = f64::from(support.values()[0]) * support.scale()[0];
                                    approx::assert_abs_diff_eq!(
                                        shift,
                                        (2.0_f64 / 4096.0).to_radians(),
                                        epsilon = 1e-15
                                    );
                                    fresh = true;
                                }
                                Ok(())
                            }
                        )?,
                        InspectionOutcome::Complete
                    );
                }
                Ok(())
            })
            .unwrap();
            assert!(fresh);
            let mut x = [0.0];
            held.execute(&mut x, &mut [0.0], crate::Zt::None).unwrap();
            approx::assert_abs_diff_eq!(x[0], 3.0 / 4096.0, epsilon = 1e-12);
        }
        assert_eq!(
            source.handles.get(),
            0,
            "all reader handles close with their context"
        );
    });
}
