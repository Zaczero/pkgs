//! PROJ grid database introspection (`grid_info`).
//!
//! The public entry point and its typed-context helper stay private in the
//! parent `crs` module, reached via `use super::*`; re-exported at `crs`.
//! Availability admits actual native grid headers in the caller's resource
//! context, independently of coordinate coverage or operation-specific channels.

use crate::crs::{
    CString, CrsError, GridDatabaseInfo, ProjContext, cstring, proj_context_error_message, ptr,
    with_proj_context,
};
use crate::error::Result;

pub(crate) fn grid_info(name: &str) -> Result<GridDatabaseInfo> {
    let name = name.trim();
    if name.is_empty() {
        return Err(CrsError::invalid("grid name is required".to_owned()));
    }
    let grid_name = cstring(name)?;
    with_proj_context(|context| grid_info_for_context(context, name, &grid_name))?
}

/// Resolve database metadata and native grid headers on one resource context.
///
/// Known absent or invalid grid files are unavailable; unknown names and native
/// inspection exceptions remain errors. No coordinate or channel use is admitted.
pub(super) fn grid_info_for_context(
    context: &ProjContext,
    name: &str,
    grid_name: &CString,
) -> Result<GridDatabaseInfo> {
    let mut full_name = ptr::null();
    let mut package_name = ptr::null();
    let mut url = ptr::null();
    let mut direct_download = 0;
    let mut open_license = 0;
    let mut available = 0;
    // SAFETY: DOC-H. Typed live context; grid_name is a live CString; OUT slots
    // are exclusive locals; returned strings are copied immediately.
    let found = unsafe {
        proj_sys::proj_grid_get_info_from_database(
            context.as_ptr(),
            grid_name.as_ptr(),
            &raw mut full_name,
            &raw mut package_name,
            &raw mut url,
            &raw mut direct_download,
            &raw mut open_license,
            &raw mut available,
        )
    };
    if found == 0 {
        return Err(CrsError::message(format!("unknown PROJ grid {name:?}")));
    }
    // Copy context-owned database strings before opening another resource on
    // this same context. Availability requires native header admission, not an
    // unrelated coordinate or an assumed shift-channel interpretation.
    let full_name = proj_c_string!(full_name);
    let package_name = proj_c_string!(package_name);
    let url = proj_c_string!(url);
    let grid_is_readable = if available != 0 {
        // SAFETY: the typed context and CString are live on this thread. Native
        // readers are owned and destroyed inside the synchronous call.
        match unsafe {
            proj_sys::gometry_proj_grid_is_readable(context.as_ptr(), grid_name.as_ptr())
        } {
            1 => true,
            0 => false,
            _ => {
                return Err(CrsError::message(format!(
                    "cannot inspect PROJ grid {name:?}: {}",
                    proj_context_error_message(context)
                )));
            },
        }
    } else {
        false
    };
    Ok(GridDatabaseInfo {
        name: name.to_owned(),
        full_name,
        package_name,
        url,
        direct_download: direct_download != 0,
        available: grid_is_readable,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crs::{OwnedPj, RuntimeConfig, RuntimeState};

    #[rstest::rstest]
    #[case::velocity("ca_nrc_NAD83v70VG.tif")]
    #[case::regional_horizontal("us_noaa_alhpgn.tif")]
    #[case::implicit_null("null")]
    #[cfg_attr(miri, ignore = "Miri cannot open native PROJ grid readers")]
    fn grid_headers_open_without_sampling_or_consuming_prior_native_errors(#[case] name: &str) {
        let state = RuntimeState {
            generation: 0,
            config: std::sync::Arc::new(RuntimeConfig {
                search_paths: Some(vec![crate::test_support::package_path("tests/fixtures")]),
                user_writable_directory: None,
            }),
        };
        let context = ProjContext::new_with_state(&state).unwrap();
        // SAFETY: the context and definition are live on this thread. Adopt any
        // unexpectedly created object immediately so an assertion cannot leak it.
        let invalid = unsafe {
            OwnedPj::try_from_owned(proj_sys::proj_create(
                context.as_ptr(),
                c"+proj=unknown-grid-metadata-control".as_ptr(),
            ))
        };
        assert!(invalid.is_none());
        // SAFETY: the typed context remains live on its creating thread.
        let previous_error = unsafe { proj_sys::proj_context_errno(context.as_ptr()) };
        assert_ne!(previous_error, 0);

        let grid_name = cstring(name).unwrap();
        let info = grid_info_for_context(&context, name, &grid_name).unwrap();
        assert!(info.available, "{info:?}");
        assert_eq!(info.name, name);
        // SAFETY: all header readers have closed; this same context remains live.
        let actual_error = unsafe { proj_sys::proj_context_errno(context.as_ptr()) };
        assert_eq!(actual_error, previous_error);
    }
}
