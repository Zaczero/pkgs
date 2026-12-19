//! Turn the final image's N_OSO debug map into standalone DWARF while its
//! object and archive inputs are still live. The OS linker does not do this.

use std::path::Path;

use object::read::ReadCache;
use object::read::macho::MachOFile64;
use object::{Object, ObjectSection};

use super::operand;
use crate::invocation::{invoke_captured_tool, require_success};
use crate::{LinkControl, LinkError, LinkPlan};

/// Link the staged thin Mach-O image's DWARF into a fresh private bundle.
/// The caller owns staging, publication and cleanup of the bundle and must
/// keep all inputs alive through this call, including after a custom link.
/// Returns false when no object debug map survived the link (e.g. a
/// deliberately stripped custom image or a library without debug records).
pub fn link_dsym(
    plan: &LinkPlan,
    bundle: &Path,
    control: LinkControl<'_>,
) -> Result<bool, LinkError> {
    control.check_admission()?;
    let image = &plan.output_path;
    let name = image
        .file_name()
        .ok_or_else(|| LinkError::Target(format!("missing Mach-O image name in {image:?}")))?;
    let Some(uuid) = inspect(image, false).map_err(|message| LinkError::Driver {
        operation: "read Mach-O debug map",
        message,
    })?
    else {
        return Ok(false);
    };
    let path = std::env::var_os("PATH")
        .map(|value| std::env::split_paths(&value).collect::<Vec<_>>())
        .unwrap_or_default();
    let tool = crate::tool_resolution::llvm_discovery(&path)("dsymutil", "PATH", None).resolve()?;
    // One thin architecture. Do not start a parallel pool independent of the
    // compiler's worker limit. Keep the tool's normal bundle and plist layout.
    let args = [
        "-j".into(),
        "1".into(),
        "-o".into(),
        operand(bundle),
        operand(image),
    ];
    let files = control.files.clone();
    let result = invoke_captured_tool(&tool, &args, control, |output| {
        require_success(&tool, &args, &output, None)?;
        let dwarf = bundle.join("Contents/Resources/DWARF").join(name);
        // Missing N_OSO inputs are warnings, even if *all* debug information
        // was lost. A successful process status alone isn't a dSYM receipt.
        let mut message = match inspect(&dwarf, true) {
            Ok(Some(actual)) if actual == uuid => return Ok(true),
            Err(error) => error,
            Ok(_) => format!(
                "{} does not match the UUID of {}",
                dwarf.display(),
                image.display()
            ),
        };
        if !output.stderr.is_empty() {
            message.push_str(": ");
            message.push_str(String::from_utf8_lossy(&output.stderr).trim());
        }
        Err(LinkError::Driver {
            operation: "validate dsymutil output",
            message,
        })
    });
    if files.is_unknown() {
        plan.preserve_provider_inputs();
    }
    result
}

fn inspect(path: &Path, require_dwarf: bool) -> Result<Option<[u8; 16]>, String> {
    let failure = |message: String| format!("{}: {message}", path.display());
    let file = std::fs::File::open(path).map_err(|error| failure(error.to_string()))?;
    let cache = ReadCache::new(file);
    let object = MachOFile64::<object::Endianness, _>::parse(&cache)
        .map_err(|error| failure(error.to_string()))?;
    if require_dwarf {
        if object
            .section_by_name(".debug_info")
            .is_none_or(|section| section.size() == 0)
        {
            return Err(failure(
                "missing .debug_info; keep debug objects until link completion".into(),
            ));
        }
    } else if !object
        .macho_symbol_table()
        .iter()
        .any(|entry| entry.n_type == object::macho::N_OSO)
    {
        return Ok(None);
    }
    let uuid = object
        .mach_uuid()
        .map_err(|error| failure(error.to_string()))?
        .ok_or_else(|| failure("missing LC_UUID".into()))?;
    Ok(Some(uuid))
}
