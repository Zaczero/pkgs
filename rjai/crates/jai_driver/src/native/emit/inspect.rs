//! Source listings and procedure excerpts from the actual optimized unit, without linking.
use jai_codegen_llvm::{ProcedureFormat, ProcedureView};
use jai_session::Target;

use super::*;
mod assembly;

#[derive(Clone, Copy)]
pub(super) enum View<'a> {
    Procedure(ProcedureView<'a>),
    Assembly(&'a Path, jai_codegen_llvm::CodegenMode),
}

/// The selection must belong to this exact program. File listings always
/// use one complete assembly unit, independent of frontend worker count.
/// Pass `Normal` in reusable processes. `SourceAssembly` reserves the process
/// for file listings only; a procedure excerpt always uses normal codegen.
pub fn inspect_native(
    prepared: PreparedNativeOutput,
    options: &NativeBuildOptions,
    context: NativeEmissionContext<'_>,
    selection: jai_session::CodeSelection,
    format: ProcedureFormat,
    assembly_process: jai_codegen_llvm::CodegenMode,
) -> Result<String, DriverError> {
    let target = prepared.frozen_target.physical();
    let view = match &selection {
        jai_session::CodeSelection::Procedure(symbol) => {
            View::Procedure(ProcedureView { symbol, format })
        },
        jai_session::CodeSelection::Assembly { path, .. } => {
            // Compile-time code can change build options after CLI validation.
            if options.debug_format.is_none() {
                return Err(inspection_error(
                    "source-linked assembly requires debug info; the workspace disabled it",
                ));
            }
            View::Assembly(path, assembly_process)
        },
    };
    let emission = finish_custody_result(
        emit_native(prepared, options, &context, Some(view)),
        &context.control.files,
    )?;
    let Product::Module(bytes) = emission.product else {
        unreachable!("procedure inspection requests a text module")
    };
    let text = std::str::from_utf8(&bytes)
        .map_err(|_| inspection_error("LLVM inspection output is not valid UTF-8"))?;
    let View::Procedure(view) = view else {
        let jai_session::CodeSelection::Assembly {
            path,
            procedures,
            wrapper,
        } = selection
        else {
            unreachable!()
        };
        return Ok(assembly::listing(text, target, &path, procedures, wrapper));
    };
    extract(text, target, view).ok_or_else(|| {
        inspection_error("no standalone definition remains after optimization; inspect a caller or try without --release")
    })
}

fn inspection_error(message: &str) -> DriverError {
    DriverError::Diagnostic(DriverDiagnostic::source_free(
        jai_base::UnitId(0),
        message,
        0,
    ))
}

fn extract(text: &str, target: Target, view: ProcedureView<'_>) -> Option<String> {
    let symbol = view.symbol;
    let mut lines = text.lines();
    let start = match view.format {
        ProcedureFormat::Ir => {
            let marker = format!("@{symbol}(");
            lines.find(|l| l.starts_with("define ") && l.contains(&marker))?
        },
        ProcedureFormat::Assembly => {
            lines.find(|line| assembly::definition(target, line) == Some(symbol))?
        },
    };
    let mut result = format!("{start}\n");
    for line in lines {
        let end = match view.format {
            ProcedureFormat::Ir => (line == "}").then_some(assembly::End::After),
            ProcedureFormat::Assembly => assembly::end(target, symbol, line.trim()),
        };
        if !matches!(end, Some(assembly::End::Before)) {
            result.push_str(line);
            result.push('\n');
        }
        if end.is_some() {
            return Some(result);
        }
    }
    (view.format == ProcedureFormat::Assembly && assembly::implicit_end(target)).then_some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn excerpts_need_neither_debug_info_nor_unwind_tables() {
        let view = ProcedureView {
            symbol: "user",
            format: ProcedureFormat::Assembly,
        };
        let darwin = "user:\nretq\n_user:\njmp LBB0_1\nLBB0_1:\nretq\n_hidden:\nretq\n";
        assert_eq!(
            extract(darwin, Target::MacosX64, view).unwrap(),
            "_user:\njmp LBB0_1\nLBB0_1:\nretq\n"
        );
        let coff = "_user:\nretq\nuser:\nretq\n";
        assert_eq!(
            extract(coff, Target::WindowsX64, view).unwrap(),
            "user:\nretq\n"
        );
        assert!(extract(coff, Target::LinuxX64, view).is_none());
    }

    #[test]
    fn name_must_match_definition_not_reference_or_prefix() {
        let asm = "other:\n\tcall fn\nfn2:\n\tret\nfn:\n\tret\n\t.size fn, .-fn\nnext:\n";
        let view = ProcedureView {
            symbol: "fn",
            format: ProcedureFormat::Assembly,
        };
        assert_eq!(
            extract(asm, Target::LinuxX64, view).unwrap(),
            "fn:\n\tret\n\t.size fn, .-fn\n"
        );
        let ir =
            "declare void @fn()\ndefine void @fn2() {\n}\ndefine void @fn() {\n  ret void\n}\n";
        assert_eq!(
            extract(ir, Target::LinuxX64, ProcedureView {
                format: ProcedureFormat::Ir,
                ..view
            })
            .unwrap(),
            "define void @fn() {\n  ret void\n}\n"
        );
    }
}
