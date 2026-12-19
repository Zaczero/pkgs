//! Resolve symbolic addresses and preserve logical offsets within each allocation.

use super::*;

/// A validated absolute target plus its target-byte displacement. Both LLVM
/// globals and assembler-defined sections use the same certified resolution.
pub(crate) struct DataAddress {
    pub(crate) symbol: String,
    pub(crate) addend: Option<i64>,
}
impl<'a> LlvmModuleEmitter<'a> {
    pub(crate) fn data_image_root_size(&self, ty: TypeId) -> Result<u64, CodegenError> {
        self.layout_size(ty)
    }

    pub(crate) fn data_image_blob(
        &self,
        image: &DataImage,
        fingerprint: [u8; 32],
    ) -> Result<String, CodegenError> {
        let namespace = image
            .roots
            .first()
            .map(|root| &root.symbol)
            .or_else(|| {
                image
                    .allocations
                    .first()
                    .map(|allocation| &allocation.symbol)
            })
            .ok_or_else(|| {
                CodegenError::InvalidFunction("data-image has no native binding owner".into())
            })?;
        let fingerprint = fingerprint
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Ok(format!(
            "__jai_image_{}_{fingerprint}",
            self.symbol(namespace)
        ))
    }

    pub(crate) fn native_data_address(
        &self,
        site: &jai_jir::NativeDataSite,
        relocation: &jai_semantic_model::DataImageRelocation,
        image: Option<&data_image::ImagePlacement<'_>>,
    ) -> Result<DataAddress, CodegenError> {
        let invalid = |message: &str| CodegenError::InvalidFunction(format!("{site}: {message}"));
        match &relocation.target {
            DataImageRelocationTarget::Allocation(symbol) => {
                let (base, displacement) = if self
                    .global_data
                    .and_then(|globals| globals.get(symbol))
                    .is_some()
                {
                    (self.symbol(symbol), i128::from(relocation.addend))
                } else if let Some(image) = image {
                    let (carrier, offset) = image
                        .allocation_address(symbol, relocation.addend)
                        .map_err(invalid)?;
                    (carrier.to_owned(), offset)
                } else {
                    return Err(invalid("allocation target has no exact native definition"));
                };
                let displacement = i64::try_from(displacement)
                    .map_err(|_| invalid("allocation displacement overflows"))?;
                Ok(DataAddress {
                    symbol: base,
                    addend: Some(displacement),
                })
            },
            DataImageRelocationTarget::Function(symbol) => {
                if relocation.addend != 0 {
                    return Err(invalid("function relocation has an addend"));
                }
                let name = if let Some(inputs) = self.certified_native_inputs {
                    match inputs.function_relocations().get(site) {
                        Some(jai_jir::NativeFunctionTarget::Body(key)) => inputs
                            .emission_names()
                            .get(key)
                            .ok_or_else(|| invalid("callable has no emitted body"))?,
                        Some(jai_jir::NativeFunctionTarget::External(address)) => &address.symbol,
                        None => return Err(invalid("callable has no exact native binding")),
                    }
                } else if matches!(
                    site,
                    jai_jir::NativeDataSite::CompilerGlobalRelocation { .. }
                ) {
                    return Err(invalid(
                        "Compiler data callable requires certified executable inputs",
                    ));
                } else {
                    symbol
                };
                Ok(DataAddress {
                    symbol: self.symbol(name),
                    addend: None,
                })
            },
        }
    }
}

/// LLVM PIC may make relocated constants writable. Use explicit ELF
/// section flags for R/RX and for writable names where typed IR would select
/// a different storage class. Keep ordinary writable names in typed IR.
pub(crate) fn compiler_section_asm(
    name: &str,
    section: jai_semantic_model::NativeSection,
    format: jai_semantic_model::ObjectFormat,
) -> Result<Option<String>, CodegenError> {
    use jai_semantic_model::NativeDataFlags as F;
    let flags = section.flags();
    match section.section_emission(name, format) {
        None => Err(CodegenError::InvalidFunction(format!(
            "Cannot emit Compiler section `{name}` with {flags:?} permissions in {format:?}."
        ))),
        Some(jai_semantic_model::NativeSectionEmission::IrGlobal) => Ok(None),
        Some(jai_semantic_model::NativeSectionEmission::CoffAssembly) => {
            let access = if section.is_zero_fill() { "bw" } else { "xr" };
            Ok(Some(format!(".pushsection \"{name}\",\"{access}\"\n")))
        },
        Some(jai_semantic_model::NativeSectionEmission::MachOZeroFill) => {
            Err(CodegenError::InvalidFunction(
                "Mach-O zero-fill requires an allocation directive".into(),
            ))
        },
        Some(jai_semantic_model::NativeSectionEmission::ElfAssembly) => {
            // For special RW names, a distinct MC section avoids inheriting a
            // pre-created canonical type (e.g. .init_array or .bss). Reuse
            // its unique ID for every declaration in that same named section.
            let (access, unique) = match flags {
                F::ReadOnly => ("aR", ""),
                F::Executable => ("axR", ""),
                F::Writable => ("awR", ",unique,1"),
            };
            let kind = if section.is_zero_fill() {
                "nobits"
            } else {
                "progbits"
            };
            Ok(Some(format!(
                ".pushsection \"{name}\",\"{access}\",%{kind}{unique}\n"
            )))
        },
    }
}

pub(crate) fn assembly_bytes(output: &mut String, bytes: &[u8]) {
    if !bytes.is_empty() {
        writeln!(
            output,
            ".byte {}",
            bytes
                .iter()
                .map(u8::to_string)
                .collect::<Vec<_>>()
                .join(",")
        )
        .expect("String");
    }
}
