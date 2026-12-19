//! Whether a linked ELF image is dynamic, read from its program headers,
//! the target interpreter and ELF input policy for final links.

use std::path::Path;

use jai_semantic_model::{FrozenTarget, Target, TripleEnv};
use object::endian::U32;
use object::read::ReadRef as _;
use object::{Endianness, elf};

use crate::LinkError;

/// Mark LLVM's optional accelerator table for exclusion at the final ELF link.
/// Apply only to compiler-owned debug objects, before writing them: the linker
/// cannot distinguish them from foreign objects by filename. The intermediate
/// still has the index, but GDB and dwarfdump read the actual DIEs in the image
/// (LLVM #228908: missing synthetic DW_OP_convert base types in the index).
pub fn exclude_elf_debug_index(bytes: &mut [u8]) -> Result<(), LinkError> {
    use object::read::elf::FileHeader as _;
    use object::{LittleEndian as LE, pod};

    let invalid = |e: object::Error| LinkError::Driver {
        operation: "read LLVM ELF debug section headers",
        message: e.to_string(),
    };
    let header = elf::FileHeader64::<LE>::parse(&*bytes).map_err(invalid)?;
    let sections = header.sections(LE, &*bytes).map_err(invalid)?;
    let Some((index, section)) = sections.section_by_name(LE, b".debug_names") else {
        return Ok(());
    };
    let flags = section.sh_flags.get(LE);
    if section.sh_type.get(LE) == elf::SHT_PROGBITS && flags & u64::from(elf::SHF_ALLOC) == 0 {
        // sections() checked the complete table, including entry size and alignment.
        let start = header.e_shoff.get(LE) as usize;
        let count = sections.len();
        let (table, _) =
            pod::slice_from_bytes_mut::<elf::SectionHeader64<LE>>(&mut bytes[start..], count)
                .expect("validated ELF section table");
        table[index.0]
            .sh_flags
            .set(LE, flags | u64::from(elf::SHF_EXCLUDE));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ElfLinkage {
    Static,
    Dynamic,
}

pub(crate) fn elf_linkage(path: &Path) -> Result<Option<ElfLinkage>, LinkError> {
    let bytes = std::fs::read(path).map_err(|error| LinkError::Driver {
        operation: "inspect linked ELF",
        message: format!("cannot read {}: {error}", path.display()),
    })?;
    if bytes.get(..4) != Some(b"\x7fELF") {
        return Ok(None);
    }
    if bytes.get(5) != Some(&1) {
        return Err(LinkError::Driver {
            operation: "inspect linked ELF",
            message: format!(
                "linked ELF {} uses an unsupported byte order",
                path.display()
            ),
        });
    }
    let is_dynamic = match bytes.get(4) {
        Some(&1) => has_dynamic_segment::<elf::FileHeader32<Endianness>>(&bytes),
        Some(&2) => has_dynamic_segment::<elf::FileHeader64<Endianness>>(&bytes),
        _ => Err("incomplete header"),
    }
    .map_err(|message| LinkError::Driver {
        operation: "inspect linked ELF",
        message: format!("linked ELF {} {message}", path.display()),
    })?;
    Ok(Some(if is_dynamic {
        ElfLinkage::Dynamic
    } else {
        ElfLinkage::Static
    }))
}

fn has_dynamic_segment<Header: object::read::elf::FileHeader>(
    bytes: &[u8],
) -> Result<bool, &'static str> {
    let header = Header::parse(bytes).map_err(|_| "has an incomplete header")?;
    let endian = header.endian().map_err(|_| "has an incomplete header")?;
    let program_header_offset: u64 = header.e_phoff(endian).into();
    let program_header_count = u64::from(header.e_phnum(endian));
    let entry_size = u64::from(header.e_phentsize(endian));
    let table_size = entry_size
        .checked_mul(program_header_count)
        .and_then(|size| program_header_offset.checked_add(size))
        .ok_or("has an invalid program-header table")?;
    let minimum_entry_size = u64::try_from(std::mem::size_of::<U32<Header::Endian>>())
        .map_err(|_| "has an invalid program-header table")?;
    let file_size =
        u64::try_from(bytes.len()).map_err(|_| "has an invalid program-header table")?;
    if entry_size < minimum_entry_size || table_size > file_size {
        return Err("has an invalid program-header table");
    }

    // Preserve linkage inspection's minimum four-byte stride: only p_type is
    // relevant here, while the high-level slice API requires native entry size.
    for index in 0..program_header_count {
        let offset = program_header_offset
            .checked_add(
                index
                    .checked_mul(entry_size)
                    .ok_or("has an invalid program-header table")?,
            )
            .ok_or("has an invalid program-header table")?;
        let kind = bytes
            .read_at::<U32<Header::Endian>>(offset)
            .map_err(|_| "has an invalid program-header table")?
            .get(endian);
        if kind == elf::PT_DYNAMIC {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The program interpreter a dynamic Linux image of `target` names: the C
/// library's dynamic loader at the path its ABI fixes for the architecture.
/// A freestanding, `linux-elf`, or non-Linux target has none.
pub(crate) fn elf_interpreter(target: &FrozenTarget) -> Result<&'static str, LinkError> {
    match (target.physical(), target.triple().environment()) {
        (Target::LinuxX64, TripleEnv::Gnu) => Ok("/lib64/ld-linux-x86-64.so.2"),
        (Target::LinuxArm64, TripleEnv::Gnu) => Ok("/lib/ld-linux-aarch64.so.1"),
        (Target::LinuxX64, TripleEnv::Musl) => Ok("/lib/ld-musl-x86_64.so.1"),
        (Target::LinuxArm64, TripleEnv::Musl) => Ok("/lib/ld-musl-aarch64.so.1"),
        _ => Err(LinkError::Target(format!(
            "target `{}` with triple `{}` has no known ELF dynamic loader",
            target.physical().name(),
            target.codegen_triple()
        ))),
    }
}
