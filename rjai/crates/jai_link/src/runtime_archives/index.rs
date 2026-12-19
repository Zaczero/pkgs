//! Identify the runtime via its index and the referenced object's target, not
//! by reading the full staticlib. Retain I/O errors at the file boundary.

use std::cell::Cell;
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;

use jai_semantic_model::{ObjectFormat, Target, TargetCpu};
use object::Object;
use object::read::archive::ArchiveFile;
use object::read::{ReadCache, ReadRef};

#[derive(Default, Debug)]
pub(super) struct IndexedIdentity {
    pub archive: Option<String>,
    pub source: Option<String>,
}

pub(super) fn runtime_archive_identity(
    path: &Path,
    target: Target,
) -> Result<IndexedIdentity, crate::LinkError> {
    read_identity(path, target).map_err(|error| crate::LinkError::RuntimeArchiveRead {
        archive: path.to_owned(),
        kind: error.kind(),
        raw_os_error: error.raw_os_error(),
        message: error.to_string(),
    })
}

fn read_identity(path: &Path, target: Target) -> io::Result<IndexedIdentity> {
    let file = File::open(path)?;
    let len = file.metadata()?.len();
    let error = Cell::new(None);
    let data = IndexData {
        cache: ReadCache::new(IndexFile {
            file,
            len,
            error: &error,
        }),
        len,
        error: &error,
    };
    let decode_error = |e| {
        error
            .take()
            .unwrap_or_else(|| io::Error::new(io::ErrorKind::InvalidData, e))
    };
    let archive = ArchiveFile::parse(&data).map_err(decode_error)?;
    // The index contains linker spellings. Cross receipts use the target's
    // naming convention regardless of the host or archive container format.
    let prefix: &[u8] = match target.object_format() {
        ObjectFormat::MachO => b"_jai_runtime_",
        _ => b"jai_runtime_",
    };
    let mut found = IndexedIdentity::default();
    let mut checked_offset = None;
    for symbol in archive
        .symbols()
        .map_err(decode_error)?
        .into_iter()
        .flatten()
    {
        let symbol = symbol.map_err(decode_error)?;
        let name = symbol.name();
        let Some(name) = name.strip_prefix(prefix) else {
            continue;
        };
        let (slot, kind, identity) = if let Some(value) = name.strip_prefix(b"archive_identity_") {
            (&mut found.archive, "archive", value)
        } else if let Some(value) = name.strip_prefix(b"source_identity_") {
            (&mut found.source, "source", value)
        } else {
            continue;
        };
        if identity.len() != 64 || !identity.iter().all(u8::is_ascii_hexdigit) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("expected 64 hexadecimal digits in runtime {kind} identity"),
            ));
        }
        if slot.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("multiple runtime {kind} identities"),
            ));
        }
        *slot = Some(str::from_utf8(identity).expect("hex is ASCII").to_owned());
        // A single codegen unit may export both markers. Validate every
        // distinct defining member, not the same object twice.
        let offset = symbol.offset();
        if checked_offset.replace(offset.0) == Some(offset.0) {
            continue;
        }
        // Both Apple architectures use the same symbol prefix, as do ELF
        // and COFF. A matching receipt alone cannot establish the target.
        let member = archive.member(offset).map_err(decode_error)?;
        let (offset, size) = member.file_range();
        let object = object::File::parse(data.cache.range(offset, size)).map_err(decode_error)?;
        let format = match target.object_format() {
            ObjectFormat::Elf => object::BinaryFormat::Elf,
            ObjectFormat::Coff => object::BinaryFormat::Coff,
            ObjectFormat::MachO => object::BinaryFormat::MachO,
            ObjectFormat::Wasm => object::BinaryFormat::Wasm,
        };
        let arch = match target.cpu() {
            TargetCpu::X64 => object::Architecture::X86_64,
            TargetCpu::Arm64 => object::Architecture::Aarch64,
            TargetCpu::Wasm64 => object::Architecture::Wasm64,
        };
        if object.format() != format || object.architecture() != arch {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "runtime identity is in a {:?} {:?} object, expected {format:?} {arch:?}",
                    object.format(),
                    object.architecture()
                ),
            ));
        }
    }
    Ok(found)
}

struct IndexFile<'a> {
    file: File,
    len: u64,
    error: &'a Cell<Option<io::Error>>,
}

impl object::read::ReadCacheOps for IndexFile<'_> {
    fn len(&mut self) -> Result<u64, ()> {
        Ok(self.len)
    }
    fn seek(&mut self, pos: u64) -> Result<u64, ()> {
        Seek::seek(&mut self.file, SeekFrom::Start(pos)).map_err(|e| self.error.set(Some(e)))
    }
    fn read(&mut self, buf: &mut [u8]) -> Result<usize, ()> {
        Read::read(&mut self.file, buf).map_err(|e| self.error.set(Some(e)))
    }
    fn read_exact(&mut self, buf: &mut [u8]) -> Result<(), ()> {
        Read::read_exact(&mut self.file, buf).map_err(|e| self.error.set(Some(e)))
    }
}

// ReadCache rejects out-of-file ranges before calling the underlying reader.
// Distinguish such truncated input from an in-bounds but malformed index.
struct IndexData<'a> {
    cache: ReadCache<IndexFile<'a>>,
    len: u64,
    error: &'a Cell<Option<io::Error>>,
}

impl<'a> ReadRef<'a> for &'a IndexData<'_> {
    fn len(self) -> Result<u64, ()> {
        Ok(self.len)
    }
    fn read_bytes_at(self, offset: u64, size: u64) -> Result<&'a [u8], ()> {
        if offset.checked_add(size).is_none_or(|end| end > self.len) {
            self.error.set(Some(io::ErrorKind::UnexpectedEof.into()));
            return Err(());
        }
        self.cache.read_bytes_at(offset, size)
    }
    fn read_bytes_at_until(
        self,
        range: std::ops::Range<u64>,
        delimiter: u8,
    ) -> Result<&'a [u8], ()> {
        let data =
            self.read_bytes_at(range.start, range.end.checked_sub(range.start).ok_or(())?)?;
        let end = data.iter().position(|byte| *byte == delimiter).ok_or(())?;
        Ok(&data[..end])
    }
}
