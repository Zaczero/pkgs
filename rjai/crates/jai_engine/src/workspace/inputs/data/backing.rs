use std::any::Any;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use super::{
    CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex, DataSegmentHandle,
    GlobalDataHandle,
};
use crate::workspace::publication::WorkspaceAuthority;
use crate::{WorkspaceError, WorkspaceHandle, WorkspaceStore};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompilerDataContents {
    Token,
    Initial,
    Current,
    ZeroFill,
}

/// Addressable storage supplied by the execution owner. Implementations must not
/// retain the execution's memory domain: stored procedures can retain this store.
pub trait CompilerDataBacking: std::fmt::Debug + Any {
    fn byte_count(&self) -> u64;
    fn read_bytes(&self) -> Result<Vec<u8>, WorkspaceError>;
    /// Bind a published authority to this storage, or return its failure
    /// without changing the backing. Before returning a guest view retain the
    /// admitted lanes and symbolic edges for modes with reset semantics. A
    /// segment token has no emitted contents. Zero-fill requires initialized zero
    /// bytes with no outgoing reference in the supplied logical view.
    fn bind(
        &self,
        authority: &Arc<CompilerDataAuthority>,
        contents: CompilerDataContents,
    ) -> Result<(), WorkspaceError>;
    fn as_any(&self) -> &dyn Any;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompilerDataIdentity {
    Segment(DataSegmentHandle),
    Global(GlobalDataHandle),
}

#[derive(Debug)]
pub struct CompilerDataAuthority {
    store: WorkspaceAuthority,
    identity: OnceLock<CompilerDataIdentity>,
    revoked: AtomicBool,
}

impl CompilerDataAuthority {
    pub(super) fn new(store: &WorkspaceStore) -> Arc<Self> {
        Arc::new(Self {
            store: store.authority.clone(),
            identity: OnceLock::new(),
            revoked: AtomicBool::new(false),
        })
    }

    pub(super) fn publish(&self, identity: CompilerDataIdentity) {
        self.identity
            .set(identity)
            .expect("compiler-data authority is published once");
    }

    pub(crate) fn invalidate(&self) {
        self.revoked.store(true, Ordering::Release);
    }

    pub fn identity(&self) -> Option<CompilerDataIdentity> {
        if self.revoked.load(Ordering::Acquire) {
            None
        } else {
            self.identity.get().copied()
        }
    }

    pub fn belongs_to(&self, store: &WorkspaceStore) -> bool {
        self.identity().is_some() && self.store == store.authority
    }

    pub fn belongs_to_store_identity(&self, identity: u64) -> bool {
        self.identity().is_some() && self.store.identity() == identity
    }
}

impl PartialEq for CompilerDataAuthority {
    fn eq(&self, other: &Self) -> bool {
        self.store == other.store && self.identity() == other.identity()
    }
}

impl Eq for CompilerDataAuthority {}

#[derive(Clone, Debug)]
pub enum GlobalDataBacking {
    Bytes(Vec<u8>),
    Addressable(Rc<dyn CompilerDataBacking>),
}

impl PartialEq for GlobalDataBacking {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Bytes(a), Self::Bytes(b)) => a == b,
            (Self::Addressable(a), Self::Addressable(b)) => Rc::ptr_eq(a, b),
            _ => false,
        }
    }
}

impl Eq for GlobalDataBacking {}

impl GlobalDataBacking {
    pub fn byte_count(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::Addressable(backing) => backing.byte_count(),
        }
    }

    pub fn read_bytes(&self) -> Result<Vec<u8>, WorkspaceError> {
        match self {
            Self::Bytes(bytes) => Ok(bytes.clone()),
            Self::Addressable(backing) => backing.read_bytes(),
        }
    }

    pub(super) fn bind(
        &self,
        authority: &Arc<CompilerDataAuthority>,
        contents: CompilerDataContents,
    ) -> Result<(), WorkspaceError> {
        match self {
            Self::Addressable(backing) => backing.bind(authority, contents)?,
            Self::Bytes(bytes)
                if contents == CompilerDataContents::ZeroFill && bytes.iter().any(|&b| b != 0) =>
            {
                return Err(WorkspaceError::DataPlacement(
                    "Zero-fill Compiler data needs initialized zero bytes without references."
                        .into(),
                ));
            },
            Self::Bytes(_) => (),
        }
        Ok(())
    }
}

impl From<Vec<u8>> for GlobalDataBacking {
    fn from(bytes: Vec<u8>) -> Self {
        Self::Bytes(bytes)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DataSegmentRecord {
    pub supported: bool,
    pub name: String,
    pub flags: CompilerDataSegmentCharacteristics,
    pub backing: Option<Rc<dyn CompilerDataBacking>>,
    pub authority: Arc<CompilerDataAuthority>,
}

impl PartialEq for DataSegmentRecord {
    fn eq(&self, other: &Self) -> bool {
        self.name == other.name && self.flags == other.flags
    }
}

impl Eq for DataSegmentRecord {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct GlobalDataRecord {
    pub backing: GlobalDataBacking,
    pub flags: CompilerDataSegmentIndex,
    pub segment: Option<DataSegmentHandle>,
    pub authority: Arc<CompilerDataAuthority>,
}

#[derive(Clone, Debug)]
pub struct CompilerGlobalData {
    pub handle: GlobalDataHandle,
    pub symbol: String,
    pub backing: GlobalDataBacking,
    pub flags: CompilerDataSegmentIndex,
    pub placement: jai_semantic_model::NativeDataPlacement,
}

impl WorkspaceStore {
    /// Every section promised by this workspace, including declarations with
    /// no placed bytes. Revalidate against the actual selected output.
    pub fn compiler_sections(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<std::collections::BTreeMap<String, jai_semantic_model::NativeSection>, WorkspaceError>
    {
        let record = self.record(workspace)?;
        let mut sections: std::collections::BTreeMap<_, _> = record
            .segments
            .iter()
            .filter(|s| s.supported)
            .map(|s| Ok((s.name.clone(), s.required_section(&record.options)?)))
            .collect::<Result<_, WorkspaceError>>()?;
        if record
            .global_data
            .iter()
            .any(|g| g.flags == CompilerDataSegmentIndex::Bss)
        {
            let placement =
                self.global_data_placement(workspace, CompilerDataSegmentIndex::Bss, None)?;
            if let jai_semantic_model::NativeDataPlacement::Segment { name, section } = placement {
                sections.insert(name, section);
            }
        }
        Ok(sections)
    }
    pub fn compiler_global_data(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<Vec<CompilerGlobalData>, WorkspaceError> {
        let record = self.record(workspace)?;
        record
            .global_data
            .iter()
            .enumerate()
            .map(|(slot, data)| {
                let handle = GlobalDataHandle {
                    workspace,
                    slot: u32::try_from(slot).map_err(|_| WorkspaceError::SequenceExhausted)?,
                };
                if !data.authority.belongs_to(self)
                    || data.authority.identity() != Some(CompilerDataIdentity::Global(handle))
                {
                    return Err(WorkspaceError::ForeignStoreAuthority);
                }
                Ok(CompilerGlobalData {
                    handle,
                    symbol: self.global_data_symbol(handle)?,
                    backing: data.backing.clone(),
                    flags: data.flags,
                    placement: self.global_data_placement(workspace, data.flags, data.segment)?,
                })
            })
            .collect()
    }

    pub fn global_data_backing(
        &self,
        handle: GlobalDataHandle,
    ) -> Result<&GlobalDataBacking, WorkspaceError> {
        self.validate_global_data(handle)?;
        Ok(&self.record(handle.workspace)?.global_data[handle.slot as usize].backing)
    }

    pub fn data_segment_backing(
        &self,
        handle: DataSegmentHandle,
    ) -> Result<Option<&Rc<dyn CompilerDataBacking>>, WorkspaceError> {
        self.validate_segment(handle)?;
        Ok(
            self.record(handle.workspace)?.segments[handle.slot as usize]
                .backing
                .as_ref(),
        )
    }
}
