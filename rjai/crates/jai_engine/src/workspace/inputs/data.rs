use std::rc::Rc;

pub use jai_comptime_protocol::{CompilerDataSegmentCharacteristics, CompilerDataSegmentIndex};

mod backing;
pub use backing::{
    CompilerDataAuthority, CompilerDataBacking, CompilerDataContents, CompilerDataIdentity,
    CompilerGlobalData, GlobalDataBacking,
};
pub(crate) use backing::{DataSegmentRecord, GlobalDataRecord};

use crate::workspace::messages::{AdmittedMessageSlots, WorkspaceMessageDraft};
use crate::workspace::operation::{
    AppliedWorkspaceOperation, CompilerOperationReply, OperationCommitReceiptKind,
};
use crate::workspace::publication::{
    WorkspaceReadSet, WorkspaceRevisionOwner, WorkspaceRevisionPlan,
};
use crate::workspace::{WorkspaceHandle, WorkspaceStore};
use crate::{
    CompilerIntrinsicResponse, WorkspaceError, WorkspaceMessageKind, WorkspaceMessagePayload,
    WorkspacePhase,
};

/// Upper bound for `__jai_global_data_<u32>_<u32>_<u64>`.
pub(in crate::workspace) const GLOBAL_DATA_SYMBOL_CAPACITY: usize = 80;

#[derive(Clone, Debug)]
pub(in crate::workspace) struct PreparedDataSegment {
    workspace: WorkspaceHandle,
    name: String,
    flags: CompilerDataSegmentCharacteristics,
    reads: WorkspaceReadSet,
    pub(in crate::workspace) backing: Option<Rc<dyn CompilerDataBacking>>,
}

#[derive(Clone, Debug)]
pub(in crate::workspace) struct PreparedGlobalData {
    workspace: WorkspaceHandle,
    bytes: GlobalDataBacking,
    flags: CompilerDataSegmentIndex,
    segment: Option<DataSegmentHandle>,
    byte_count: u64,
    symbol: String,
    reads: WorkspaceReadSet,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DataSegmentHandle {
    pub workspace: WorkspaceHandle,
    pub slot: u32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GlobalDataHandle {
    pub workspace: WorkspaceHandle,
    pub slot: u32,
}

/// Only promise placements the selected object emitter can represent unchanged.
fn segment_section(
    name: &str,
    flags: CompilerDataSegmentCharacteristics,
    options: &crate::build_options::PublishedBuildOptions,
) -> Option<jai_semantic_model::NativeSection> {
    use CompilerDataSegmentCharacteristics as C;
    use jai_semantic_model::{NativeDataFlags as F, ObjectFormat};
    let format = options.target().physical().object_format();
    // PE images have no COFF long-name table. The linker also merges
    // $-suffixed contributions and consumes platform metadata sections.
    if options.output_type == crate::OutputType::NO_OUTPUT
        || (format == ObjectFormat::Coff
            && (name.len() > 8
                || name.contains('$')
                || name.starts_with('/')
                || matches!(
                    name,
                    ".bss"
                        | ".tls"
                        | ".CRT"
                        | ".pdata"
                        | ".xdata"
                        | ".reloc"
                        | ".rsrc"
                        | ".edata"
                        | ".idata"
                        | ".didat"
                        | ".drectve"
                ))
            && !matches!(
                options.output_type,
                crate::OutputType::OBJECT_FILE
                    | crate::OutputType::RELOCATABLE
                    | crate::OutputType::STATIC_LIBRARY
                    | crate::OutputType::LLVM_IR
                    | crate::OutputType::BITCODE
            ))
    {
        return None;
    }
    use jai_semantic_model::NativeSection::{FileBacked, ZeroFill};
    let section = if flags == (C::READ | C::WRITE | C::ZEROED) {
        ZeroFill(F::Writable)
    } else if flags == C::READ {
        FileBacked(F::ReadOnly)
    } else if flags == (C::READ | C::WRITE) {
        FileBacked(F::Writable)
    } else if flags == (C::READ | C::EXECUTE) {
        FileBacked(F::Executable)
    } else {
        return None;
    };
    if !section.supports_section(name, format) {
        return None;
    }
    if format == ObjectFormat::Elf
        && !options.commonly_propagated.use_custom_link_command
        && matches!(
            options.output_type,
            crate::OutputType::EXECUTABLE
                | crate::OutputType::POSITION_INDEPENDENT_EXECUTABLE
                | crate::OutputType::DYNAMIC_LIBRARY
                | crate::OutputType::SHARED_LIBRARY
        )
        && (jai_semantic_model::ElfSectionPlacement::for_default_link(name, section.flags())
            == jai_semantic_model::ElfSectionPlacement::Unsupported
            || (section.is_zero_fill() && name == ".dynsym"))
    {
        return None;
    }
    Some(section)
}

impl DataSegmentRecord {
    fn required_section(
        &self,
        options: &crate::build_options::PublishedBuildOptions,
    ) -> Result<jai_semantic_model::NativeSection, WorkspaceError> {
        segment_section(&self.name,self.flags,options).filter(|_| self.supported).ok_or_else(|| WorkspaceError::DataPlacement(format!("Cannot place Compiler data in segment `{}` with the requested characteristics on {} ({}).",self.name,options.target().canonical_name(), options.output_type.as_str())))
    }
}

impl WorkspaceStore {
    fn global_data_placement(
        &self,
        workspace: WorkspaceHandle,
        mode: CompilerDataSegmentIndex,
        segment: Option<DataSegmentHandle>,
    ) -> Result<jai_semantic_model::NativeDataPlacement, WorkspaceError> {
        use CompilerDataSegmentIndex as Index;
        use jai_semantic_model::NativeDataPlacement as P;
        Ok(match (mode, segment) {
            (Index::Writable | Index::WritableNoReset, None) => P::Writable,
            (Index::ReadOnly, None) => P::ReadOnly,
            (Index::Writable | Index::WritableNoReset | Index::ReadOnly | Index::Bss, Some(_)) => {
                return Err(WorkspaceError::ForeignWorkspace);
            },
            (Index::Bss, None) => {
                use CompilerDataSegmentCharacteristics as C;
                let record = self.record(workspace)?;
                let format = record.options.target().physical().object_format();
                let name = (0u64..)
                    .map(|i| match format {
                        jai_semantic_model::ObjectFormat::Coff => format!(".jb{i:x}"),
                        _ if i == 0 => ".rjai.bss".to_owned(),
                        _ => format!(".rjai.bss.{i}"),
                    })
                    .find(|name| !record.segments.iter().any(|s| s.name == *name))
                    .expect("finite section registry");
                let section =
                    segment_section(&name, C::READ | C::WRITE | C::ZEROED, &record.options)
                        .ok_or_else(|| {
                            WorkspaceError::DataPlacement(
                                "Target output does not support writable BSS storage.".into(),
                            )
                        })?;
                P::Segment { name, section }
            },
            (Index::UserSegment, None) => return Err(WorkspaceError::UserSegmentRequired),
            (Index::UserSegment, Some(segment)) => {
                if segment.workspace != workspace {
                    return Err(WorkspaceError::ForeignWorkspace);
                }
                self.validate_segment(segment)?;
                let record = self.record(workspace)?;
                let selected = &record.segments[segment.slot as usize];
                if !selected.authority.belongs_to(self)
                    || selected.authority.identity() != Some(CompilerDataIdentity::Segment(segment))
                {
                    return Err(WorkspaceError::ForeignStoreAuthority);
                }
                P::Segment {
                    name: selected.name.clone(),
                    section: selected.required_section(&record.options)?,
                }
            },
        })
    }
    pub(in crate::workspace) fn prepare_data_segment(
        &self,
        handle: WorkspaceHandle,
        name: String,
        flags: CompilerDataSegmentCharacteristics,
    ) -> Result<PreparedDataSegment, WorkspaceError> {
        let duplicate = self
            .record(handle)?
            .segments
            .iter()
            .any(|existing| existing.name == name && existing.flags == flags);
        if !duplicate {
            self.next_revision(WorkspaceRevisionOwner::Segments(handle))?;
            self.next_revision(WorkspaceRevisionOwner::Messages(handle))?;
        }
        Ok(PreparedDataSegment {
            workspace: handle,
            name,
            flags,
            reads: self.capture_read_set([WorkspaceRevisionOwner::DataAdmission(handle)])?,
            backing: None,
        })
    }

    pub(in crate::workspace) fn prepare_global_data(
        &self,
        handle: WorkspaceHandle,
        bytes: impl Into<GlobalDataBacking>,
        flags: CompilerDataSegmentIndex,
        segment: Option<DataSegmentHandle>,
    ) -> Result<PreparedGlobalData, WorkspaceError> {
        self.global_data_placement(handle, flags, segment)?;
        let bytes = bytes.into();
        let byte_count = bytes.byte_count();
        self.next_revision(WorkspaceRevisionOwner::GlobalData(handle))?;
        let mut symbol = String::new();
        symbol
            .try_reserve_exact(GLOBAL_DATA_SYMBOL_CAPACITY)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        Ok(PreparedGlobalData {
            workspace: handle,
            bytes,
            flags,
            segment,
            byte_count,
            symbol,
            reads: self.capture_read_set([WorkspaceRevisionOwner::DataAdmission(handle)])?,
        })
    }
    pub fn add_data_segment(
        &mut self,
        handle: WorkspaceHandle,
        name: impl Into<String>,
        flags: CompilerDataSegmentCharacteristics,
    ) -> Result<(DataSegmentHandle, bool), WorkspaceError> {
        let AppliedWorkspaceOperation { reply, .. } = self
            .prepare_data_segment(handle, name.into(), flags)?
            .publish(self)?;
        let CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
            handle,
            will_be_created,
        }) = reply
        else {
            unreachable!("data-segment admission owns its typed reply");
        };
        Ok((handle, will_be_created))
    }

    pub fn add_global_data(
        &mut self,
        handle: WorkspaceHandle,
        bytes: impl Into<Vec<u8>>,
        flags: CompilerDataSegmentIndex,
        segment: Option<DataSegmentHandle>,
    ) -> Result<GlobalDataHandle, WorkspaceError> {
        let AppliedWorkspaceOperation { reply, .. } = self
            .prepare_global_data(
                handle,
                GlobalDataBacking::Bytes(bytes.into()),
                flags,
                segment,
            )?
            .publish(self)?;
        let CompilerOperationReply::GlobalData { handle, .. } = reply else {
            unreachable!("global-data admission owns its typed reply");
        };
        Ok(handle)
    }

    pub fn global_data(&self, handle: GlobalDataHandle) -> Result<Vec<u8>, WorkspaceError> {
        self.global_data_backing(handle)?.read_bytes()
    }

    /// Stable object/linker identity for compiler-owned data.  Handles are
    /// generation-checked, so the symbol cannot alias data from another
    /// workspace or a later record lifetime.
    pub fn global_data_symbol(&self, handle: GlobalDataHandle) -> Result<String, WorkspaceError> {
        self.validate_global_data(handle)?;
        Ok(global_data_symbol_name(handle))
    }

    pub fn has_global_data_symbol(&self, symbol: &str) -> bool {
        self.live_workspaces().into_iter().any(|workspace| {
            self.record(workspace).is_ok_and(|record| {
                (0..record.global_data.len()).any(|slot| {
                    symbol
                        == global_data_symbol_name(GlobalDataHandle {
                            workspace,
                            slot: slot as u32,
                        })
                })
            })
        })
    }

    pub fn global_data_entries(
        &self,
        workspace: WorkspaceHandle,
    ) -> Result<Vec<(String, Vec<u8>, CompilerDataSegmentIndex)>, WorkspaceError> {
        self.validate_live(workspace)?;
        let record = self.record(workspace)?;
        record
            .global_data
            .iter()
            .enumerate()
            .map(|(slot, data)| {
                let handle = GlobalDataHandle {
                    workspace,
                    slot: slot as u32,
                };
                Ok((
                    self.global_data_symbol(handle)?,
                    data.backing.read_bytes()?,
                    data.flags,
                ))
            })
            .collect()
    }

    fn data_mutation_allowed(&self, handle: WorkspaceHandle) -> Result<bool, WorkspaceError> {
        let state = &self.record(handle)?.state;
        Ok(state.accepts_data_mutation())
    }
    pub(in crate::workspace) fn validate_segment(
        &self,
        handle: DataSegmentHandle,
    ) -> Result<(), WorkspaceError> {
        self.validate_live(handle.workspace)?;
        if self.records[handle.workspace.slot as usize]
            .as_ref()
            .unwrap()
            .segments
            .get(handle.slot as usize)
            .is_none()
        {
            return Err(WorkspaceError::InvalidSegment(handle));
        }
        Ok(())
    }

    pub(super) fn validate_global_data(
        &self,
        handle: GlobalDataHandle,
    ) -> Result<(), WorkspaceError> {
        self.validate_live(handle.workspace)?;
        if self.records[handle.workspace.slot as usize]
            .as_ref()
            .unwrap()
            .global_data
            .get(handle.slot as usize)
            .is_none()
        {
            return Err(WorkspaceError::InvalidGlobalData(handle));
        }
        Ok(())
    }
}

impl PreparedDataSegment {
    pub(in crate::workspace) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        self.reads.validate(store)?;
        if self.name.is_empty() {
            return Err(WorkspaceError::EmptyName);
        }
        let phase = store.phase(self.workspace)?;
        if !store.data_mutation_allowed(self.workspace)? {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::Typechecking,
            });
        }
        let supported = segment_section(
            &self.name,
            self.flags,
            &store.record(self.workspace)?.options,
        )
        .is_some();
        if let Some(slot) = store
            .record(self.workspace)?
            .segments
            .iter()
            .position(|existing| existing.name == self.name)
        {
            let handle = DataSegmentHandle {
                workspace: self.workspace,
                slot: u32::try_from(slot).map_err(|_| WorkspaceError::SequenceExhausted)?,
            };
            let record = &mut store.record_mut(self.workspace)?.segments[slot];
            if record.flags != self.flags {
                return Err(WorkspaceError::DataPlacement(format!(
                    "Compiler data segment `{}` already has different characteristics.",
                    self.name
                )));
            }
            if record.backing.is_none()
                && let Some(backing) = self.backing
            {
                backing.bind(&record.authority, CompilerDataContents::Token)?;
                record.backing = Some(backing);
            }
            return Ok(AppliedWorkspaceOperation {
                reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
                    handle,
                    will_be_created: supported && record.supported,
                }),
                receipt: OperationCommitReceiptKind::NoChange,
            });
        }

        let slot = u32::try_from(store.record(self.workspace)?.segments.len())
            .map_err(|_| WorkspaceError::SequenceExhausted)?;
        store.preflight_commits(1)?;
        let text = format!("added data segment `{}`", self.name);
        let message = WorkspaceMessageDraft::ordinary(
            WorkspaceMessageKind::DebugDump,
            text.clone(),
            WorkspaceMessagePayload::DebugDump {
                dump_text: text,
                dump_kind: "compiler".into(),
            },
        );
        store
            .record_mut(self.workspace)?
            .segments
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let revisions = store.plan_revision_updates([
            WorkspaceRevisionOwner::Segments(self.workspace),
            WorkspaceRevisionOwner::Messages(self.workspace),
        ])?;
        let authority = CompilerDataAuthority::new(store);
        let retained = store.record(self.workspace)?.terminal_message_reservation;
        let slots = store.admit_message_slots(self.workspace, 1, retained)?;
        let handle = DataSegmentHandle {
            workspace: self.workspace,
            slot,
        };
        authority.publish(CompilerDataIdentity::Segment(handle));
        if let Some(backing) = &self.backing {
            backing.bind(&authority, CompilerDataContents::Token)?;
        }
        Ok(AdmittedDataSegment {
            slots,
            workspace: self.workspace,
            handle,
            name: self.name,
            supported,
            flags: self.flags,
            message,
            revisions,
            backing: self.backing,
            authority,
        }
        .apply())
    }
}

struct AdmittedDataSegment<'a> {
    supported: bool,
    slots: AdmittedMessageSlots<'a>,
    workspace: WorkspaceHandle,
    handle: DataSegmentHandle,
    name: String,
    flags: CompilerDataSegmentCharacteristics,
    message: WorkspaceMessageDraft,
    revisions: WorkspaceRevisionPlan,
    backing: Option<Rc<dyn CompilerDataBacking>>,
    authority: std::sync::Arc<CompilerDataAuthority>,
}

impl AdmittedDataSegment<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let store = self.slots.publish(std::iter::once(self.message));
        store.records[self.workspace.slot as usize]
            .as_mut()
            .expect("data-segment admission retains its workspace")
            .segments
            .push(DataSegmentRecord {
                supported: self.supported,
                name: self.name,
                flags: self.flags,
                backing: self.backing,
                authority: self.authority,
            });
        let revisions = self.revisions.apply(store);
        store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::Intrinsic(CompilerIntrinsicResponse::DataSegment {
                handle: self.handle,
                will_be_created: self.supported,
            }),
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

impl PreparedGlobalData {
    pub(in crate::workspace) fn publish(
        self,
        store: &mut WorkspaceStore,
    ) -> Result<AppliedWorkspaceOperation, WorkspaceError> {
        self.reads.validate(store)?;
        let phase = store.phase(self.workspace)?;
        if !store.data_mutation_allowed(self.workspace)? {
            return Err(WorkspaceError::InvalidPhase {
                phase,
                requested: WorkspacePhase::Typechecking,
            });
        }
        let placement = store.global_data_placement(self.workspace, self.flags, self.segment)?;

        let slot = u32::try_from(store.record(self.workspace)?.global_data.len())
            .map_err(|_| WorkspaceError::SequenceExhausted)?;
        store.preflight_commits(1)?;
        let revisions =
            store.plan_revision_updates([WorkspaceRevisionOwner::GlobalData(self.workspace)])?;
        store
            .record_mut(self.workspace)?
            .global_data
            .try_reserve(1)
            .map_err(|error| WorkspaceError::Allocation(error.to_string()))?;
        let handle = GlobalDataHandle {
            workspace: self.workspace,
            slot,
        };
        let mut symbol = self.symbol;
        fill_global_data_symbol(&mut symbol, handle);
        let authority = CompilerDataAuthority::new(store);
        authority.publish(CompilerDataIdentity::Global(handle));
        let contents = if placement.section().is_zero_fill() {
            CompilerDataContents::ZeroFill
        } else if self.flags == CompilerDataSegmentIndex::WritableNoReset {
            CompilerDataContents::Current
        } else {
            CompilerDataContents::Initial
        };
        self.bytes.bind(&authority, contents)?;
        Ok(AdmittedGlobalData {
            store,
            workspace: self.workspace,
            handle,
            bytes: self.bytes,
            flags: self.flags,
            segment: self.segment,
            byte_count: self.byte_count,
            symbol,
            revisions,
            authority,
        }
        .apply())
    }
}

struct AdmittedGlobalData<'a> {
    store: &'a mut WorkspaceStore,
    workspace: WorkspaceHandle,
    handle: GlobalDataHandle,
    bytes: GlobalDataBacking,
    flags: CompilerDataSegmentIndex,
    segment: Option<DataSegmentHandle>,
    byte_count: u64,
    symbol: String,
    revisions: WorkspaceRevisionPlan,
    authority: std::sync::Arc<CompilerDataAuthority>,
}

impl AdmittedGlobalData<'_> {
    fn apply(self) -> AppliedWorkspaceOperation {
        let record = self.store.records[self.workspace.slot as usize]
            .as_mut()
            .expect("global-data admission retains its workspace");
        record.global_data.push(GlobalDataRecord {
            backing: self.bytes,
            flags: self.flags,
            segment: self.segment,
            authority: self.authority,
        });
        let revisions = self.revisions.apply(self.store);
        self.store.commit();
        AppliedWorkspaceOperation {
            reply: CompilerOperationReply::GlobalData {
                handle: self.handle,
                symbol: self.symbol,
                byte_count: self.byte_count,
            },
            receipt: OperationCommitReceiptKind::Applied(revisions),
        }
    }
}

/// The link symbol of a global-data allocation; a reused workspace slot has a
/// new generation, so its data never takes an old symbol.
pub fn global_data_symbol_name(handle: GlobalDataHandle) -> String {
    let mut symbol = String::with_capacity(GLOBAL_DATA_SYMBOL_CAPACITY);
    fill_global_data_symbol(&mut symbol, handle);
    symbol
}

pub(in crate::workspace) fn fill_global_data_symbol(symbol: &mut String, handle: GlobalDataHandle) {
    fn append_decimal(output: &mut String, mut value: u64) {
        let mut digits = [0; 20];
        let mut start = digits.len();
        loop {
            start -= 1;
            digits[start] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                break;
            }
        }
        output.push_str(
            std::str::from_utf8(&digits[start..]).expect("decimal digits are valid UTF-8"),
        );
    }

    symbol.clear();
    symbol.push_str("__jai_global_data_");
    append_decimal(symbol, u64::from(handle.workspace.slot));
    symbol.push('_');
    append_decimal(symbol, u64::from(handle.slot));
    symbol.push('_');
    append_decimal(symbol, handle.workspace.generation);
}
