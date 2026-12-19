//! The lexical Context follows the Jai call ABI. Its publication, used by
//! observers outside that ABI, can have a different predecessor.
use jai_jir::StorageScopeId;

use super::*;

#[derive(Clone, Copy)]
pub(super) enum ContextRestore {
    // Ordinary lexical scopes need only two SSA values.
    Lexical {
        published: ValueId,
        lexical: Option<ValueId>,
    },
    // A caller-directed push can outlive an enclosing temporary binding.
    Linked(ValueId),
}

#[derive(Clone, Copy)]
pub(super) struct ContextStorage {
    current: PlaceId,
    top: PlaceId,
    pointer: TypeId,
}

// A binding's successor inherits both predecessors when an earlier binding
// expires first. Use activation identity, not equality of Context values.
const OLDER: usize = 0;
const NEWER: usize = 1;
const LEXICAL: usize = 2;
const PUBLISHED: usize = 3;
const LINK_WORDS: usize = PUBLISHED + 1;

impl Body<'_, '_, '_> {
    pub(super) fn allocate_context_storage(&mut self) -> Result<()> {
        let context = self.work.bridge.abi_type(AbiType::Context)?;
        let pointer = self
            .work
            .bridge
            .inputs
            .pool
            .intern_type(TypeView::Pointer { pointee: context });
        let current = self.stack(pointer)?;
        let initial = match self.builder.context_value() {
            Some(incoming) => incoming,
            None => self.constant(ConstId::NULL, pointer)?,
        };
        self.builder
            .append_store(self.here()?, current, initial, None)?;
        let top = self.pointer_slot(self.here()?, TypeId::PTR_VOID)?;
        self.context_storage = Some(ContextStorage {
            current,
            top,
            pointer,
        });
        Ok(())
    }

    pub(super) fn current_context(&mut self) -> Result<Option<ValueId>> {
        match self.context_storage {
            Some(storage) => Ok(Some(self.builder.append_load(
                self.here()?,
                storage.current,
                None,
            )?)),
            None => Ok(self.builder.context_value()),
        }
    }

    /// Only a caller-directed push needs linked storage. With no incoming
    /// Context its lexical pointer can be null on the first visit and bound
    /// on the next. Test that pointer, never the published foreign binding.
    pub(super) fn copy_context(
        &mut self,
        place: PlaceId,
        context: TypeId,
        incoming: Option<ValueId>,
        allow_default: bool,
    ) -> Result<()> {
        if let Some(pointer) = incoming {
            let missing = if allow_default && let Some(storage) = self.context_storage {
                let present = self.is_present(pointer, storage.pointer)?;
                Some(self.start_if(present)?)
            } else {
                None
            };
            let current = self.context_place(context, pointer)?;
            let value = self.builder.append_load(self.here()?, current, None)?;
            self.builder
                .append_store(self.here()?, place, value, None)?;
            let Some(missing) = missing else {
                return Ok(());
            };
            let present = self.block.replace(missing);
            let value = self.default_value(context)?;
            self.builder.append_store(missing, place, value, None)?;
            self.join_branch(present)
        } else if allow_default {
            let value = self.default_value(context)?;
            self.builder
                .append_store(self.here()?, place, value, None)?;
            Ok(())
        } else {
            Err(LowerError::Build(jai_jir::BuildError::MissingContext).into())
        }
    }

    pub(super) fn install_context(
        &mut self,
        new: ValueId,
        lexical: Option<ValueId>,
    ) -> Result<ContextRestore> {
        let Some(storage) = self.context_storage else {
            let published = self.builder.append_context_push(self.here()?, new, None)?;
            self.builder.set_context_value(Some(new));
            return Ok(ContextRestore::Lexical { published, lexical });
        };
        let record = self.record(None, LINK_WORDS)?;
        self.link_context(storage, record, new, lexical)?;
        Ok(ContextRestore::Linked(record))
    }

    /// The published link and the caller's pop have exactly the same lifetime.
    /// Put both headers in one allocation; keep the Context itself typed.
    pub(super) fn register_context(
        &mut self,
        scope: StorageScopeId,
        new: ValueId,
        lexical: Option<ValueId>,
    ) -> Result<()> {
        let storage = self
            .context_storage
            .ok_or(invalid("missing caller Context chain"))?;
        let record = self.record(Some(scope), cleanup::FIELDS + LINK_WORDS)?;
        let node = self.record_tail(record, cleanup::FIELDS)?;
        self.link_context(storage, node, new, lexical)?;
        self.register(scope, cleanup::Action::Restore(record))
    }

    fn link_context(
        &mut self,
        storage: ContextStorage,
        record: ValueId,
        new: ValueId,
        lexical: Option<ValueId>,
    ) -> Result<()> {
        let lexical = lexical.ok_or(invalid("missing displaced lexical Context"))?;
        let older = self.builder.append_load(self.here()?, storage.top, None)?;
        let null = self.constant(ConstId::NULL, TypeId::PTR_VOID)?;
        self.write_slot(record, OLDER, TypeId::PTR_VOID, older)?;
        self.write_slot(record, NEWER, TypeId::PTR_VOID, null)?;
        self.write_slot(record, LEXICAL, storage.pointer, lexical)?;
        let present = self.is_present(older, TypeId::PTR_VOID)?;
        let done = self.start_if(present)?;
        self.write_slot(older, NEWER, TypeId::PTR_VOID, record)?;
        self.branch(done, vec![])?;
        self.block = Some(done);
        let published = self.builder.append_context_push(done, new, None)?;
        self.write_slot(record, PUBLISHED, storage.pointer, published)?;
        self.builder.append_store(done, storage.top, record, None)?;
        self.builder
            .append_store(done, storage.current, new, None)?;
        Ok(())
    }

    pub(super) fn restore_captured_context(&mut self, slot: PlaceId) -> Result<()> {
        let record = self.builder.append_load(self.here()?, slot, None)?;
        let present = self.is_present(record, TypeId::PTR_VOID)?;
        let done = self.start_if(present)?;
        let null = self.constant(ConstId::NULL, TypeId::PTR_VOID)?;
        self.builder.append_store(self.here()?, slot, null, None)?;
        self.restore_context(ContextRestore::Linked(record))?;
        self.branch(done, vec![])?;
        self.block = Some(done);
        Ok(())
    }

    pub(super) fn restore_context(&mut self, restore: ContextRestore) -> Result<()> {
        let record = match restore {
            ContextRestore::Lexical { published, lexical } => {
                self.builder
                    .append_context_restore(self.here()?, published, None)?;
                self.builder.set_context_value(lexical);
                return Ok(());
            },
            ContextRestore::Linked(record) => record,
        };
        let storage = self
            .context_storage
            .ok_or(invalid("missing Context chain"))?;
        let older = self.read_slot(record, OLDER, TypeId::PTR_VOID)?;
        let newer = self.read_slot(record, NEWER, TypeId::PTR_VOID)?;
        let lexical = self.read_slot(record, LEXICAL, storage.pointer)?;
        let published = self.read_slot(record, PUBLISHED, storage.pointer)?;
        let present = self.is_present(older, TypeId::PTR_VOID)?;
        let check_top = self.start_if(present)?;
        self.write_slot(older, NEWER, TypeId::PTR_VOID, newer)?;
        self.branch(check_top, vec![])?;
        self.block = Some(check_top);
        let survives = self.is_present(newer, TypeId::PTR_VOID)?;
        let pop = self.start_if(survives)?;
        self.write_slot(newer, OLDER, TypeId::PTR_VOID, older)?;
        self.write_slot(newer, LEXICAL, storage.pointer, lexical)?;
        self.write_slot(newer, PUBLISHED, storage.pointer, published)?;
        let bypass = self.block;
        self.block = Some(pop);
        self.builder.append_store(pop, storage.top, older, None)?;
        self.builder
            .append_store(pop, storage.current, lexical, None)?;
        self.builder.append_context_restore(pop, published, None)?;
        self.join_branch(bypass)
    }
}
