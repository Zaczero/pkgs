use super::{CodeTreeRuntimeError, CodeValue, map_code_tree_error};
use crate::OwnedCode;

/// Mutable VM-facing CodeTree transaction. The editor owns the host journal
/// for its entire lifetime; no partially edited tree is observable.
pub struct CodeTreeEditor<'a> {
    pub(super) store: &'a mut jai_codetree::CodeTreeStore,
    pub(super) journal: jai_codetree::CodeTreeJournal,
    owner: jai_semantic_model::MetadataOwnerId,
}

impl<'a> CodeTreeEditor<'a> {
    fn handle(
        &self,
        value: CodeValue,
    ) -> Result<jai_codetree::CodeNodeHandle, CodeTreeRuntimeError> {
        let actual = value.owner();
        if actual != self.owner {
            return Err(CodeTreeRuntimeError::ForeignOwner {
                expected: self.owner,
                actual,
            });
        }
        Ok(value.node())
    }

    pub fn begin(
        store: &'a mut jai_codetree::CodeTreeStore,
        value: CodeValue,
    ) -> Result<Self, CodeTreeRuntimeError> {
        let expected_owner: jai_semantic_model::MetadataOwnerId = store.owner().into();
        let actual_owner = value.owner();
        if actual_owner != expected_owner {
            return Err(CodeTreeRuntimeError::ForeignOwner {
                expected: expected_owner,
                actual: actual_owner,
            });
        }
        let handle = match value {
            CodeValue::Code(code) => code.handle,
            _ => return Err(CodeTreeRuntimeError::InvalidValue),
        };
        let canonical = store
            .code_handle(handle.version)
            .map_err(map_code_tree_error)?;
        if canonical.root != handle.root {
            return Err(CodeTreeRuntimeError::InvalidNode(handle.root));
        }
        let journal = store
            .begin_journal(handle.version)
            .map_err(map_code_tree_error)?;
        Ok(Self {
            store,
            journal,
            owner: value.owner(),
        })
    }

    pub fn set_text(
        &mut self,
        value: CodeValue,
        text: Option<String>,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_text(handle, text)
            .map_err(map_code_tree_error)
    }

    pub fn set_operator_type(
        &mut self,
        value: CodeValue,
        operator_type: u32,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_operator_type(handle, operator_type)
            .map_err(map_code_tree_error)
    }

    pub fn set_literal_s64(
        &mut self,
        value: CodeValue,
        literal: i64,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_literal_s64(handle, literal)
            .map_err(map_code_tree_error)
    }

    pub fn set_literal_string(
        &mut self,
        value: CodeValue,
        literal: Vec<u8>,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_literal_string(handle, literal)
            .map_err(map_code_tree_error)
    }

    pub fn set_flags(
        &mut self,
        value: CodeValue,
        flags: jai_codetree::CodeNodeFlags,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_flags(handle, flags)
            .map_err(map_code_tree_error)
    }

    pub fn set_identifier_name(
        &mut self,
        value: CodeValue,
        name: String,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_identifier_name(handle, name)
            .map_err(map_code_tree_error)
    }

    pub fn set_declaration_name(
        &mut self,
        value: CodeValue,
        name: String,
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        self.journal
            .set_declaration_name(handle, name)
            .map_err(map_code_tree_error)
    }

    pub fn set_child_edges(
        &mut self,
        value: CodeValue,
        child_edges: &[(
            jai_codetree::CodeChildRole,
            CodeValue,
            jai_codetree::CodeArgumentModifier,
        )],
    ) -> Result<(), CodeTreeRuntimeError> {
        let handle = self.handle(value)?;
        let handles = child_edges
            .iter()
            .map(|(role, child, modifier)| {
                Ok(jai_codetree::CodeNodeChildHandle {
                    modifier: *modifier,
                    role: *role,
                    handle: self.handle(*child)?,
                })
            })
            .collect::<Result<Vec<_>, CodeTreeRuntimeError>>()?;
        self.journal
            .set_child_edges(handle, &handles)
            .map_err(map_code_tree_error)
    }

    pub fn commit(self) -> Result<CodeValue, CodeTreeRuntimeError> {
        let version = self
            .journal
            .commit(self.store)
            .map_err(map_code_tree_error)?;
        let handle = self
            .store
            .code_handle(version)
            .map_err(map_code_tree_error)?;
        Ok(CodeValue::Code(OwnedCode {
            owner: self.owner,
            handle,
        }))
    }
}
