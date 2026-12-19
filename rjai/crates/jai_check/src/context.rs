//! Coordinator-admitted Context members. Knowing an existing member never
//! requires sealing the workspace's Context frontier.

use jai_base::{FileId, TextRange};
use jai_core::SymId;
use jai_intern::layout::align_up;
use jai_intern::{ConstId, FieldLayoutInput, LayoutError, StructLayout, TypeId};
use rustc_hash::FxHashMap;

use crate::{CallInterface, DefId, Fact, WaitTarget};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ContextMember {
    BaseField(u32),
    ExtStorageField(u32),
    ExtConstant(DefId),
}

/// Stable reference recorded by the worker and interpreted by lowering.
pub type ContextMemberRef = ContextMember;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContextField {
    pub name: SymId,
    pub def: DefId,
    pub ty: TypeId,
    /// Parameter names and defaults belong to the declaration, not to
    /// the target installed by the most recent Context override.
    pub interface: Option<CallInterface>,
    pub offset: u64,
    pub storage: FieldLayoutInput,
    pub default: Option<ConstId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ContextSealer {
    pub file: FileId,
    pub span: TextRange,
}

#[derive(Debug)]
pub enum ContextSealState {
    Open,
    Sealed {
        final_layout: StructLayout,
        sealed_by: ContextSealer,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContextError {
    Duplicate(SymId),
    Layout(LayoutError),
    Late(ContextSealer),
    OpenProducers(u32),
}

impl From<LayoutError> for ContextError {
    fn from(error: LayoutError) -> Self {
        Self::Layout(error)
    }
}

pub struct ContextRegistry {
    base_layout: StructLayout,
    base_fields: Box<[ContextField]>,
    ext_fields: Vec<ContextField>,
    members: FxHashMap<SymId, Option<ContextMember>>,
    end: u64,
    align: u64,
    open_producers: u32,
    state: ContextSealState,
}

impl ContextRegistry {
    /// `base_fields` are supplied in physical field order from `Context_Base`.
    /// Preserve its *complete* prefix, including any ABI tail padding.
    pub fn from_preload(
        base_layout: StructLayout,
        base_fields: Box<[ContextField]>,
    ) -> Result<Self, ContextError> {
        let mut members = FxHashMap::default();
        if !base_layout.align.is_power_of_two()
            || !base_layout.size.is_multiple_of(base_layout.align)
            || base_fields.len() != base_layout.field_offsets.len()
        {
            return Err(LayoutError::InvalidShape.into());
        }
        for (i, (field, &offset)) in base_fields
            .iter()
            .zip(&base_layout.field_offsets)
            .enumerate()
        {
            if field.offset != offset
                || !field.storage.align.is_power_of_two()
                || field.storage.align > base_layout.align
                || offset % field.storage.align != 0
                || offset
                    .checked_add(field.storage.size)
                    .is_none_or(|end| end > base_layout.size)
            {
                return Err(LayoutError::InvalidShape.into());
            }
            let index = u32::try_from(i).map_err(|_| LayoutError::Overflow)?;
            if members
                .insert(field.name, Some(ContextMember::BaseField(index)))
                .is_some()
            {
                return Err(ContextError::Duplicate(field.name));
            }
        }
        Ok(Self {
            end: base_layout.size,
            align: base_layout.align,
            base_layout,
            base_fields,
            ext_fields: Vec::new(),
            members,
            open_producers: 0,
            state: ContextSealState::Open,
        })
    }

    /// The wrapper resolves its own field; reserve the name for admission
    /// without adding a field to the embedded base or the extension layout.
    pub fn reserve_wrapper_field(&mut self, name: SymId) {
        self.members.entry(name).or_insert(None);
    }

    pub fn base_layout(&self) -> &StructLayout {
        &self.base_layout
    }
    pub fn extension_fields(&self) -> &[ContextField] {
        &self.ext_fields
    }
    pub fn state(&self) -> &ContextSealState {
        &self.state
    }
    pub fn open_producers(&self) -> u32 {
        self.open_producers
    }

    pub fn register_producer(&mut self) -> Result<(), ContextError> {
        if let ContextSealState::Sealed { sealed_by, .. } = self.state {
            return Err(ContextError::Late(sealed_by));
        }
        self.open_producers = self
            .open_producers
            .checked_add(1)
            .ok_or(LayoutError::Overflow)?;
        Ok(())
    }

    pub fn finish_producer(&mut self) {
        self.open_producers = self
            .open_producers
            .checked_sub(1)
            .expect("registered Context producer");
    }

    pub fn lookup(&self, name: SymId) -> Fact<Option<ContextMemberRef>> {
        if let Some(&member) = self.members.get(&name) {
            return Ok(member);
        }
        match self.state {
            ContextSealState::Open => Err(WaitTarget::ContextFrontier),
            ContextSealState::Sealed { .. } => Ok(None),
        }
    }

    pub fn storage(&self, member: ContextMemberRef) -> Option<&ContextField> {
        match member {
            ContextMember::BaseField(index) => self.base_fields.get(index as usize),
            ContextMember::ExtStorageField(index) => self.ext_fields.get(index as usize),
            ContextMember::ExtConstant(_) => None,
        }
    }

    pub fn admit_constant(
        &mut self,
        name: SymId,
        def: DefId,
    ) -> Result<ContextMemberRef, ContextError> {
        self.check_open()?;
        let member = ContextMember::ExtConstant(def);
        if let Some(&old) = self.members.get(&name) {
            return if old == Some(member) {
                Ok(member)
            } else {
                Err(ContextError::Duplicate(name))
            };
        }
        self.members.insert(name, Some(member));
        Ok(member)
    }

    pub fn admit_field(
        &mut self,
        name: SymId,
        def: DefId,
        ty: TypeId,
        storage: FieldLayoutInput,
        default: Option<ConstId>,
        interface: Option<CallInterface>,
    ) -> Result<ContextMemberRef, ContextError> {
        self.check_open()?;
        if let Some(&existing) = self.members.get(&name) {
            if let Some(member @ ContextMember::ExtStorageField(_)) = existing
                && self.storage(member).is_some_and(|field| {
                    field.def == def
                        && field.ty == ty
                        && field.storage == storage
                        && field.default == default
                        && field.interface == interface
                })
            {
                return Ok(member);
            }
            return Err(ContextError::Duplicate(name));
        }
        let offset = align_up(self.end, storage.align)?;
        let end = offset
            .checked_add(storage.size)
            .ok_or(LayoutError::Overflow)?;
        let align = self.align.max(storage.align);
        align_up(end, align)?; // Ensure final tail padding remains representable.
        let index = u32::try_from(self.ext_fields.len()).map_err(|_| LayoutError::Overflow)?;
        let member = ContextMember::ExtStorageField(index);
        self.ext_fields.push(ContextField {
            name,
            def,
            ty,
            interface,
            offset,
            storage,
            default,
        });
        self.members.insert(name, Some(member));
        self.end = end;
        self.align = align;
        Ok(member)
    }

    fn check_open(&self) -> Result<(), ContextError> {
        if let ContextSealState::Sealed { sealed_by, .. } = self.state {
            Err(ContextError::Late(sealed_by))
        } else {
            Ok(())
        }
    }

    /// Temporary CTFE allocation uses the current extent, not the frontier.
    pub fn current_size(&self) -> u64 {
        align_up(self.end, self.align).expect("admitted Context extent")
    }

    /// Physical size and alignment of the prefix admitted for this execution.
    pub fn current_storage(&self) -> FieldLayoutInput {
        FieldLayoutInput::new(self.current_size(), self.align)
    }

    pub fn final_layout(&self) -> Fact<&StructLayout> {
        match &self.state {
            ContextSealState::Sealed { final_layout, .. } => Ok(final_layout),
            ContextSealState::Open => Err(WaitTarget::ContextFrontier),
        }
    }

    /// The coordinator calls this only at quiescence, after giving active
    /// interceptors their `TYPECHECKED_ALL_WE_CAN` opportunity.
    pub fn seal(&mut self, sealed_by: ContextSealer) -> Result<&StructLayout, ContextError> {
        if matches!(self.state, ContextSealState::Open) {
            if self.open_producers != 0 {
                return Err(ContextError::OpenProducers(self.open_producers));
            }
            let mut field_offsets = self.base_layout.field_offsets.clone();
            field_offsets.extend(self.ext_fields.iter().map(|field| field.offset));
            self.state = ContextSealState::Sealed {
                final_layout: StructLayout {
                    size: self.current_size(),
                    align: self.align,
                    field_offsets,
                },
                sealed_by,
            };
        }
        Ok(self.final_layout().expect("sealed Context"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_members_are_ready_and_growth_never_moves_the_prefix() {
        let def = DefId::from_u32;
        let byte = FieldLayoutInput::new(1, 1);
        let base = ContextField {
            name: SymId::ALLOCATOR,
            def: def(0),
            ty: TypeId::U8,
            interface: None,
            offset: 0,
            storage: byte,
            default: None,
        };
        let mut reg = ContextRegistry::from_preload(
            StructLayout::structure(&[byte]).unwrap(),
            Box::new([base]),
        )
        .unwrap();
        let style = SymId::intern("print_style");
        let tracy = SymId::intern("_Tracy");
        assert_eq!(
            reg.lookup(SymId::ALLOCATOR),
            Ok(Some(ContextMember::BaseField(0)))
        );
        assert_eq!(reg.lookup(style), Err(WaitTarget::ContextFrontier));
        let a = reg
            .admit_field(style, def(1), TypeId::U8, byte, None, None)
            .unwrap();
        assert_eq!(reg.storage(a).unwrap().offset, 1);
        reg.admit_constant(tracy, def(2)).unwrap();
        assert_eq!(
            reg.lookup(tracy),
            Ok(Some(ContextMember::ExtConstant(def(2))))
        );
        assert_eq!(reg.current_size(), 2);
        let b = reg
            .admit_field(
                SymId::TEMP,
                def(3),
                TypeId::S64,
                FieldLayoutInput::new(8, 8),
                None,
                None,
            )
            .unwrap();
        assert_eq!(reg.storage(b).unwrap().offset, 8);
        assert_eq!(reg.storage(a).unwrap().offset, 1);
        let seal = ContextSealer {
            file: FileId(0),
            span: TextRange::new(1, 2),
        };
        reg.register_producer().unwrap();
        assert_eq!(reg.seal(seal), Err(ContextError::OpenProducers(1)));
        reg.finish_producer();
        assert_eq!(reg.seal(seal).unwrap().field_offsets.as_slice(), [0, 1, 8]);
        assert_eq!(reg.lookup(SymId::MAIN), Ok(None));
        assert_eq!(
            reg.admit_constant(SymId::MAIN, def(4)),
            Err(ContextError::Late(seal))
        );
    }
}
