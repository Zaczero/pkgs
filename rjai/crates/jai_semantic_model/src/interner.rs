//! Canonical interning of semantic types and verification of the interned graph.

use std::collections::BTreeMap;

use crate::interner_index::InternerIndex;
use crate::{AggregateArgument, AggregateStore, PrimitiveType, Type, TypeId, aggregates};

#[derive(Clone, Debug, Default)]
pub struct TypeInterner {
    types: crate::record_slots::RecordSlots<Type>,
    domain: crate::record_slots::ValueRecordDomain,
    // Snapshots share the reverse indexes as well as their by-ID records.
    // The recursive pointer's spelling and its closing edge alias one ID.
    ids: InternerIndex<std::sync::Arc<Type>, TypeId>,
    pointer_knots: InternerIndex<crate::RecursivePointerAlias, TypeId>,
    detailed_counters: bool,
    counters: TypeInternerCounters,
}

/// Borrow a type table for reading and append-only interning. The table
/// cannot be replaced or truncated through this capability.
pub struct TypeAppend<'a>(&'a mut TypeInterner);

impl std::ops::Deref for TypeAppend<'_> {
    type Target = TypeInterner;

    fn deref(&self) -> &Self::Target {
        self.0
    }
}

impl TypeAppend<'_> {
    pub fn reborrow(&mut self) -> TypeAppend<'_> {
        TypeAppend(self.0)
    }

    pub fn intern(&mut self, input: impl Into<crate::TypeInternInput>) -> TypeId {
        self.0.intern(input)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct TypeInternerCounters {
    pub(crate) hits: u64,
    pub(crate) key_width_bytes: u64,
}

impl TypeInterner {
    pub(crate) fn records(&self) -> &crate::record_slots::RecordSlots<Type> {
        &self.types
    }

    pub fn append_types(&mut self) -> TypeAppend<'_> {
        TypeAppend(self)
    }

    pub(crate) fn from_selected_records(records: BTreeMap<TypeId, std::sync::Arc<Type>>) -> Self {
        let types = crate::record_slots::RecordSlots::selected(
            records
                .into_iter()
                .map(|(id, record)| (id.0 as usize, record)),
        );
        Self {
            domain: crate::record_slots::ValueRecordDomain::for_projection(&types),
            types,
            ids: InternerIndex::projected(),
            pointer_knots: InternerIndex::projected(),
            detailed_counters: jai_base::BuildCounters::is_active(),
            counters: TypeInternerCounters::default(),
        }
    }

    fn projected_reverse_types(&self) -> BTreeMap<std::sync::Arc<Type>, TypeId> {
        let mut ids: BTreeMap<_, _> = self
            .types
            .indexed()
            .map(|(index, ty)| (std::sync::Arc::clone(ty), TypeId(index as u32)))
            .collect();
        for (index, record) in self.types.indexed() {
            if let Type::RecursiveAlias { pointee, .. } = record.as_ref() {
                ids.insert(
                    std::sync::Arc::new(Type::Pointer {
                        pointee: *pointee,
                        typed: true,
                    }),
                    TypeId(index as u32),
                );
            }
        }
        ids
    }

    fn projected_pointer_knots(&self) -> BTreeMap<crate::RecursivePointerAlias, TypeId> {
        self.types
            .indexed()
            .filter_map(|(i, record)| match record.as_ref() {
                Type::RecursiveAlias { declaration, .. } => {
                    Some((declaration.clone(), TypeId(i as u32)))
                },
                _ => None,
            })
            .collect()
    }

    pub fn new() -> Self {
        let mut interner = Self {
            detailed_counters: jai_base::BuildCounters::is_active(),
            ..Self::default()
        };
        // Keep every target-independent primitive canonical from the start.
        // Lowering paths such as C default argument promotions need the
        // promoted `s32`/`f64` identity even when the source file never names
        // that type directly; lazily inventing a second identity at an ABI
        // boundary would make cross-unit type remapping unstable.
        for ty in Self::builtin_types() {
            interner.intern(ty);
        }
        interner
    }

    pub(crate) fn builtin_types() -> impl Iterator<Item = Type> {
        [
            Type::Error,
            Type::Primitive(PrimitiveType::Void),
            Type::Primitive(PrimitiveType::Bool),
            Type::Primitive(PrimitiveType::U8),
            Type::Primitive(PrimitiveType::U16),
            Type::Primitive(PrimitiveType::U32),
            Type::Primitive(PrimitiveType::U64),
            Type::Primitive(PrimitiveType::U128),
            Type::Primitive(PrimitiveType::S8),
            Type::Primitive(PrimitiveType::S16),
            Type::Primitive(PrimitiveType::S32),
            Type::Primitive(PrimitiveType::S64),
            Type::Primitive(PrimitiveType::S128),
            Type::Primitive(PrimitiveType::F32),
            Type::Primitive(PrimitiveType::F64),
            Type::Primitive(PrimitiveType::String),
            Type::Primitive(PrimitiveType::Type),
            Type::Primitive(PrimitiveType::Any),
            Type::Primitive(PrimitiveType::Code),
            Type::Primitive(PrimitiveType::CodeNode),
        ]
        .into_iter()
    }

    pub fn intern(&mut self, input: impl Into<crate::TypeInternInput>) -> TypeId {
        let ty = match input.into() {
            crate::TypeInternInput::Type(Type::RecursiveAlias { declaration, .. })
            | crate::TypeInternInput::RecursivePointer(declaration) => {
                if let Some(&root) = self
                    .pointer_knots
                    .get(&declaration, || self.projected_pointer_knots())
                {
                    return root;
                }
                // No ID escapes until all records are installed. This is a cycle of
                // numeric TypeIds only; checked Header products stay strictly acyclic.
                let root = TypeId(self.domain.next(self.types.len(), declaration.depth.get()));
                let pointee = TypeId(
                    root.0
                        .checked_add(declaration.depth.get() - 1)
                        .expect("type id space exhausted"),
                );
                let actual = self.intern_record(Type::RecursiveAlias {
                    declaration: declaration.clone(),
                    pointee,
                });
                assert_eq!(actual, root);
                let mut target = root;
                for _ in 1..declaration.depth.get() {
                    target = self.intern_record(Type::Pointer {
                        pointee: target,
                        typed: true,
                    });
                }
                assert_eq!(target, pointee);
                self.ids.insert(
                    std::sync::Arc::new(Type::Pointer {
                        pointee,
                        typed: true,
                    }),
                    root,
                );
                self.pointer_knots.insert(declaration, root);
                return root;
            },
            crate::TypeInternInput::Type(ty) => ty,
        };
        self.intern_record(ty)
    }

    fn intern_record(&mut self, ty: Type) -> TypeId {
        let ty = match ty {
            Type::Procedure {
                parameters,
                returns,
                return_names: _,
                directives,
                must_returns: _,
                generic_parameters,
                calling_convention,
                context,
                variadic_parameter,
                specialization_key,
            } if returns.len() == 1
                && matches!(
                    self.get(returns[0]),
                    Some(Type::Primitive(PrimitiveType::Void))
                ) =>
            {
                // `() {}` and `() -> void` denote the same callable type. Keep
                // that identity in the type system so sema and JIR do not
                // manufacture a value for the spelling of a void return.
                Type::Procedure {
                    parameters,
                    returns: Vec::new(),
                    return_names: Vec::new(),
                    directives,
                    must_returns: Vec::new(),
                    generic_parameters,
                    calling_convention,
                    context,
                    variadic_parameter,
                    specialization_key,
                }
            },
            ty => ty,
        };
        if self.detailed_counters {
            self.counters.key_width_bytes += intern_key_width_bytes(&ty) as u64;
        }
        if let Some(id) = self.find(&ty) {
            if self.detailed_counters {
                self.counters.hits += 1;
            }
            return id;
        }
        let id = TypeId(self.domain.next(self.types.len(), 1));
        let ty = std::sync::Arc::new(ty);
        self.types.insert(id.0 as usize, std::sync::Arc::clone(&ty));
        self.ids.insert(ty, id);
        id
    }

    /// Representation identity for an already checked, acyclic distinct chain.
    /// Keep nominal identity for semantic comparisons; enums are not peeled here.
    pub fn strip_distinct(&self, mut ty: TypeId) -> TypeId {
        while let Some(Type::Distinct { underlying, .. }) = self.get(ty) {
            ty = *underlying;
        }
        ty
    }

    pub fn get(&self, id: TypeId) -> Option<&Type> {
        self.types.get(id.0 as usize).map(|ty| &**ty)
    }

    /// The interned type itself, shared. Cloning one out of the interner is a
    /// refcount bump; cloning the `Type` copies six vectors for a procedure.
    pub fn get_shared(&self, id: TypeId) -> Option<std::sync::Arc<Type>> {
        self.types.get(id.0 as usize).cloned()
    }
    pub fn find(&self, ty: &Type) -> Option<TypeId> {
        self.ids.get(ty, || self.projected_reverse_types()).copied()
    }
    pub fn len(&self) -> usize {
        self.domain.logical_end(self.types.len())
    }

    pub(crate) fn begin_private_records(&mut self) {
        self.domain.begin_private(self.types.len());
    }

    pub(crate) fn record_cut(&self) -> usize {
        self.types.len()
    }

    pub(crate) fn take_detailed_counters(&mut self) -> TypeInternerCounters {
        std::mem::take(&mut self.counters)
    }

    pub(crate) fn snapshot_entry_count(&self) -> usize {
        self.len() + self.ids.len() + self.pointer_knots.len()
    }
    /// Remove types interned after `len`, preserving the existing identity
    /// domain. Interning is append-only, so this is the rollback primitive for
    /// fallible remapping transactions.
    pub(crate) fn truncate(&mut self, len: usize) {
        // Callers checkpoint whole operations. Never retain a root while
        // discarding part of the knot that was atomically issued with it.
        let len = self
            .pointer_knots
            .find_map(
                || self.projected_pointer_knots(),
                |alias, &root| {
                    let start = root.0 as usize;
                    (start < len && len < start + alias.depth.get() as usize).then_some(start)
                },
            )
            .unwrap_or(len);
        while self.types.len() > len {
            let ty = self.types.pop().expect("type length checked");
            self.ids.remove(&*ty);
            if let Type::RecursiveAlias {
                declaration,
                pointee,
            } = &*ty
            {
                self.pointer_knots.remove(declaration);
                self.ids.remove(&Type::Pointer {
                    pointee: *pointee,
                    typed: true,
                });
            }
        }
    }
    pub fn is_empty(&self) -> bool {
        self.types.is_empty()
    }
    pub fn iter(&self) -> impl Iterator<Item = (TypeId, &Type)> {
        self.types
            .indexed()
            .map(|(index, ty)| (TypeId(index as u32), &**ty))
    }

    pub fn verify(&self) -> Result<(), String> {
        self.verify_with_aggregates(None)
    }

    pub fn verify_with_aggregates(
        &self,
        aggregates: Option<&AggregateStore>,
    ) -> Result<(), String> {
        for (id, ty) in self.iter() {
            let index = id.0 as usize;
            let id = TypeId(index as u32);
            if self.find(ty) != Some(id) {
                return Err(format!("type interner index {index} is not canonical"));
            }
            if let Type::Procedure {
                parameters,
                returns,
                return_names,
                must_returns,
                variadic_parameter,
                ..
            } = ty
            {
                if returns.len() != return_names.len() || returns.len() != must_returns.len() {
                    return Err(format!(
                        "procedure type {index} has mismatched return metadata lengths"
                    ));
                }
                if let Some(parameter) = variadic_parameter
                    && *parameter >= parameters.len()
                {
                    return Err(format!(
                        "procedure type {index} has an out-of-bounds variadic parameter index {parameter}"
                    ));
                }
            }
            for child in children(ty) {
                if self.get(child).is_none() {
                    return Err(format!("type {index} references missing type {}", child.0));
                }
            }
            // Interned types outlive failed instantiations, whose definitions
            // stay behind as tombstones; only a missing or unfinished
            // definition is dangling.
            if let Type::Aggregate { definition, .. } = ty
                && let Some(aggregates) = aggregates
            {
                match aggregates.get(*definition) {
                    None => {
                        return Err(format!(
                            "type {index} references missing aggregate definition {}",
                            definition.0
                        ));
                    },
                    Some(aggregate)
                        if matches!(
                            aggregate.instance_state(),
                            Some(aggregates::AggregateInstanceState::Constructing(_))
                        ) =>
                    {
                        return Err(format!(
                            "type {index} references aggregate definition {} while it is still constructing",
                            definition.0
                        ));
                    },
                    Some(_) => {},
                }
            }
        }
        Ok(())
    }
}

/// Resident width of the outer key, direct vector slots, and owned spellings;
/// nested constant payloads and expression trees are not expanded.
fn intern_key_width_bytes(ty: &Type) -> usize {
    use std::mem::size_of;

    let mut width = size_of::<Type>();
    match ty {
        Type::RecursiveAlias {
            declaration: crate::RecursivePointerAlias { name, .. },
            ..
        }
        | Type::Parameter { name, .. }
        | Type::Unknown { name, .. } => width = width.saturating_add(name.len()),
        Type::DependentMember(member) => {
            width = width
                .saturating_add(member.base_name().len())
                .saturating_add(member.members().map(str::len).sum::<usize>());
            add_vec_width(&mut width, member.members().count(), size_of::<String>());
        },
        Type::FixedArraySymbolic { length, extent, .. } => {
            width = width
                .saturating_add(length.len())
                .saturating_add(std::mem::size_of_val(extent));
        },
        Type::Procedure {
            parameters,
            returns,
            return_names,
            must_returns,
            generic_parameters,
            specialization_key,
            ..
        } => {
            add_vec_width(
                &mut width,
                parameters.len(),
                size_of::<crate::ProcedureParameter>(),
            );
            width = width.saturating_add(
                parameters
                    .iter()
                    .filter_map(|parameter| parameter.name.as_ref())
                    .map(String::len)
                    .sum::<usize>(),
            );
            add_vec_width(&mut width, returns.len(), size_of::<TypeId>());
            add_vec_width(&mut width, return_names.len(), size_of::<Option<String>>());
            width = width.saturating_add(
                return_names
                    .iter()
                    .filter_map(Option::as_ref)
                    .map(String::len)
                    .sum::<usize>(),
            );
            add_vec_width(&mut width, must_returns.len(), size_of::<bool>());
            add_vec_width(
                &mut width,
                generic_parameters.len(),
                size_of::<crate::GenericParameter>(),
            );
            width = width.saturating_add(
                generic_parameters
                    .iter()
                    .map(|parameter| parameter.name.len())
                    .sum::<usize>(),
            );
            add_vec_width(
                &mut width,
                specialization_key.len(),
                size_of::<crate::ProcedureSpecialization>(),
            );
        },
        Type::Aggregate { arguments, .. } => {
            add_vec_width(&mut width, arguments.len(), size_of::<AggregateArgument>());
            for argument in arguments {
                if let AggregateArgument::TypePack(elements) = argument {
                    add_vec_width(&mut width, elements.len(), size_of::<TypeId>());
                }
            }
        },
        Type::Distinct { name, .. } => width = width.saturating_add(name.len()),
        _ => {},
    }
    width
}

fn add_vec_width(width: &mut usize, count: usize, element_size: usize) {
    *width = width.saturating_add(count.saturating_mul(element_size));
}

fn children(ty: &Type) -> Vec<TypeId> {
    match ty {
        Type::RecursiveAlias { pointee, .. } | Type::Pointer { pointee, .. } => vec![*pointee],
        Type::FixedArray { element, .. }
        | Type::FixedArraySymbolic { element, .. }
        | Type::ArrayView { element }
        | Type::ResizableArray { element } => vec![*element],
        Type::Procedure {
            parameters,
            returns,
            ..
        } => parameters
            .iter()
            .map(|parameter| parameter.ty)
            .chain(returns.iter().copied())
            .collect(),
        Type::Distinct { underlying, .. } => vec![*underlying],
        Type::DependentMember(member) => match member.base() {
            crate::DependentTypeMemberBase::Generic(_) => Vec::new(),
            crate::DependentTypeMemberBase::Application(application) => vec![*application],
        },
        Type::Error
        | Type::Null
        | Type::Parameter { .. }
        | Type::Unknown { .. }
        | Type::UntypedInteger
        | Type::UntypedFloat
        | Type::Primitive(_) => Vec::new(),
        Type::Aggregate { arguments, .. } => arguments
            .iter()
            .flat_map(AggregateArgument::local_types)
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CallingConvention;

    #[test]
    fn structurally_equal_types_are_interned_once() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let u8 = types.intern(Type::Primitive(PrimitiveType::U8));
            assert_eq!(
                types.intern(Type::Pointer {
                    pointee: u8,
                    typed: true
                }),
                types.intern(Type::Pointer {
                    pointee: u8,
                    typed: true
                })
            );
            assert_ne!(
                types.intern(Type::Pointer {
                    pointee: u8,
                    typed: true
                }),
                types.intern(Type::Pointer {
                    pointee: u8,
                    typed: false
                })
            );
            assert!(types.verify().is_ok());
        });
    }

    #[test]
    fn projected_reverse_indexes_follow_their_own_slots_after_rollback() {
        let mut canonical = TypeInterner::new();
        let [crate::NominalDefinitionIdentity::Source(identity)] =
            crate::test_support::source_nominal_identities([63; 32])
        else {
            unreachable!()
        };
        let alias = crate::RecursivePointerAlias {
            identity,
            name: "Knot".into(),
            depth: std::num::NonZeroU32::new(2).unwrap(),
        };
        let root = canonical.intern(alias.clone());
        let pointer = Type::Pointer {
            pointee: canonical.get(root).unwrap().pointer_parts().unwrap().0,
            typed: true,
        };
        let mut projected = TypeInterner::from_selected_records(
            canonical
                .types
                .indexed()
                .map(|(i, ty)| (TypeId(i as u32), std::sync::Arc::clone(ty)))
                .collect(),
        );
        let before = projected.clone();
        // Rollback cuts the complete knot; neither copy has queried its
        // reverse type index yet. The cache must not be shared after a write.
        projected.truncate(root.0 as usize + 1);
        assert_eq!(projected.find(&pointer), None);
        assert_eq!(before.find(&pointer), Some(root));
        assert_eq!(projected.intern(alias), root);
        assert_eq!(projected.find(&pointer), Some(root));
        before.verify().unwrap();
        projected.verify().unwrap();
    }

    #[test]
    fn detached_recursive_pointer_knot_uses_only_private_ids() {
        let [crate::NominalDefinitionIdentity::Source(identity)] =
            crate::test_support::source_nominal_identities([67; 32])
        else {
            unreachable!()
        };
        let alias = crate::RecursivePointerAlias {
            identity,
            name: "Private_Knot".into(),
            depth: std::num::NonZeroU32::new(4).unwrap(),
        };
        let mut types = TypeInterner::new();
        let checkpoint = types.record_cut();
        types.begin_private_records();
        let root = types.intern(alias.clone());
        let mut id = root;
        for _ in 0..alias.depth.get() {
            assert!(id.is_private());
            id = types.get(id).unwrap().pointer_parts().unwrap().0;
        }
        assert_eq!(id, root);
        assert_eq!(types.len(), checkpoint + alias.depth.get() as usize);
        types.verify().unwrap();
        types.truncate(checkpoint);
        assert!(types.get(root).is_none());
        assert_eq!(types.intern(alias), root);
    }

    #[test]
    fn null_literal_has_one_dedicated_interned_type() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let first = types.intern(Type::Null);
            let second = types.intern(Type::Null);
            assert_eq!(first, second);
            assert_eq!(types.get(first), Some(&Type::Null));
        });
    }

    #[test]
    fn rejects_mismatched_procedure_return_metadata() {
        jai_base::run_on_compiler_stack(|| {
            let mut types = TypeInterner::new();
            let type_id = types.intern(Type::Procedure {
                parameters: Vec::new(),
                returns: vec![TypeId(2)],
                return_names: Vec::new(),
                directives: Default::default(),
                must_returns: Vec::new(),
                generic_parameters: Vec::new(),
                calling_convention: CallingConvention::Jai,
                context: true,
                variadic_parameter: None,
                specialization_key: Vec::new(),
            });
            assert!(types.verify().is_err());
            assert!(types.get(type_id).is_some());
        });
    }
}
