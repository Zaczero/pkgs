use std::collections::BTreeMap;
use std::sync::Arc;

use jai_base::HashMap;

use super::{
    ExecutableInputProduct, OwnedCodeReference, PlacedImageValue, Procedure,
    ProcedureRegistrationKey, RegisteredProcedureKey, TypeInfoKey, callback, decode,
};

#[derive(Default)]
pub(super) struct Procedures {
    pub(super) functions: Vec<Procedure>,
    pub(super) file_layouts: HashMap<
        (jai_jir::JirProgramIncarnation, jai_semantic_model::TypeId),
        (u64, jai_semantic_model::SemanticFingerprint),
    >,
    pub(super) input_ids: HashMap<RegisteredProcedureKey, u32>,
    pub(super) value_ids: HashMap<ProcedureRegistrationKey, u32>,
    pub(super) names: HashMap<u32, String>,
    pub(super) callbacks: callback::Callbacks,
}

impl Procedures {
    pub(super) fn register(&mut self, product: Arc<ExecutableInputProduct>) -> u32 {
        let body = product.body().clone();
        let callable =
            body.callable_identity()
                .map(|callable| super::ProcedureRegistrationKey::Value {
                    domain: jai_semantic_model::ValueKeyDomain {
                        universe: body.universe,
                        target: *product.image().target,
                    },
                    callable,
                });
        let key = RegisteredProcedureKey::of(&product);
        let id = match self.input_ids.get(&key) {
            Some(id) => *id,
            None => {
                let id = self.functions.len() as u32;
                self.functions
                    .push(Procedure::Undecoded { key: body, product });
                self.input_ids.insert(key, id);
                id
            },
        };
        // Registration retains the actual executable before its pointer/code
        // cell exists. A value observer can select that owner without another
        // consumer having prepared its value first.
        if let Some(callable) = callable {
            self.value_ids.entry(callable).or_insert(id);
        }
        id
    }

    /// The rejected draft or displaced product is destroyed after the caller
    /// releases this registry, never while holding its synchronization.
    pub(super) fn publish_code(
        &mut self,
        function: u32,
        code: Arc<decode::Code>,
    ) -> (Arc<decode::Code>, Procedure) {
        let entry = &mut self.functions[function as usize];
        if let Procedure::Decoded(existing) = entry {
            return (Arc::clone(existing), Procedure::Decoded(code));
        }
        let previous = std::mem::replace(entry, Procedure::Decoded(Arc::clone(&code)));
        (code, previous)
    }
}

#[derive(Default)]
pub(super) struct Metadata {
    pub(super) symbols: HashMap<String, PlacedImageValue>,
    pub(super) type_infos: BTreeMap<TypeInfoKey, super::TypePlacement>,
    /// Retained historical and independently issued reflection storage.
    pub(super) alternate_type_infos: BTreeMap<TypeInfoKey, Vec<PlacedImageValue>>,
}

impl Metadata {
    /// Enumerate readable views, preferring the nominal primary.
    pub(super) fn ready_type_info_placements(
        &self,
        key: &TypeInfoKey,
    ) -> impl Iterator<Item = &PlacedImageValue> {
        self.type_infos
            .get(key)
            .and_then(super::TypePlacement::ready)
            .into_iter()
            .chain(self.alternate_type_infos.get(key).into_iter().flatten())
    }
}

pub(super) struct NativeLibraries {
    pub(super) resolving: Vec<std::sync::Weak<super::foreign::Resolution>>,
    pub(super) store: jai_ffi::LibraryStore,
    pub(super) symbols:
        HashMap<(jai_semantic_model::ResolvedLibraryRequest, String), jai_ffi::LoadedSymbol>,
}

impl NativeLibraries {
    pub(super) fn new(inputs: Arc<jai_module_libraries::ProviderInputs>) -> Self {
        Self {
            resolving: Vec::new(),
            store: jai_ffi::LibraryStore::with_provider_inputs(inputs),
            symbols: HashMap::default(),
        }
    }
}

#[derive(Default)]
pub(super) struct CodeValues {
    pub(super) values: Vec<OwnedCodeReference>,
    pub(super) ids: HashMap<crate::CodeValue, u64>,
    /// Construction never holds the registry mutex while encoding memory.
    pub(super) view_construction: Arc<std::sync::Mutex<()>>,
    pub(super) views:
        HashMap<jai_codetree::CodeRevisionIdentity, Arc<super::code::view::CodeNodeView>>,
    /// Inverse lookup authenticates issued view storage during recapture.
    pub(super) node_views:
        HashMap<u64, (jai_codetree::CodeRevisionIdentity, jai_codetree::CodeNodeId)>,
}
