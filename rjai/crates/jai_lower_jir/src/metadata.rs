//! Non-instruction roots for the one-shot semantic image. The backend owns
//! the transitive closure and validates the canonical ABI descriptors.

use jai_jir::FrozenSemanticRoots;
use jai_semantic_model::TypeId;

use crate::data::{EncodedData, PreparedGlobal};

pub(crate) fn roots(
    native: bool,
    abi: Vec<TypeId>,
    globals: &[PreparedGlobal],
    data: Option<&EncodedData>,
) -> FrozenSemanticRoots {
    let roots = data.map_or_else(FrozenSemanticRoots::default, |data| {
        data.image
            .as_ref()
            .map(FrozenSemanticRoots::from_data_image)
            .unwrap_or_default()
            .with_native_callable_signatures(
                data.globals
                    .values()
                    .flat_map(|g| g.relocations.iter().filter_map(|r| r.callable_signature)),
            )
    });
    let roots = roots.with_layout_types(
        abi.into_iter()
            .chain(globals.iter().map(|global| global.ty)),
    );
    if native {
        roots
            .with_native_functions()
            .with_native_constants(globals.iter().filter_map(PreparedGlobal::declared))
    } else {
        roots
    }
}
