//! Dependency projection over the same pointer slots as native image emission.

use super::*;

/// One surviving pointer into a file allocation or a callable. The relocation
/// offset is relative to `allocation`, not to a temporary discovery image.
#[derive(Debug)]
pub struct NativeDataDependency {
    pub allocation: String,
    pub relocation: DataImageRelocation,
    pub certificates: Vec<jai_jir::CertifiedDataReference>,
    pub prepared_occurrences: Vec<(crate::machine::NativeCallableSite, usize)>,
}

impl DataImageBuilder<'_> {
    /// Project the selected roots and their private backing allocations without
    /// first demanding the contents or layout of a referenced allocation. Named
    /// allocations outside the batch remain dependencies; private backings inside
    /// it are traversed by the encoder. Repeated sites retain emission order.
    ///
    /// This does not produce an emittable image: retain the selected values for
    /// final joint layout and validation (e.g. the extent of a slice into a file
    /// allocation). Guessed bytes or extents cannot discharge those checks.
    pub fn discover_native_dependencies(
        mut self,
    ) -> Result<Vec<NativeDataDependency>, DataImageError> {
        self.discovering_dependencies = true;
        let (image, mut certificates, mut prepared) =
            self.build_with_compiler_data(true)?.into_parts();
        let local = image
            .allocations
            .iter()
            .map(|a| a.symbol.as_str())
            .collect::<jai_base::HashSet<_>>();
        let mut result = Vec::new();
        for (index, mut relocation) in image.relocations.into_iter().enumerate() {
            match &relocation.target {
                DataImageRelocationTarget::Allocation(symbol)
                    if local.contains(symbol.as_str()) =>
                {
                    continue;
                },
                DataImageRelocationTarget::Function(symbol) if relocation.callable.is_none() => {
                    return Err(DataImageError::InvalidValue {
                        path: symbol.clone(),
                        message: "native function relocation has no callable identity".into(),
                    });
                },
                _ => {},
            }
            let allocation =
                super::compiler_data::allocation_index_at(&image.allocations, relocation.offset)
                    .map(|at| &image.allocations[at])
                    .ok_or_else(|| DataImageError::InvalidValue {
                        path: format!("relocation at {}", relocation.offset),
                        message: "native dependency has no source allocation".into(),
                    })?;
            relocation.offset -= allocation.offset;
            result.push(NativeDataDependency {
                allocation: allocation.symbol.clone(),
                relocation,
                certificates: certificates.remove(&index).unwrap_or_default(),
                prepared_occurrences: prepared.remove(&index).unwrap_or_default(),
            });
        }
        Ok(result)
    }
}
