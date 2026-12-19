use std::collections::BTreeMap;

use super::values::{ConstId, ConstantInterner};

/// Additional named constants retained in a semantic source image.
#[derive(Clone, Debug, Default)]
pub struct ConstantEnvironment {
    values: BTreeMap<String, ConstId>,
}

impl ConstantEnvironment {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add or replace a named constant. Source-image verification checks that
    /// the ID has a record in the image's constant store.
    pub fn insert(&mut self, name: impl Into<String>, value: ConstId) {
        self.values.insert(name.into(), value);
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub(crate) fn values(&self) -> impl Iterator<Item = ConstId> + '_ {
        self.values.values().copied()
    }

    pub fn verify(&self, constants: &ConstantInterner) -> Result<(), String> {
        for (name, &id) in &self.values {
            if constants.get(id).is_none() {
                return Err(format!(
                    "constant environment entry {name} references missing constant {}",
                    id
                ));
            }
        }
        Ok(())
    }
}
