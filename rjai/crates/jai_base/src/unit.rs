//! Unit identity: local ids, persistent fingerprints and their ownership table.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::{FileId, Hex, SourceOrigin, TextRange};

/// Dense, snapshot-local identity for one semantic unit instance.
///
/// A `UnitId` is deliberately not stable across workspace preparation. Any
/// identity which escapes the prepared workspace must use
/// [`UnitInstanceFingerprint`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct UnitId(pub u32);

/// Stable identity for one physical compilation template.
///
/// Source bytes, source revisions, and workspace-local `UnitId`s are excluded:
/// editing or reordering a source must not rename its emitted definitions.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct UnitFingerprint(pub [u8; 32]);

/// Stable identity for one semantic unit instance.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct UnitInstanceFingerprint(pub [u8; 32]);

/// Stable identity for the canonical root of one load-joined module instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[repr(transparent)]
pub struct ModuleRootFingerprint(pub [u8; 32]);

/// Fingerprint of the workspace-wide selected program-parameter values.
///
/// This describes a derived environment. It is not part of source or unit
/// ownership identity.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(transparent)]
pub struct ProgramParameterSetFingerprint(pub [u8; 32]);

/// Exact portable typed binding material issued by semantic admission.
///
/// The declaration namespace belongs to the enclosing source key. One joint
/// selected-output stream carries formal correspondence, typed roots and their
/// graph/context records, not value digests or process-local handles.
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ModuleParameterSetKey {
    material: std::sync::Arc<[u8]>,
}

/// A source request's exact semantic destination within a prepared workspace.
///
/// Acquisition identity belongs to the source snapshot; destination belongs to
/// each ordered admission request, so one physical source can serve multiple
/// module or file instances without merging their private namespaces.
///
/// A File destination shares the target file's private namespace while
/// retaining a distinct source and semantic-unit identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum WorkspaceSourceDestination {
    Program,
    Module(ModuleRootFingerprint),
    File {
        module: ModuleRootFingerprint,
        file: UnitInstanceFingerprint,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SourceAdmission {
    pub file: FileId,
    pub destination: WorkspaceSourceDestination,
    /// Actual request association; never inferred from this admission's ordinal.
    pub input: crate::SourceAdmissionInput,
}

impl SourceAdmission {
    pub const fn program(file: FileId) -> Self {
        Self {
            file,
            destination: WorkspaceSourceDestination::Program,
            input: crate::SourceAdmissionInput::Prepared,
        }
    }
}

impl ProgramParameterSetFingerprint {
    pub fn new(selected: &BTreeMap<String, Vec<u8>>) -> Self {
        let mut hasher = blake3::Hasher::new();
        hash_parameter_set(&mut hasher, b"jai-program-parameter-set-v1\0", selected);
        Self(*hasher.finalize().as_bytes())
    }

    pub fn empty() -> Self {
        Self::new(&BTreeMap::new())
    }

    pub const fn as_bytes(self) -> [u8; 32] {
        self.0
    }

    pub fn to_hex(&self) -> Hex<'_> {
        Hex::new(&self.0)
    }
}

impl ModuleParameterSetKey {
    pub fn new(material: std::sync::Arc<[u8]>) -> Self {
        Self { material }
    }

    pub fn empty() -> Self {
        Self::default()
    }

    pub fn exact_material(&self) -> &std::sync::Arc<[u8]> {
        &self.material
    }
}

fn hash_parameter_set(
    hasher: &mut blake3::Hasher,
    domain: &[u8],
    values: &BTreeMap<String, Vec<u8>>,
) {
    hasher.update(domain);
    for (name, value) in values {
        hasher.update(&(name.len() as u64).to_le_bytes());
        hasher.update(name.as_bytes());
        hasher.update(&(value.len() as u64).to_le_bytes());
        hasher.update(value);
    }
}

impl UnitFingerprint {
    pub fn physical(
        canonical_path: &str,
        profile: &str,
        target: &str,
        provenance_role: &str,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-unit-physical-v1\0");
        for value in [canonical_path, profile, target, provenance_role] {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value.as_bytes());
        }
        Self(*hasher.finalize().as_bytes())
    }

    /// Identity for a generated source owner. Generated bytes and their
    /// explicit ancestry both participate so equal expansions at different
    /// call sites cannot share anonymous types.
    pub fn generated(parent: Self, source: &[u8], origin: &SourceOrigin) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-unit-generated-v1\0");
        hasher.update(&parent.0);
        hasher.update(&(source.len() as u64).to_le_bytes());
        hasher.update(source);
        match &origin.parent {
            crate::SourceOriginParent::Local(parent) => {
                hasher.update(&[0]);
                hasher.update(&parent.0.to_le_bytes());
            },
            crate::SourceOriginParent::External(snapshot) => {
                hasher.update(&[1]);
                hash_source_origin_snapshot(&mut hasher, snapshot);
            },
        }
        hasher.update(&origin.call_site.start.to_le_bytes());
        hasher.update(&origin.call_site.end.to_le_bytes());
        match origin.definition_site {
            Some(range) => {
                hasher.update(&[1]);
                hasher.update(&range.start.to_le_bytes());
                hasher.update(&range.end.to_le_bytes());
            },
            None => {
                hasher.update(&[0]);
            },
        }
        hasher.update(&(origin.label.len() as u64).to_le_bytes());
        hasher.update(origin.label.as_bytes());
        Self(*hasher.finalize().as_bytes())
    }

    /// Identity for one anonymous source snapshot. The file ordinal identifies
    /// the emission even when bytes, diagnostic label and origin are equal.
    pub fn emission(
        ordinal: u64,
        canonical_path: &str,
        source: &[u8],
        origin: Option<&SourceOrigin>,
        profile: &str,
        target: &str,
        provenance_role: &str,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-unit-emission-v1\0");
        hasher.update(&ordinal.to_le_bytes());
        for value in [canonical_path, profile, target, provenance_role] {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value.as_bytes());
        }
        hasher.update(&(source.len() as u64).to_le_bytes());
        hasher.update(source);
        if let Some(origin) = origin {
            hasher.update(&[1]);
            match &origin.parent {
                crate::SourceOriginParent::Local(parent) => {
                    hasher.update(&[0]);
                    hasher.update(&parent.0.to_le_bytes());
                },
                crate::SourceOriginParent::External(snapshot) => {
                    hasher.update(&[1]);
                    hash_source_origin_snapshot(&mut hasher, snapshot);
                },
            }
            hasher.update(&origin.call_site.start.to_le_bytes());
            hasher.update(&origin.call_site.end.to_le_bytes());
            match origin.definition_site {
                Some(site) => {
                    hasher.update(&[1]);
                    hasher.update(&site.start.to_le_bytes());
                    hasher.update(&site.end.to_le_bytes());
                },
                None => {
                    hasher.update(&[0]);
                },
            }
            hasher.update(&(origin.label.len() as u64).to_le_bytes());
            hasher.update(origin.label.as_bytes());
        } else {
            hasher.update(&[0]);
        }
        Self(*hasher.finalize().as_bytes())
    }

    pub fn inline(
        owner: Self,
        site: &UnitSyntaxSite,
        canonical_path: &str,
        source: &[u8],
        profile: &str,
        target: &str,
        provenance_role: &str,
    ) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-unit-inline-source-v1\0");
        hasher.update(&owner.0);
        hasher.update(&site.version.to_le_bytes());
        hasher.update(&[site.domain]);
        hasher.update(&site.capture.to_le_bytes());
        hasher.update(&site.node.to_le_bytes());
        for value in [canonical_path, profile, target, provenance_role] {
            hasher.update(&(value.len() as u64).to_le_bytes());
            hasher.update(value.as_bytes());
        }
        hasher.update(&(source.len() as u64).to_le_bytes());
        hasher.update(source);
        Self(*hasher.finalize().as_bytes())
    }

    pub const fn as_bytes(self) -> [u8; 32] {
        self.0
    }

    pub fn to_hex(&self) -> Hex<'_> {
        Hex::new(&self.0)
    }
}

fn hash_source_origin_snapshot(
    hasher: &mut blake3::Hasher,
    snapshot: &crate::SourceOriginSnapshot,
) {
    match snapshot.owner {
        crate::SourceOwnerIdentity::Instance(owner) => {
            hasher.update(&owner.0);
        },
        crate::SourceOwnerIdentity::Template(owner) => {
            hasher.update(b"jai-template-source-origin-v1\0");
            hasher.update(&owner.physical_source().as_bytes());
        },
    }
    hash_source_file(hasher, &snapshot.source);
    hasher.update(&(snapshot.parents.len() as u64).to_le_bytes());
    for parent in &snapshot.parents {
        hash_source_file(hasher, parent);
    }
}

fn hash_source_file(hasher: &mut blake3::Hasher, source: &crate::SourceFile) {
    hasher.update(&(source.path.len() as u64).to_le_bytes());
    hasher.update(source.path.as_bytes());
    hasher.update(&[match source.kind {
        crate::SourceKind::Physical => 0,
        crate::SourceKind::Generated => 1,
    }]);
    hasher.update(&(source.source.len() as u64).to_le_bytes());
    hasher.update(source.source.as_ref());
    if let Some(origin) = &source.origin {
        hasher.update(&[1]);
        hasher.update(&origin.call_site.start.to_le_bytes());
        hasher.update(&origin.call_site.end.to_le_bytes());
        match origin.definition_site {
            Some(site) => {
                hasher.update(&[1]);
                hasher.update(&site.start.to_le_bytes());
                hasher.update(&site.end.to_le_bytes());
            },
            None => {
                hasher.update(&[0]);
            },
        }
        hasher.update(&(origin.label.len() as u64).to_le_bytes());
        hasher.update(origin.label.as_bytes());
        match &origin.parent {
            crate::SourceOriginParent::Local(_) => {
                // Local FileIds are transport-local; the bounded parent list
                // records the resolved ancestry in order.
                hasher.update(&[0]);
            },
            crate::SourceOriginParent::External(snapshot) => {
                hasher.update(&[1]);
                hash_source_origin_snapshot(hasher, snapshot);
            },
        }
    } else {
        hasher.update(&[0]);
    }
}

impl UnitInstanceFingerprint {
    /// Persistent identity for a standalone semantic root used by tools and
    /// focused fixtures which do not build a module graph.
    pub fn standalone(canonical_path: &str, profile: &str, target: &str, provenance: &str) -> Self {
        let template = UnitFingerprint::physical(canonical_path, profile, target, provenance);
        Self::new(&UnitInstanceKey {
            template,
            parent: None,
            namespace_owner: None,
            file_namespace_owner: None,
            site: None,
            module_parameters: ModuleParameterSetKey::empty(),
            profile: profile.into(),
            target: target.into(),
            provenance: provenance.into(),
        })
    }

    pub fn new(key: &UnitInstanceKey) -> Self {
        let mut hasher = blake3::Hasher::new();
        key.write_identity(|bytes| {
            hasher.update(bytes);
        });
        Self(*hasher.finalize().as_bytes())
    }

    pub const fn as_bytes(self) -> [u8; 32] {
        self.0
    }

    pub fn to_hex(&self) -> Hex<'_> {
        Hex::new(&self.0)
    }
}

impl UnitInstanceKey {
    /// Retain the complete source-attachment naming preimage for a selected owner.
    ///
    /// The encoder is shared with [`UnitInstanceFingerprint::new`]. Source and
    /// attachment fingerprints remain their established portable leaves; module
    /// bindings contribute their complete joint structural material. Neither
    /// local UnitIds nor diagnostic ranges enter this representation.
    pub fn identity_material(&self) -> Vec<u8> {
        let mut material = Vec::new();
        self.write_identity(|bytes| material.extend_from_slice(bytes));
        material
    }

    fn write_identity(&self, mut update: impl FnMut(&[u8])) {
        update(b"jai-unit-instance-source-attachment-v1\0");
        update(&self.template.0);
        match self.parent {
            Some(parent) => {
                update(&[1]);
                update(&parent.0);
            },
            None => {
                update(&[0]);
            },
        }
        match self.namespace_owner {
            Some(owner) => {
                update(&[1]);
                update(&owner.0);
            },
            None => {
                update(&[0]);
            },
        }
        match self.file_namespace_owner {
            Some(owner) => {
                update(&[1]);
                update(&owner.0);
            },
            None => {
                update(&[0]);
            },
        }
        match &self.site {
            Some(site) => {
                update(&[1]);
                update(&site.version.to_le_bytes());
                update(&site.owner.0);
                update(&[site.domain]);
                update(&site.capture.to_le_bytes());
                update(&site.node.to_le_bytes());
            },
            None => {
                update(&[0]);
            },
        }
        let material = self.module_parameters.exact_material();
        update(&(material.len() as u64).to_le_bytes());
        update(material);
        for value in [&self.profile, &self.target, &self.provenance] {
            update(&(value.len() as u64).to_le_bytes());
            update(value.as_bytes());
        }
    }
}

impl ModuleRootFingerprint {
    /// Construct the root identity for a source that is not loaded by another.
    pub fn from_instance(instance: UnitInstanceFingerprint) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-module-load-root-v1\0");
        hasher.update(&instance.0);
        Self(*hasher.finalize().as_bytes())
    }

    /// Anchor the Program namespace to its first explicit source snapshot,
    /// independently of module-parameter values that may be resolved later.
    pub fn from_program_source(source: UnitFingerprint) -> Self {
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"jai-program-source-root-v1\0");
        hasher.update(&source.0);
        Self(*hasher.finalize().as_bytes())
    }
}

/// Versioned physical syntax identity used by instance identity v2. Typed
/// module-argument equivalence is intentionally not part of this format.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitSyntaxSite {
    pub version: u16,
    pub owner: UnitFingerprint,
    /// 0 is the source syntax domain; 1 is a captured syntax domain.
    pub domain: u8,
    pub capture: u32,
    /// Ordinal among module directives in this owner/domain. Byte ranges and
    /// parser arena IDs are diagnostic-local and deliberately not durable.
    /// Inserting or reordering an import/load invalidates following v1 sites;
    /// unrelated declarations and trivia do not.
    pub node: u32,
    /// Diagnostic provenance only; excluded from persistent identity.
    pub range: TextRange,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UnitInstanceKey {
    pub template: UnitFingerprint,
    /// Import instantiation parent, where import ownership is part of identity.
    pub parent: Option<UnitInstanceFingerprint>,
    /// Module namespace receiving this source. Loads join the established
    /// namespace rather than taking ownership from the immediate loader.
    pub namespace_owner: Option<ModuleRootFingerprint>,
    /// Existing file-private namespace selected by an exact File destination.
    pub file_namespace_owner: Option<UnitInstanceFingerprint>,
    pub site: Option<UnitSyntaxSite>,
    pub module_parameters: ModuleParameterSetKey,
    pub profile: String,
    pub target: String,
    pub provenance: String,
}

impl fmt::Debug for UnitFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("UnitFingerprint")
            .field(&self.to_hex())
            .finish()
    }
}

impl fmt::Debug for ProgramParameterSetFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ProgramParameterSetFingerprint")
            .field(&self.to_hex())
            .finish()
    }
}

impl fmt::Debug for UnitInstanceFingerprint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("UnitInstanceFingerprint")
            .field(&self.to_hex())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitOwner {
    pub unit: UnitId,
    pub file: FileId,
    pub physical_fingerprint: UnitFingerprint,
    pub instance_fingerprint: UnitInstanceFingerprint,
    pub module_root_fingerprint: ModuleRootFingerprint,
}

/// Validated bidirectional ownership table for a prepared workspace.
///
/// Construction retains each exact owner key alongside its dense local id.
/// Naming fingerprints index those keys; a collision is refused before an
/// ambiguous name can escape into emitted definitions. Physical files may back
/// many units. `K` is supplied by the existing module-instance owner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UnitOwners<K> {
    by_unit: Vec<UnitOwner>,
    keys: Vec<K>,
    by_file: BTreeMap<FileId, Vec<UnitId>>,
    by_fingerprint: BTreeMap<UnitInstanceFingerprint, UnitId>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnitOwnersError {
    NonDense { expected: UnitId, actual: UnitId },
    DuplicatePersistentOwner(UnitInstanceFingerprint),
    ConflictingPersistentOwner(UnitInstanceFingerprint),
    IdExhausted,
}

pub struct UnitOwnersAppend<K> {
    base_len: usize,
    additions: Vec<(UnitOwner, K)>,
    resolved: Vec<UnitId>,
}

impl<K: Eq> UnitOwners<K> {
    pub fn new(owners: Vec<(UnitOwner, K)>) -> Result<Self, UnitOwnersError> {
        let mut by_unit = Vec::with_capacity(owners.len());
        let mut keys = Vec::with_capacity(owners.len());
        let mut by_file = BTreeMap::new();
        let mut by_fingerprint = BTreeMap::new();
        for (index, (owner, key)) in owners.into_iter().enumerate() {
            let expected = UnitId(u32::try_from(index).map_err(|_| UnitOwnersError::IdExhausted)?);
            if owner.unit != expected {
                return Err(UnitOwnersError::NonDense {
                    expected,
                    actual: owner.unit,
                });
            }
            by_file
                .entry(owner.file)
                .or_insert_with(Vec::new)
                .push(owner.unit);
            if by_fingerprint
                .insert(owner.instance_fingerprint, owner.unit)
                .is_some()
            {
                return Err(UnitOwnersError::DuplicatePersistentOwner(
                    owner.instance_fingerprint,
                ));
            }
            by_unit.push(owner);
            keys.push(key);
        }
        Ok(Self {
            by_unit,
            keys,
            by_file,
            by_fingerprint,
        })
    }

    /// Append validated owners without changing any admitted row or reverse
    /// index. Reuse requires the retained exact key as well as the owner record.
    pub fn extend(
        &mut self,
        owners: impl IntoIterator<Item = (UnitOwner, K)>,
    ) -> Result<Vec<UnitId>, UnitOwnersError> {
        let append = self.prepare_extension(owners)?;
        Ok(self.publish_extension(append))
    }

    pub fn prepare_extension(
        &self,
        owners: impl IntoIterator<Item = (UnitOwner, K)>,
    ) -> Result<UnitOwnersAppend<K>, UnitOwnersError> {
        let mut additions = Vec::<(UnitOwner, K)>::new();
        let mut staged = BTreeMap::<UnitInstanceFingerprint, usize>::new();
        let mut resolved = Vec::new();

        for (owner, key) in owners {
            let established = self
                .unit_for_fingerprint(owner.instance_fingerprint)
                .and_then(|unit| self.owner(unit).zip(self.owner_key(unit)))
                .or_else(|| {
                    staged
                        .get(&owner.instance_fingerprint)
                        .map(|index| (&additions[*index].0, &additions[*index].1))
                });
            if let Some((established, established_key)) = established {
                let mut candidate = owner;
                candidate.unit = established.unit;
                if candidate != *established || &key != established_key {
                    return Err(UnitOwnersError::ConflictingPersistentOwner(
                        owner.instance_fingerprint,
                    ));
                }
                resolved.push(established.unit);
                continue;
            }

            let index = self
                .by_unit
                .len()
                .checked_add(additions.len())
                .ok_or(UnitOwnersError::IdExhausted)?;
            let unit = UnitId(u32::try_from(index).map_err(|_| UnitOwnersError::IdExhausted)?);
            if owner.unit != unit {
                return Err(UnitOwnersError::NonDense {
                    expected: unit,
                    actual: owner.unit,
                });
            }
            staged.insert(owner.instance_fingerprint, additions.len());
            resolved.push(unit);
            additions.push((owner, key));
        }

        Ok(UnitOwnersAppend {
            base_len: self.by_unit.len(),
            additions,
            resolved,
        })
    }

    /// Publish after the enclosing graph owner authenticates this table's prefix.
    pub fn publish_extension(&mut self, append: UnitOwnersAppend<K>) -> Vec<UnitId> {
        debug_assert_eq!(self.by_unit.len(), append.base_len);
        for (owner, key) in append.additions {
            self.by_file.entry(owner.file).or_default().push(owner.unit);
            self.by_fingerprint
                .insert(owner.instance_fingerprint, owner.unit);
            self.by_unit.push(owner);
            self.keys.push(key);
        }
        append.resolved
    }

    pub fn len(&self) -> usize {
        self.by_unit.len()
    }
    pub fn is_empty(&self) -> bool {
        self.by_unit.is_empty()
    }
    pub fn iter(&self) -> impl ExactSizeIterator<Item = &UnitOwner> {
        self.by_unit.iter()
    }
    pub fn owner(&self, unit: UnitId) -> Option<&UnitOwner> {
        self.by_unit.get(unit.0 as usize)
    }
    /// The exact admitted key, independent of its escaped naming projection.
    pub fn owner_key(&self, unit: UnitId) -> Option<&K> {
        self.keys.get(unit.0 as usize)
    }
    /// Resolve a naming bucket only after comparing the complete owner key.
    pub fn unit_for_owner_key(
        &self,
        fingerprint: UnitInstanceFingerprint,
        key: &K,
    ) -> Option<UnitId> {
        let unit = self.unit_for_fingerprint(fingerprint)?;
        (self.owner_key(unit)? == key).then_some(unit)
    }
    pub fn owners_for_file(&self, file: FileId) -> impl Iterator<Item = &UnitOwner> {
        self.units_for_file(file)
            .iter()
            .filter_map(|unit| self.owner(*unit))
    }
    pub fn units_for_file(&self, file: FileId) -> &[UnitId] {
        self.by_file.get(&file).map(Vec::as_slice).unwrap_or(&[])
    }
    /// Returns a unit only when physical provenance is unambiguous.
    pub fn unit_for_file(&self, file: FileId) -> Option<UnitId> {
        let units = self.units_for_file(file);
        (units.len() == 1).then(|| units[0])
    }
    pub fn unit_for_fingerprint(&self, fingerprint: UnitInstanceFingerprint) -> Option<UnitId> {
        self.by_fingerprint.get(&fingerprint).copied()
    }
    pub fn file(&self, unit: UnitId) -> Option<FileId> {
        self.owner(unit).map(|owner| owner.file)
    }
    pub fn fingerprint(&self, unit: UnitId) -> Option<UnitInstanceFingerprint> {
        self.owner(unit).map(|owner| owner.instance_fingerprint)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn owner(unit: u32, file: u32, path: &str) -> (UnitOwner, UnitInstanceKey) {
        let physical_fingerprint = UnitFingerprint::physical(path, "test", "test", "user");
        let key = UnitInstanceKey {
            template: physical_fingerprint,
            parent: None,
            namespace_owner: None,
            file_namespace_owner: None,
            site: None,
            module_parameters: ModuleParameterSetKey::empty(),
            profile: "test".into(),
            target: "test".into(),
            provenance: "user".into(),
        };
        let instance_fingerprint = UnitInstanceFingerprint::new(&key);
        (
            UnitOwner {
                unit: UnitId(unit),
                file: FileId(file),
                physical_fingerprint,
                instance_fingerprint,
                module_root_fingerprint: ModuleRootFingerprint::from_instance(instance_fingerprint),
            },
            key,
        )
    }

    #[test]
    fn source_identity_material_retains_joint_bindings_and_ignores_diagnostic_ranges() {
        let (_, mut key) = owner(0, 7, "/a.jai");
        let selected = b"complete-joint-binding-material\0first\0second";
        key.module_parameters =
            ModuleParameterSetKey::new(std::sync::Arc::from(selected.as_slice()));
        key.site = Some(UnitSyntaxSite {
            version: 1,
            owner: key.template,
            domain: 0,
            capture: 0,
            node: 7,
            range: TextRange::new(12, 19),
        });
        let material = key.identity_material();
        assert!(
            material
                .windows(selected.len())
                .any(|bytes| bytes == selected)
        );
        assert_eq!(
            blake3::hash(&material).as_bytes(),
            &UnitInstanceFingerprint::new(&key).0
        );
        let mut moved = key.clone();
        moved.site.as_mut().unwrap().range = TextRange::new(90, 97);
        assert_eq!(material, moved.identity_material());
        moved.parent = Some(UnitInstanceFingerprint::standalone(
            "/parent.jai",
            "test",
            "test",
            "user",
        ));
        assert_ne!(
            material,
            moved.identity_material(),
            "actual attachment ownership remains part of the source material"
        );
    }

    #[test]
    fn unit_owners_round_trip_dense_units_and_files() {
        let owners = UnitOwners::new(vec![owner(0, 7, "/a.jai"), owner(1, 3, "/b.jai")]).unwrap();
        for expected in owners.iter().copied() {
            assert_eq!(
                expected.module_root_fingerprint,
                ModuleRootFingerprint::from_instance(expected.instance_fingerprint)
            );
            assert_eq!(owners.owner(expected.unit), Some(&expected));
            assert_eq!(
                owners.owners_for_file(expected.file).collect::<Vec<_>>(),
                vec![&expected]
            );
            assert_eq!(owners.unit_for_file(expected.file), Some(expected.unit));
            assert_eq!(owners.file(expected.unit), Some(expected.file));
            assert_eq!(
                owners.fingerprint(expected.unit),
                Some(expected.instance_fingerprint)
            );
        }
    }

    #[test]
    fn unit_owners_allow_shared_files_and_reject_duplicate_persistent_owner() {
        assert_eq!(
            UnitOwners::new(vec![owner(1, 7, "/a.jai")]),
            Err(UnitOwnersError::NonDense {
                expected: UnitId(0),
                actual: UnitId(1)
            })
        );
        let shared = UnitOwners::new(vec![owner(0, 7, "/a.jai"), owner(1, 7, "/b.jai")]).unwrap();
        assert_eq!(shared.units_for_file(FileId(7)), &[UnitId(0), UnitId(1)]);
        assert_eq!(shared.unit_for_file(FileId(7)), None);
        assert!(matches!(
            UnitOwners::new(vec![owner(0, 7, "/a.jai"), owner(1, 8, "/a.jai")]),
            Err(UnitOwnersError::DuplicatePersistentOwner(_))
        ));
    }

    #[test]
    fn owner_extension_preserves_the_prefix_and_publishes_atomically() {
        let first = owner(0, 7, "/a.jai");
        let second = owner(1, 7, "/b.jai");
        let mut owners = UnitOwners::new(vec![first.clone()]).unwrap();
        let prefix = owners.iter().copied().collect::<Vec<_>>();

        assert_eq!(
            owners
                .extend([second.clone(), first.clone(), second])
                .unwrap(),
            vec![UnitId(1), UnitId(0), UnitId(1)]
        );
        assert_eq!(owners.iter().take(1).copied().collect::<Vec<_>>(), prefix);
        assert_eq!(owners.units_for_file(FileId(7)), &[UnitId(0), UnitId(1)]);

        let before = owners.clone();
        let conflict = (
            UnitOwner {
                file: FileId(9),
                ..first.0
            },
            first.1.clone(),
        );
        assert_eq!(
            owners.extend([owner(2, 8, "/c.jai"), conflict]),
            Err(UnitOwnersError::ConflictingPersistentOwner(
                first.0.instance_fingerprint
            ))
        );
        assert_eq!(owners, before);
        assert_eq!(
            owners.extend([owner(3, 8, "/c.jai")]),
            Err(UnitOwnersError::NonDense {
                expected: UnitId(2),
                actual: UnitId(3),
            })
        );
        assert_eq!(owners, before);
    }

    #[test]
    fn a_colliding_naming_projection_never_reuses_another_exact_key() {
        let first = owner(0, 7, "/a.jai");
        let mut owners = UnitOwners::new(vec![first.clone()]).unwrap();
        let mut collision = first.clone();
        collision.0.unit = UnitId(1);
        collision.1.module_parameters = ModuleParameterSetKey::new(std::sync::Arc::from([0x37]));
        // The projection is already a supplied field at this boundary. Keeping
        // distinct real keys exercises collision refusal without a hash knob.
        assert_eq!(
            owners.unit_for_owner_key(first.0.instance_fingerprint, &collision.1),
            None,
        );
        let before = owners.clone();
        assert_eq!(
            owners.extend([collision]),
            Err(UnitOwnersError::ConflictingPersistentOwner(
                first.0.instance_fingerprint
            )),
        );
        assert_eq!(owners, before);
        assert_eq!(
            owners.unit_for_owner_key(first.0.instance_fingerprint, &first.1),
            Some(UnitId(0)),
        );
    }

    #[test]
    fn program_parameter_fingerprints_are_order_independent_and_value_sensitive() {
        let first = ProgramParameterSetFingerprint::new(
            &[("A".into(), "1".into()), ("B".into(), "true".into())]
                .into_iter()
                .collect(),
        );
        let reordered = ProgramParameterSetFingerprint::new(
            &[("B".into(), "true".into()), ("A".into(), "1".into())]
                .into_iter()
                .collect(),
        );
        let changed = ProgramParameterSetFingerprint::new(
            &[("A".into(), "2".into()), ("B".into(), "true".into())]
                .into_iter()
                .collect(),
        );
        assert_eq!(first, reordered);
        assert_ne!(first, changed);
        assert_ne!(first, ProgramParameterSetFingerprint::empty());
    }

    #[test]
    fn generated_fingerprints_include_external_owner_source_ancestry_and_call_site() {
        let generated_owner =
            UnitFingerprint::physical("/project/meta.jai", "test", "test", "user");
        let image = |owner, source: &[u8], parent: &[u8]| {
            let parent_bytes: std::sync::Arc<[u8]> = std::sync::Arc::from(parent);
            let parent_file = crate::SourceFile {
                id: crate::FileId(4),
                path: "meta.jai".into(),
                kind: crate::SourceKind::Physical,
                revision: crate::SourceRevision(2),
                lines: crate::LineIndex::new(&parent_bytes),
                source: parent_bytes,
                origin: None,
            };
            let source_bytes: std::sync::Arc<[u8]> = std::sync::Arc::from(source);
            let source_file = crate::SourceFile {
                id: crate::FileId(5),
                path: "Producer/module.jai".into(),
                kind: crate::SourceKind::Generated,
                revision: crate::SourceRevision(3),
                lines: crate::LineIndex::new(&source_bytes),
                source: source_bytes,
                origin: Some(crate::SourceOrigin {
                    parent: crate::SourceOriginParent::Local(crate::FileId(4)),
                    call_site: crate::TextRange::new(0, 4),
                    definition_site: None,
                    label: "provider insertion".into(),
                }),
            };
            crate::SourceOriginSnapshot::new(owner, source_file, &[parent_file])
        };
        let fingerprint = |origin| UnitFingerprint::generated(generated_owner, b"child", &origin);
        let origin = |image, call_site| crate::SourceOrigin {
            parent: crate::SourceOriginParent::External(std::sync::Arc::new(image)),
            call_site,
            definition_site: None,
            label: "add_build_string".into(),
        };
        let baseline_image = image(
            UnitInstanceFingerprint([0x11; 32]),
            b"add_build_string(\"child\");",
            b"meta call\n",
        );
        let baseline = origin(baseline_image.clone(), crate::TextRange::new(0, 16));

        assert_ne!(
            fingerprint(baseline.clone()),
            fingerprint(origin(
                baseline_image.clone(),
                crate::TextRange::new(17, 33)
            ))
        );
        assert_ne!(
            fingerprint(baseline.clone()),
            fingerprint(origin(
                image(
                    UnitInstanceFingerprint([0x12; 32]),
                    b"add_build_string(\"child\");",
                    b"meta call\n",
                ),
                crate::TextRange::new(0, 16),
            ))
        );
        assert_ne!(
            fingerprint(baseline.clone()),
            fingerprint(origin(
                image(
                    UnitInstanceFingerprint([0x11; 32]),
                    b"add_build_string(\"other\");",
                    b"meta call\n",
                ),
                crate::TextRange::new(0, 16),
            ))
        );
        assert_ne!(
            fingerprint(baseline),
            fingerprint(origin(
                image(
                    UnitInstanceFingerprint([0x11; 32]),
                    b"add_build_string(\"child\");",
                    b"other root\n",
                ),
                crate::TextRange::new(0, 16),
            ))
        );
    }
}
