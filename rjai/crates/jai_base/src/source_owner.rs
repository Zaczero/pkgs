//! Source ownership before and after canonical module-instance selection.
//!
//! Template ownership is issued by the prepared source graph independently of
//! parameter values. It identifies a private source namespace; it never denotes
//! an instance or supplies linkage identity for emitted definitions.

use std::num::NonZeroU64;

use serde::{Deserialize, Serialize};

use crate::{TicketSource, UnitId, UnitInstanceFingerprint};

/// Opaque identity of one graph-owned template source.
///
/// A retained source keeps this identity across selections and source revisions.
/// Independently admitted sources have distinct owners, even when they share
/// parser allocations or contain equal bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TemplateSourceOwner {
    identity: NonZeroU64,
    physical_source: crate::UnitFingerprint,
}

impl TemplateSourceOwner {
    /// Process-local identity bytes for internal source-product fingerprints.
    ///
    /// These do not identify an emitted definition or an on-disk cache entry.
    pub const fn local_identity_bytes(self) -> [u8; 8] {
        self.identity.get().to_le_bytes()
    }

    /// Stable provenance of the actual graph-admitted compilation template.
    ///
    /// This identifies its physical source, not a selected module instance or
    /// nominal type. It is payload; the opaque issued identity distinguishes
    /// independently admitted template namespaces.
    pub const fn physical_source(self) -> crate::UnitFingerprint {
        self.physical_source
    }
}

/// Issuance authority retained by one prepared graph's source admission owner.
///
/// Tokens are allocated at source admission, not during header or value demand.
#[derive(Debug, Default)]
pub struct TemplateSourceOwnerIssuer;

impl TemplateSourceOwnerIssuer {
    /// Issue a distinct private source owner.
    pub fn issue(&self, physical_source: crate::UnitFingerprint) -> TemplateSourceOwner {
        static NEXT: TicketSource = TicketSource::new();
        let identity = NEXT
            .try_issue()
            .expect("template source owner identity space exhausted");
        TemplateSourceOwner {
            identity,
            physical_source,
        }
    }
}

/// An established canonical instance's source ownership.
///
/// The local unit selects the canonical workspace owner. Its fingerprint is a
/// portable naming projection, not authority to reuse another instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct InstanceSourceOwner {
    pub unit: UnitId,
    pub instance: UnitInstanceFingerprint,
}

impl From<crate::UnitOwner> for InstanceSourceOwner {
    fn from(owner: crate::UnitOwner) -> Self {
        Self {
            unit: owner.unit,
            instance: owner.instance_fingerprint,
        }
    }
}

/// Ownership domain of admitted syntax and its semantic source products.
///
/// A template cannot be projected to a final instance. Instantiation establishes
/// an explicit source/binding correspondence and creates instance-owned products;
/// it does not relabel existing template identities.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SourceOwnerIdentity<Instance = InstanceSourceOwner> {
    Instance(Instance),
    Template(TemplateSourceOwner),
}

impl<Instance> From<Instance> for SourceOwnerIdentity<Instance> {
    fn from(owner: Instance) -> Self {
        Self::Instance(owner)
    }
}

impl From<&crate::UnitOwner> for SourceOwnerIdentity<crate::UnitOwner> {
    fn from(owner: &crate::UnitOwner) -> Self {
        Self::Instance(*owner)
    }
}

impl From<crate::UnitOwner> for SourceOwnerIdentity {
    fn from(owner: crate::UnitOwner) -> Self {
        Self::Instance(owner.into())
    }
}

impl<Instance: Copy> SourceOwnerIdentity<Instance> {
    /// Return instance coordinates only when canonical instance selection exists.
    pub const fn instance(self) -> Option<Instance> {
        match self {
            Self::Instance(owner) => Some(owner),
            Self::Template(_) => None,
        }
    }

    /// Project established instance coordinates without changing template identity.
    ///
    /// For example, source metadata projects its canonical owner to the local
    /// unit for a workspace lookup. A template never invokes the projection.
    pub fn map_instance<Output>(
        self,
        project: impl FnOnce(Instance) -> Output,
    ) -> SourceOwnerIdentity<Output> {
        match self {
            Self::Instance(owner) => SourceOwnerIdentity::Instance(project(owner)),
            Self::Template(owner) => SourceOwnerIdentity::Template(owner),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        FileId, LineIndex, SourceAdmissionProjection, SourceFile, SourceKind, SourceOrigin,
        SourceOriginParent, SourceRevision, TextRange, UnitFingerprint,
    };

    #[test]
    fn template_provenance_is_stable_without_merging_private_source_owners() {
        let physical =
            UnitFingerprint::physical("/project/parameters.jai", "debug", "linux-x86-64", "user");
        let issuer = TemplateSourceOwnerIssuer;
        let first = issuer.issue(physical);
        let second = issuer.issue(physical);
        assert_ne!(first, second);
        let bytes: Arc<[u8]> = Arc::from(&b"#module_parameters(N: s64 = 7);"[..]);
        let source = Arc::new(SourceFile {
            id: FileId(19),
            path: "/project/parameters.jai".into(),
            kind: SourceKind::Physical,
            revision: SourceRevision(3),
            lines: LineIndex::new(&bytes),
            source: bytes,
            origin: None,
        });
        let admission = SourceAdmissionProjection::identity(source, &[]).unwrap();
        let coordinate = |owner| {
            admission
                .bind(SourceOwnerIdentity::Template(owner))
                .unwrap()
        };
        let first_coordinate = coordinate(first);
        let second_coordinate = coordinate(second);
        assert_ne!(
            first_coordinate.origin().identity(),
            second_coordinate.origin().identity()
        );
        assert_eq!(
            first_coordinate.origin().owner,
            SourceOwnerIdentity::Template(first)
        );

        let emission = |coordinates: &crate::SourceCoordinateContext, ordinal| {
            UnitFingerprint::emission(
                ordinal,
                "/project/generated.jai",
                b"value :: 7;",
                Some(&SourceOrigin {
                    parent: SourceOriginParent::External(Arc::clone(coordinates.origin())),
                    call_site: TextRange::new(0, 1),
                    definition_site: None,
                    label: "parameter generator".into(),
                }),
                "debug",
                "linux-x86-64",
                "user",
            )
        };
        assert_eq!(
            emission(&first_coordinate, 0),
            emission(&second_coordinate, 0)
        );
        assert_ne!(
            emission(&first_coordinate, 0),
            emission(&first_coordinate, 1)
        );
    }
}
