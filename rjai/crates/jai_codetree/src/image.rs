use std::collections::{BTreeMap, VecDeque};

use crate::{CodeNodeId, CodeNodeReference, CodeTreeOwnerId, CodeTreeVersion, PublishedCodeTree};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct GraphKey {
    owner: CodeTreeOwnerId,
    version: CodeTreeVersion,
}

/// One exact pin's position and outgoing revision references. Closing the
/// graph establishes these once; subnode identities traverse pin edges,
/// without rescanning every syntax node.
#[derive(Clone, Debug)]
struct GraphPin {
    position: usize,
    references: Box<[GraphKey]>,
}

/// Aliases of one published revision have the same Code identity.
/// This process-local key is not serialized.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CodeRevisionIdentity {
    owner: CodeTreeOwnerId,
    revision: CodeTreeVersion,
}

impl std::fmt::Debug for CodeRevisionIdentity {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("CodeRevisionIdentity(<opaque>)")
    }
}

impl PublishedCodeTree {
    pub fn revision_identity(&self) -> CodeRevisionIdentity {
        CodeRevisionIdentity {
            owner: self.owner(),
            revision: self.version(),
        }
    }
}

/// The immutable graph closure reachable through exact owner/version references.
#[derive(Clone, Debug)]
pub struct CodeGraphImage {
    primary: PublishedCodeTree,
    references: Box<[PublishedCodeTree]>,
    index: BTreeMap<GraphKey, GraphPin>,
}

impl PartialEq for CodeGraphImage {
    fn eq(&self, other: &Self) -> bool {
        self.revision_identity() == other.revision_identity()
    }
}

impl Eq for CodeGraphImage {}

/// Exact local revision identity for the complete pinned graph closure.
/// Includes the exact published revisions selected for external references.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CodeGraphRevisionIdentity {
    primary: CodeRevisionIdentity,
    references: Box<[CodeRevisionIdentity]>,
}

impl CodeGraphRevisionIdentity {
    pub fn primary(&self) -> CodeRevisionIdentity {
        self.primary
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CodeGraphImageError {
    #[error("a referenced Code revision is unavailable")]
    MissingGraph {
        owner: CodeTreeOwnerId,
        version: CodeTreeVersion,
    },
    #[error("a referenced Code revision does not match the retained revision")]
    PinIdentityMismatch {
        expected_owner: CodeTreeOwnerId,
        expected_version: CodeTreeVersion,
        actual_owner: CodeTreeOwnerId,
        actual_version: CodeTreeVersion,
    },
    #[error("a referenced Code node does not exist in its retained revision")]
    InvalidReference {
        owner: CodeTreeOwnerId,
        version: CodeTreeVersion,
        node: CodeNodeId,
    },
}

impl CodeGraphImage {
    /// Retain the primary revision and every exact graph revision it references.
    pub fn close(
        primary: PublishedCodeTree,
        mut resolve: impl FnMut(CodeTreeOwnerId, CodeTreeVersion) -> Option<PublishedCodeTree>,
    ) -> Result<Self, CodeGraphImageError> {
        let primary_key = GraphKey {
            owner: primary.owner(),
            version: primary.version(),
        };
        let mut pins = BTreeMap::from([(primary_key, primary.clone())]);
        let mut pending = VecDeque::from([primary_key]);
        let mut edges = BTreeMap::new();
        while let Some(source_key) = pending.pop_front() {
            let source = pins
                .get(&source_key)
                .cloned()
                .expect("pending graph key was inserted");
            let mut references = std::collections::BTreeSet::new();
            source.tree().try_for_each_graph_reference(|reference| {
                match reference {
                    // Publication already checked all local references in this
                    // immutable revision.
                    CodeNodeReference::Local(_) => {},
                    CodeNodeReference::Owned { owner, handle } => {
                        let target_key = GraphKey {
                            owner,
                            version: handle.version,
                        };
                        references.insert(target_key);
                        if let Some(target) = pins.get(&target_key) {
                            if target.tree().node(handle.node).is_err() {
                                return Err(CodeGraphImageError::InvalidReference {
                                    owner,
                                    version: handle.version,
                                    node: handle.node,
                                });
                            }
                            return Ok(());
                        }

                        let target = resolve(owner, handle.version).ok_or(
                            CodeGraphImageError::MissingGraph {
                                owner,
                                version: handle.version,
                            },
                        )?;
                        if target.owner() != owner || target.version() != handle.version {
                            return Err(CodeGraphImageError::PinIdentityMismatch {
                                expected_owner: owner,
                                expected_version: handle.version,
                                actual_owner: target.owner(),
                                actual_version: target.version(),
                            });
                        }
                        if target.tree().node(handle.node).is_err() {
                            return Err(CodeGraphImageError::InvalidReference {
                                owner,
                                version: handle.version,
                                node: handle.node,
                            });
                        }
                        pins.insert(target_key, target);
                        pending.push_back(target_key);
                    },
                }
                Ok(())
            })?;
            edges.insert(source_key, references.into_iter().collect::<Box<[_]>>());
        }

        let primary = pins
            .remove(&primary_key)
            .expect("the primary pin remains in the image");
        let references = pins.into_values().collect::<Vec<_>>();
        let mut index = BTreeMap::from([(primary_key, GraphPin {
            position: 0,
            references: edges
                .remove(&primary_key)
                .expect("the primary pin was visited"),
        })]);
        for (position, pin) in references.iter().enumerate() {
            let key = GraphKey {
                owner: pin.owner(),
                version: pin.version(),
            };
            index.insert(key, GraphPin {
                position: position + 1,
                references: edges.remove(&key).expect("each retained pin was visited"),
            });
        }
        Ok(Self {
            primary,
            references: references.into_boxed_slice(),
            index,
        })
    }

    pub fn primary(&self) -> &PublishedCodeTree {
        &self.primary
    }

    pub fn revision_identity(&self) -> CodeGraphRevisionIdentity {
        CodeGraphRevisionIdentity {
            primary: self.primary.revision_identity(),
            references: self
                .references
                .iter()
                .map(PublishedCodeTree::revision_identity)
                .collect(),
        }
    }

    /// Re-root the identity within this already authenticated closure. Node
    /// ordinals are local to a revision, so selecting a foreign pin must also
    /// select that pin as the identity's primary revision.
    pub fn revision_identity_for(
        &self,
        owner: CodeTreeOwnerId,
        version: CodeTreeVersion,
    ) -> Option<CodeGraphRevisionIdentity> {
        let primary = self.tree(owner, version)?.revision_identity();
        let selected = GraphKey { owner, version };
        let mut reached = std::collections::BTreeSet::from([selected]);
        let mut pending = VecDeque::from([selected]);
        while let Some(key) = pending.pop_front() {
            for dependency in &self.index.get(&key)?.references {
                if reached.insert(*dependency) {
                    pending.push_back(*dependency);
                }
            }
        }
        let mut references = reached
            .into_iter()
            .filter(|key| *key != selected)
            .map(|key| {
                self.tree(key.owner, key.version)
                    .map(PublishedCodeTree::revision_identity)
            })
            .collect::<Option<Vec<_>>>()?;
        references.sort_unstable();
        Some(CodeGraphRevisionIdentity {
            primary,
            references: references.into_boxed_slice(),
        })
    }

    pub fn tree(
        &self,
        owner: CodeTreeOwnerId,
        version: CodeTreeVersion,
    ) -> Option<&PublishedCodeTree> {
        let position = self.index.get(&GraphKey { owner, version })?.position;
        if position == 0 {
            Some(&self.primary)
        } else {
            self.references.get(position - 1)
        }
    }

    /// Resolve an exact revision within this authenticated closure.
    pub fn revision(&self, identity: CodeRevisionIdentity) -> Option<&PublishedCodeTree> {
        self.tree(identity.owner, identity.revision)
    }

    pub fn pins(&self) -> impl Iterator<Item = &PublishedCodeTree> {
        std::iter::once(&self.primary).chain(self.references.iter())
    }

    /// Visit revisions in first-reference order, independent of issued IDs.
    pub fn pins_in_source_order(&self) -> Vec<&PublishedCodeTree> {
        let mut result = Vec::new();
        let mut seen = std::collections::BTreeSet::new();
        let mut pending = VecDeque::from([&self.primary]);
        seen.insert((self.primary.owner(), self.primary.version()));
        while let Some(pin) = pending.pop_front() {
            result.push(pin);
            for node in &pin.nodes {
                for reference in node.references() {
                    if let CodeNodeReference::Owned { owner, handle } = reference
                        && seen.insert((owner, handle.version))
                        && let Some(target) = self.tree(owner, handle.version)
                    {
                        pending.push_back(target);
                    }
                }
            }
        }
        result
    }

    pub fn len(&self) -> usize {
        self.index.len()
    }

    pub fn is_empty(&self) -> bool {
        false
    }
}
