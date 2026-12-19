use super::{
    AggregateCompositionOccurrence, AggregateMemberRecord, CompletedMembers, EnumValue,
    MemberProductBuilder, MemberProductError, MemberProductUnavailable,
};

/// The completed enum member product consumed by checking, reflection,
/// execution and debug information.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedEnumMembers {
    members: CompletedMembers<EnumValue>,
    using_occurrences: Box<[AggregateCompositionOccurrence]>,
}

impl CompletedEnumMembers {
    pub fn members(&self) -> &[AggregateMemberRecord<EnumValue>] {
        self.members.members()
    }

    pub fn get(&self, name: &str) -> Option<&AggregateMemberRecord<EnumValue>> {
        if name == "_" {
            return None;
        }
        self.members.get(name)
    }

    pub fn get_by_identity(
        &self,
        identity: super::AggregateMemberId,
    ) -> Option<&AggregateMemberRecord<EnumValue>> {
        self.members.get_by_identity(identity)
    }

    pub fn using_occurrences(&self) -> &[AggregateCompositionOccurrence] {
        &self.using_occurrences
    }

    pub fn contains_using_occurrence(&self, occurrence: &AggregateCompositionOccurrence) -> bool {
        self.using_occurrences.contains(occurrence)
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn try_map_values<E>(
        &self,
        mut map: impl FnMut(crate::ConstId) -> Result<crate::ConstId, E>,
    ) -> Result<Self, E> {
        let members = self.members.try_map_payload(|value| {
            Ok(EnumValue {
                value: map(value.value)?,
            })
        })?;
        Ok(Self {
            members,
            using_occurrences: self.using_occurrences.clone(),
        })
    }
}

/// Builder for one complete enum membership product. The builder owns ordering
/// and refuses duplicate destination names or member identities.
pub struct EnumMemberBuilder {
    members: MemberProductBuilder<EnumValue>,
    using_occurrences: Vec<AggregateCompositionOccurrence>,
}

impl Default for EnumMemberBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl EnumMemberBuilder {
    pub fn new() -> Self {
        Self {
            members: MemberProductBuilder::new(),
            using_occurrences: Vec::new(),
        }
    }

    pub fn push(
        &mut self,
        member: AggregateMemberRecord<EnumValue>,
    ) -> Result<(), MemberProductError> {
        let named = member.name != "_";
        self.members.push_with_binding(member, named)
    }

    pub fn record_using_occurrence(&mut self, occurrence: AggregateCompositionOccurrence) {
        self.using_occurrences.push(occurrence);
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn finish(self) -> CompletedEnumMembers {
        CompletedEnumMembers {
            members: self.members.finish(),
            using_occurrences: self.using_occurrences.into_boxed_slice(),
        }
    }
}

/// Enum membership is a product with an explicit completion state; a pending
/// enum has no readable member slice.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum EnumMemberPublication {
    #[default]
    Pending,
    Complete(CompletedEnumMembers),
}

impl EnumMemberPublication {
    pub fn complete(builder: EnumMemberBuilder) -> Self {
        Self::Complete(builder.finish())
    }

    pub fn completed(&self) -> Result<&CompletedEnumMembers, MemberProductUnavailable> {
        match self {
            Self::Pending => Err(MemberProductUnavailable::Pending),
            Self::Complete(members) => Ok(members),
        }
    }

    pub fn try_map_values<E>(
        &self,
        map: impl FnMut(crate::ConstId) -> Result<crate::ConstId, E>,
    ) -> Result<Self, E> {
        match self {
            Self::Pending => Ok(Self::Pending),
            Self::Complete(members) => Ok(Self::Complete(members.try_map_values(map)?)),
        }
    }
}
