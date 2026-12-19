//! Canonical unapplied constructor nominals and application of their enclosing inputs.

use std::sync::Arc;

use super::*;

impl AggregateDef {
    /// An unapplied source constructor has genuine own binder declarations,
    /// rather than a concrete instance waiting for fabricated arguments.
    pub fn is_unapplied_constructor(&self) -> bool {
        !self.parameters.is_empty()
            && (self.template.is_none()
                || matches!(
                    self.instance_state(),
                    Some(AggregateInstanceState::Constructor(_))
                ))
    }

    /// The retained enclosing selection of an unapplied constructor. Its own
    /// binders remain the original declarations in `parameters`.
    pub fn constructor_context(&self) -> Option<&AggregateConstructionContext> {
        matches!(
            self.instance_state(),
            Some(AggregateInstanceState::Constructor(_))
        )
        .then(|| {
            self.instance_context()
                .expect("constructor owns its context")
        })
    }
}

impl AggregateStore {
    pub(crate) fn original_constructor_context(
        &self,
        base: AggregateId,
        context: &AggregateConstructionContext,
        types: &crate::TypeInterner,
        constants: &crate::ConstantInterner,
    ) -> Option<Arc<AggregateConstructionContext>> {
        let base = self.template(base);
        let key = self.constructor_key_for_context(base, context, types, constants)?;
        self.instances.get(&key)?.iter().find_map(|record| {
            let nominal = self.get(record.id)?;
            (nominal.template == Some(base)
                && matches!(
                    nominal.instance_state(),
                    Some(AggregateInstanceState::Constructor(_))
                )
                && self.same_instance_context(&record.context, context, types, constants)
                    == Some(true))
            .then(|| Arc::clone(&record.context))
        })
    }

    /// Use a constructor's selected enclosing context when admitting new own
    /// arguments. A caller cannot rebind the constructor in its own environment.
    pub fn application_context(
        &self,
        base: AggregateId,
        requested: AggregateConstructionContext,
    ) -> AggregateConstructionContext {
        if let Some(original) = self
            .get(base)
            .and_then(|definition| definition.constructor_context())
        {
            original
                .clone()
                .with_own_arguments(requested.own_arguments().clone())
        } else {
            requested
        }
    }

    /// Select a constructor without supplying, checking or executing own defaults.
    /// Exact template/context comparison follows the index lookup.
    pub(crate) fn select_constructor(
        &mut self,
        base: AggregateId,
        source: CapturedAggregateContext,
        types: &crate::TypeInterner,
        constants: &crate::ConstantInterner,
    ) -> Result<AggregateId, AggregateInstanceError> {
        let definition = self
            .get(base)
            .cloned()
            .ok_or(AggregateInstanceError::MissingTemplate)?;
        if definition.parameters.is_empty() || definition.template.is_some() {
            return Err(AggregateInstanceError::InvalidArguments);
        }
        let context = AggregateConstructionContext::source(crate::Substitution::default(), source);
        let key = self
            .constructor_key_for_context(base, &context, types, constants)
            .ok_or(AggregateInstanceError::InvalidCapturedOwner)?;
        // No enclosing owner means the admitted birth itself is source-closed.
        // Reuse that genuine declaration rather than create another global nominal.
        if context
            .source_context()
            .expect("constructor has a source")
            .owners()
            .is_empty()
        {
            return Ok(base);
        }
        if let Some(record) = self.instances.get(&key).and_then(|bucket| {
            bucket.iter().find_map(|record| {
                let nominal = self.get(record.id)?;
                (nominal.template == Some(base)
                    && matches!(
                        nominal.instance_state(),
                        Some(AggregateInstanceState::Constructor(_))
                    )
                    && self.same_instance_context(&record.context, &context, types, constants)
                        == Some(true))
                .then_some(record)
            })
        }) {
            if !record.context.compatible_capture_metadata(&context) {
                return Err(AggregateInstanceError::InvalidCapturedOwner);
            }
            return Ok(record.id);
        }
        let id = self.allocate(AggregateKey {
            kind: definition.key.kind,
            qualified_name: format!(
                "{}<constructor-{}>",
                definition.key.qualified_name,
                jai_base::Hex::new(&key.substitution.0)
            ),
            source_fingerprint: definition.key.source_fingerprint,
        });
        self.set_source(id, super::instance_identity::instance_source(key))
            .map_err(|_| AggregateInstanceError::InvalidInstance)?;
        let context = Arc::new(context);
        let nominal = Arc::make_mut(
            self.definitions
                .get_mut(id.0 as usize)
                .expect("allocated constructor"),
        );
        nominal.template = Some(base);
        nominal.parameters = definition.parameters.clone();
        nominal.anonymous = definition.anonymous;
        nominal.variadic = definition.variadic;
        nominal.lexically_local = definition.lexically_local;
        nominal.foreign = definition.foreign;
        nominal.source_body_fingerprint = definition.source_body_fingerprint;
        nominal.specified = definition.specified;
        nominal.no_padding = definition.no_padding;
        nominal.alignment = definition.alignment;
        nominal.type_info_policy = definition.type_info_policy;
        nominal.notes = definition.notes.clone();
        for (ordinal, parameter) in nominal.parameters.iter_mut().enumerate() {
            let crate::SubstitutionKey::Generic(identity) =
                super::instance_identity::aggregate_parameter_substitution_key(
                    &definition,
                    ordinal,
                )
            else {
                unreachable!("aggregate binder declarations have generic identities")
            };
            parameter.identity = Some(identity);
        }
        nominal.instance = Some(super::context::AggregateInstanceMetadata::constructor(
            key,
            Arc::clone(&context),
        ));
        self.instances
            .entry(key)
            .or_default()
            .push(super::store::AggregateInstanceRecord {
                context,
                id,
                producer: None,
            });
        self.bump_revision();
        Ok(id)
    }
}
