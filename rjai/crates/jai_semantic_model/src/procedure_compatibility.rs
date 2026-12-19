//! Structural compatibility for procedure types.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    AggregateArgument, ConstantExpression, ConstantExpressionKind, GenericParameterId, Type, TypeId,
};

#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NestedComparison {
    Propagate,
    ProcedureValue,
}

/// Controls which procedure facts a structural compatibility check observes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcedureSignatureComparison {
    compare_returns: bool,
    compare_return_names: bool,
    map_generic_parameter_identities: bool,
    compare_symbolic_array_extents_exactly: bool,
    nested_comparison: NestedComparison,
}

#[derive(Clone, Default)]
struct GenericIdentityMap(BTreeMap<GenericParameterId, GenericParameterId>);

impl GenericIdentityMap {
    fn matches(
        &self,
        actual: GenericParameterId,
        expected: GenericParameterId,
        map_identities: bool,
    ) -> bool {
        let expected = if map_identities {
            self.0.get(&expected).copied().unwrap_or(expected)
        } else {
            expected
        };
        expected == actual
    }

    fn bind(&mut self, actual: GenericParameterId, expected: GenericParameterId) -> bool {
        if self.0.get(&expected).is_some_and(|bound| *bound != actual)
            || self.0.iter().any(|(bound_expected, bound_actual)| {
                *bound_expected != expected && *bound_actual == actual
            })
        {
            return false;
        }
        self.0.insert(expected, actual);
        true
    }

    fn map_binders(&self, expression: &ConstantExpression) -> ConstantExpression {
        match expression.kind() {
            ConstantExpressionKind::Binder(expected) => expression.with_kind(
                ConstantExpressionKind::Binder(self.0.get(expected).copied().unwrap_or(*expected)),
            ),
            _ => expression
                .try_map_children(|child| {
                    Ok::<_, std::convert::Infallible>(self.map_binders(child))
                })
                .unwrap_or_else(|never| match never {}),
        }
    }
}

impl ProcedureSignatureComparison {
    /// Procedure-value compatibility preserves named returns and executable shape.
    /// Defaults belong to the static type-use header, not that shape.
    pub const PROCEDURE_VALUE: Self = Self {
        compare_returns: true,
        compare_return_names: true,
        map_generic_parameter_identities: true,
        compare_symbolic_array_extents_exactly: false,
        nested_comparison: NestedComparison::Propagate,
    };

    /// Top-level redeclarations may vary return names and formal defaults.
    ///
    /// Types nested inside that declaration retain procedure-value comparison.
    pub const REDECLARATION: Self = Self {
        compare_returns: true,
        compare_return_names: false,
        map_generic_parameter_identities: true,
        compare_symbolic_array_extents_exactly: false,
        nested_comparison: NestedComparison::ProcedureValue,
    };

    /// Structural interface-member comparison used during candidate resolution.
    /// Binders map by correspondence; procedure members use this result authoritatively, ignoring return names/defaults while keeping extent structure exact.
    pub const CANDIDATE_STRUCTURAL: Self = Self {
        compare_returns: true,
        compare_return_names: false,
        map_generic_parameter_identities: true,
        compare_symbolic_array_extents_exactly: true,
        nested_comparison: NestedComparison::Propagate,
    };

    fn for_nested_type(self) -> Self {
        match self.nested_comparison {
            NestedComparison::Propagate => self,
            NestedComparison::ProcedureValue => Self::PROCEDURE_VALUE,
        }
    }
}

/// Whether `actual` can be used where `expected` is required.
///
/// `type_of` resolves IDs in the caller's semantic view; the compatibility
/// rules themselves are shared by checking and typed-constant verification.
pub fn procedure_signature_compatible(
    actual: TypeId,
    expected: TypeId,
    comparison: ProcedureSignatureComparison,
    type_of: impl FnMut(TypeId) -> Option<Type>,
) -> bool {
    procedure_signature_compatible_with_type_substitutions(
        actual,
        expected,
        comparison,
        &BTreeMap::new(),
        type_of,
    )
}

/// Whether `actual` can be used where `expected` is required after binding
/// surrounding generic type parameters. Apply each substitution to both
/// signatures before comparing their nested types and generic binders.
pub fn procedure_signature_compatible_with_type_substitutions(
    actual: TypeId,
    expected: TypeId,
    comparison: ProcedureSignatureComparison,
    type_substitutions: &BTreeMap<GenericParameterId, TypeId>,
    mut type_of: impl FnMut(TypeId) -> Option<Type>,
) -> bool {
    let mut substituted_type_of = |type_id| {
        let mut current = type_id;
        let mut visited = BTreeSet::new();
        loop {
            let ty = type_of(current)?;
            match ty {
                Type::Parameter { name, identity } => {
                    let Some(next) = type_substitutions.get(&identity).copied() else {
                        return Some(Type::Parameter { name, identity });
                    };
                    if next == current || !visited.insert(current) {
                        return Some(Type::Parameter { name, identity });
                    }
                    current = next;
                },
                ty => return Some(ty),
            }
        }
    };
    let mut identities = GenericIdentityMap::default();
    let mut visiting = BTreeSet::new();
    signature_types_compatible(
        &mut substituted_type_of,
        actual,
        expected,
        comparison,
        &mut identities,
        &mut visiting,
    )
}

fn signature_types_compatible(
    type_of: &mut impl FnMut(TypeId) -> Option<Type>,
    actual: TypeId,
    expected: TypeId,
    comparison: ProcedureSignatureComparison,
    identities: &mut GenericIdentityMap,
    visiting: &mut BTreeSet<(TypeId, TypeId)>,
) -> bool {
    fn return_names_differ(actual: &[Option<String>], expected: &[Option<String>]) -> bool {
        actual.len() != expected.len()
            || !actual
                .iter()
                .zip(expected)
                .all(|(actual, expected)| expected.is_none() || actual == expected)
    }

    if actual == expected {
        return true;
    }
    if !visiting.insert((actual, expected)) {
        return true;
    }
    let nested_comparison = comparison.for_nested_type();
    let result = match (type_of(actual), type_of(expected)) {
        (
            Some(Type::Parameter {
                identity: actual, ..
            }),
            Some(Type::Parameter {
                identity: expected, ..
            }),
        ) => identities.matches(
            actual,
            expected,
            comparison.map_generic_parameter_identities,
        ),
        (Some(Type::Unknown { name: a }), Some(Type::Unknown { name: b })) => a == b,
        (
            Some(Type::Pointer {
                pointee: actual,
                typed: actual_typed,
            }),
            Some(Type::Pointer {
                pointee: expected,
                typed: expected_typed,
            }),
        ) => {
            actual_typed == expected_typed
                && signature_types_compatible(
                    type_of,
                    actual,
                    expected,
                    nested_comparison,
                    identities,
                    visiting,
                )
        },
        (
            Some(Type::FixedArray {
                element: actual,
                length: actual_length,
            }),
            Some(Type::FixedArray {
                element: expected,
                length: expected_length,
            }),
        ) => {
            actual_length == expected_length
                && signature_types_compatible(
                    type_of,
                    actual,
                    expected,
                    nested_comparison,
                    identities,
                    visiting,
                )
        },
        (
            Some(Type::FixedArraySymbolic {
                element: actual_element,
                length: actual_length,
                generic: actual_generic,
                extent: actual_extent,
            }),
            Some(Type::FixedArraySymbolic {
                element: expected_element,
                length: expected_length,
                generic: expected_generic,
                extent: expected_extent,
            }),
        ) => {
            let extent_matches = if comparison.compare_symbolic_array_extents_exactly {
                let generic_matches = match (actual_generic, expected_generic) {
                    (Some(actual), Some(expected)) => identities.matches(
                        actual,
                        expected,
                        comparison.map_generic_parameter_identities,
                    ),
                    (None, None) => true,
                    _ => false,
                };
                let expected_extent = if comparison.map_generic_parameter_identities {
                    identities.map_binders(&expected_extent)
                } else {
                    expected_extent
                };
                actual_length == expected_length
                    && generic_matches
                    && actual_extent == expected_extent
            } else {
                match (actual_generic, expected_generic) {
                    (Some(actual), Some(expected)) => identities.matches(
                        actual,
                        expected,
                        comparison.map_generic_parameter_identities,
                    ),
                    (None, None) => actual_length == expected_length,
                    _ => false,
                }
            };
            extent_matches
                && signature_types_compatible(
                    type_of,
                    actual_element,
                    expected_element,
                    nested_comparison,
                    identities,
                    visiting,
                )
        },
        (
            Some(Type::ArrayView { element: actual }),
            Some(Type::ArrayView { element: expected }),
        )
        | (
            Some(Type::ResizableArray { element: actual }),
            Some(Type::ResizableArray { element: expected }),
        ) => signature_types_compatible(
            type_of,
            actual,
            expected,
            nested_comparison,
            identities,
            visiting,
        ),
        (
            Some(Type::Aggregate {
                definition: actual_definition,
                arguments: actual_arguments,
            }),
            Some(Type::Aggregate {
                definition: expected_definition,
                arguments: expected_arguments,
            }),
        ) => {
            actual_definition == expected_definition
                && actual_arguments.len() == expected_arguments.len()
                && actual_arguments
                    .iter()
                    .zip(expected_arguments)
                    .all(|(actual, expected)| match (actual, expected) {
                        (AggregateArgument::Type(actual), AggregateArgument::Type(expected)) => {
                            signature_types_compatible(
                                type_of,
                                *actual,
                                expected,
                                nested_comparison,
                                identities,
                                visiting,
                            )
                        },
                        (
                            AggregateArgument::TypePack(actual),
                            AggregateArgument::TypePack(expected),
                        ) => {
                            actual.len() == expected.len()
                                && actual.iter().zip(expected.iter()).all(|(&a, &b)| {
                                    signature_types_compatible(
                                        type_of,
                                        a,
                                        b,
                                        nested_comparison,
                                        identities,
                                        visiting,
                                    )
                                })
                        },
                        (
                            AggregateArgument::Unfilled {
                                identity: actual,
                                ordinal: actual_ordinal,
                            },
                            AggregateArgument::Unfilled {
                                identity: expected,
                                ordinal: expected_ordinal,
                            },
                        ) => *actual == expected && *actual_ordinal == expected_ordinal,
                        (
                            AggregateArgument::Constant(actual),
                            AggregateArgument::Constant(expected),
                        ) => actual == &expected,
                        (AggregateArgument::Value(actual), AggregateArgument::Value(expected)) => {
                            actual == &expected
                        },
                        _ => false,
                    })
        },
        (
            Some(Type::Distinct {
                nominal_identity: actual_identity,
                underlying: actual,
                variant_flags: actual_flags,
                ..
            }),
            Some(Type::Distinct {
                nominal_identity: expected_identity,
                underlying: expected,
                variant_flags: expected_flags,
                ..
            }),
        ) => {
            actual_identity == expected_identity
                && actual_flags == expected_flags
                && signature_types_compatible(
                    type_of,
                    actual,
                    expected,
                    nested_comparison,
                    identities,
                    visiting,
                )
        },
        (
            Some(Type::Procedure {
                parameters: actual_parameters,
                returns: actual_returns,
                return_names: actual_return_names,
                directives: actual_directives,
                must_returns: actual_must_returns,
                generic_parameters: actual_generics,
                calling_convention: actual_calling_convention,
                context: actual_context,
                variadic_parameter: actual_variadic,
                ..
            }),
            Some(Type::Procedure {
                parameters: expected_parameters,
                returns: expected_returns,
                return_names: expected_return_names,
                directives: expected_directives,
                must_returns: expected_must_returns,
                generic_parameters: expected_generics,
                calling_convention: expected_calling_convention,
                context: expected_context,
                variadic_parameter: expected_variadic,
                ..
            }),
        ) => {
            if actual_calling_convention != expected_calling_convention
                || actual_directives != expected_directives
                || actual_context != expected_context
                || actual_variadic != expected_variadic
                || actual_parameters.len() != expected_parameters.len()
                || comparison.compare_returns
                    && (actual_returns.len() != expected_returns.len()
                        || actual_must_returns != expected_must_returns
                        || comparison.compare_return_names
                            && return_names_differ(&actual_return_names, &expected_return_names))
                || actual_generics.len() != expected_generics.len()
            {
                false
            } else {
                let mut nested_identities = identities.clone();
                let generic_bindings =
                    actual_generics
                        .iter()
                        .zip(&expected_generics)
                        .all(|(actual, expected)| {
                            if actual.compile_time != expected.compile_time {
                                return false;
                            }
                            if comparison.map_generic_parameter_identities {
                                if let (Some(actual), Some(expected)) =
                                    (actual.identity, expected.identity)
                                {
                                    if !nested_identities.bind(actual, expected) {
                                        return false;
                                    }
                                } else if actual.identity.is_none()
                                    && expected.identity.is_none()
                                    && actual.name != expected.name
                                {
                                    return false;
                                }
                            }
                            (match (actual.ty, expected.ty) {
                                (Some(actual), Some(expected)) => signature_types_compatible(
                                    type_of,
                                    actual,
                                    expected,
                                    nested_comparison,
                                    &mut nested_identities,
                                    visiting,
                                ),
                                (None, None) => true,
                                _ => false,
                            }) && (match (&actual.restriction, &expected.restriction) {
                                (None, None)
                                | (
                                    Some(crate::GenericRestriction::Subtype { .. }),
                                    Some(crate::GenericRestriction::Subtype { .. }),
                                )
                                | (
                                    Some(crate::GenericRestriction::Interface { .. }),
                                    Some(crate::GenericRestriction::Interface { .. }),
                                )
                                | (
                                    Some(crate::GenericRestriction::AnonymousStruct { .. }),
                                    Some(crate::GenericRestriction::AnonymousStruct { .. }),
                                ) => true,
                                (
                                    Some(crate::GenericRestriction::TypeSet {
                                        types: actual, ..
                                    }),
                                    Some(crate::GenericRestriction::TypeSet {
                                        types: expected,
                                        ..
                                    }),
                                ) => actual == expected,
                                _ => false,
                            })
                        });
                generic_bindings
                    && actual_parameters.iter().zip(&expected_parameters).all(
                        |(actual, expected)| {
                            actual.policy == expected.policy
                                && actual.using == expected.using
                                && signature_types_compatible(
                                    type_of,
                                    actual.ty,
                                    expected.ty,
                                    nested_comparison,
                                    &mut nested_identities,
                                    visiting,
                                )
                        },
                    )
                    && (!comparison.compare_returns
                        || actual_returns.iter().zip(&expected_returns).all(
                            |(actual, expected)| {
                                signature_types_compatible(
                                    type_of,
                                    *actual,
                                    *expected,
                                    nested_comparison,
                                    &mut nested_identities,
                                    visiting,
                                )
                            },
                        ))
            }
        },
        (Some(Type::Primitive(actual)), Some(Type::Primitive(expected))) => actual == expected,
        (Some(Type::Error), Some(Type::Error)) => true,
        (Some(Type::UntypedInteger), Some(Type::UntypedInteger))
        | (Some(Type::UntypedFloat), Some(Type::UntypedFloat)) => true,
        _ => false,
    };
    visiting.remove(&(actual, expected));
    result
}
