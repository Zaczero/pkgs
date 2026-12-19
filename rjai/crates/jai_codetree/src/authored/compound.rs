//! The parser owns each written binding or place. Only the property record
//! and list container are synthesized by the public compound view.

use super::*;
use crate::{CodeArgumentModifier as Modifier, CodeNodeChild};

impl Projection<'_> {
    pub(super) fn compound(
        &mut self,
        tree: &SyntaxTree,
        node: CodeNodeId,
        form: DeclForm,
        declaration: jai_parse::DeclSyntax,
    ) -> Option<()> {
        let operator = match form {
            DeclForm::Inferred => Some(K::ColonEq),
            DeclForm::TypedInitialized | DeclForm::Mixed => Some(K::Eq),
            DeclForm::Constant | DeclForm::TypedConstant | DeclForm::Typed => None,
            _ => return None,
        }
        .and_then(|kind| jai_parse::operator_token(kind.spelling()?.as_bytes()))
        .and_then(|token| {
            jai_parse::compiler_operator_type_value(jai_parse::SyntaxOperator::Infix(token))
        });
        let first_value = self.builder.nodes[node.0 as usize].child_edges.len();
        for (i, value) in tree.list(declaration.values).enumerate() {
            let value = self.expression(tree, value)?;
            let role = if i == 0 {
                Role::DeclarationExpression
            } else {
                Role::DeclarationValue(i as u32 - 1)
            };
            self.builder.add_child(node, role, value);
        }
        let shared = self.builder.nodes[node.0 as usize].child(Role::DeclarationType);
        let list = shared
            .and_then(|ty| self.builder.nodes[ty.0 as usize].child(Role::TypeValuedExpression))
            .filter(|&value| self.builder.nodes[value.0 as usize].kind == Kind::Aggregate);
        let mut targets = Vec::with_capacity(tree.list(declaration.targets).len());
        for (i, target) in tree.list(declaration.targets).enumerate() {
            let (place, mode, annotation) = tree.declaration_target(target, form);
            let (child, modifier) = if let Some(name) = self.written_name(tree, place) {
                let child = if let Some(ty) = annotation {
                    let child = self.builder.push(
                        Kind::Declaration,
                        tree.span(target),
                        Some(name.to_owned()),
                    );
                    self.builder.node_mut(child).metadata = Data::Declaration {
                        flags: crate::CodeDeclarationFlags::default(),
                        formal: None,
                        binder_range: Some(tree.span(place)),
                    };
                    let ty = self.type_instantiation(tree, ty)?;
                    self.builder.add_child(child, Role::DeclarationType, ty);
                    child
                } else {
                    self.builder.push_spelled(Kind::Ident, tree.span(place))
                };
                self.record(child, place);
                (
                    child,
                    if mode == jai_parse::TargetMode::Assign {
                        Modifier::Assign
                    } else {
                        Modifier::Declare
                    },
                )
            } else if matches!(
                tree.node(expression::ungroup(tree, place)),
                V::Member { base: Some(_), .. }
                    | V::DynamicMember { base: Some(_), .. }
                    | V::Index { .. }
            ) {
                (self.expression(tree, place)?, Modifier::Assign)
            } else {
                // A recovered target is not an implicit assignment.
                return None;
            };
            // The common properties record can have one shared type, a type
            // list, or separate annotations on each target. Pair occurrences
            // directly, before finish_compound moves the value edges.
            if let Some(value) = self.builder.nodes[node.0 as usize]
                .child_edges
                .get(first_value + i)
            {
                let ty = if let Some(list) = list {
                    Some(self.builder.nodes[list.0 as usize].child_edges.get(i)?.node)
                } else {
                    shared.or_else(|| {
                        self.builder.nodes[child.0 as usize].child(Role::DeclarationType)
                    })
                };
                if let Some(ty) = ty {
                    self.contextual_literal(value.node, ty);
                }
            }
            targets.push(CodeNodeChild {
                role: Role::AggregateElement(i as u32),
                node: child,
                modifier,
            });
        }
        self.builder.finish_compound(node, targets, operator, false);
        Some(())
    }
}
