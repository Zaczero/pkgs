//! Projections of the members a `Code_Node` subtype adds: literal values,
//! type instantiation operands, declarations, procedure headers and calls,
//! identifiers, returns, `for` iteration and call arguments.

use jai_comptime_protocol::{CodeLiteralValueFlags, LiteralCategory};

use super::{CodeTreeRuntime, CodeTreeRuntimeError, CodeValue, map_code_tree_error};
use crate::{AggregateKey, Value};

fn decoded_note(node: &jai_codetree::CodeNode) -> Result<Vec<u8>, CodeTreeRuntimeError> {
    node.note_text()
        .map_err(|cause| CodeTreeRuntimeError::InvalidNote {
            node: node.id,
            cause,
        })?
        .ok_or(CodeTreeRuntimeError::InvalidValue)
}

/// `Code_Literal.values`: scalar payloads and aggregate-literal syntax roles.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CodeLiteralValues {
    pub arguments: Vec<CodeValue>,
    pub type_expression: Option<CodeValue>,
    pub array_element_type: Option<CodeValue>,
    pub array_alignment: Option<CodeValue>,
    pub array_members: Vec<CodeValue>,
    pub u64: u64,
    pub float64: f64,
    pub s64: i64,
    pub string: Vec<u8>,
    pub flags: CodeLiteralValueFlags,
}

impl CodeLiteralValues {
    /// A signed editor payload and a full-width unsigned literal both occupy
    /// the same word in the guest, even when only one projection fits.
    pub(crate) fn integer_word(&self) -> u64 {
        if self.s64 < 0 {
            self.s64 as u64
        } else {
            self.u64
        }
    }
}

impl<'a> CodeTreeRuntime<'a> {
    pub fn node_data_field(
        &self,
        value: CodeValue,
        field: jai_codetree::CodeNodeField,
    ) -> Result<jai_codetree::CodeNodeDataValue, CodeTreeRuntimeError> {
        self.node(value)?
            .metadata
            .field(field)
            .ok_or(CodeTreeRuntimeError::InvalidValue)
    }

    pub fn node_reference_field(
        &self,
        value: CodeValue,
        field: jai_codetree::CodeNodeReferenceField,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let Some(reference) = self.node(value)?.metadata.reference(field) else {
            return Ok(None);
        };
        self.referenced_node(value, reference)
    }

    pub fn child_list(
        &self,
        value: CodeValue,
        family: jai_codetree::CodeChildRole,
    ) -> Result<Vec<CodeValue>, CodeTreeRuntimeError> {
        let (tree, handle) = self.node_projection(value)?;
        let node = tree.node(handle.node).map_err(map_code_tree_error)?;
        if !family.valid_for(&node.kind) {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        Ok(node
            .children_with(|role| family.same_family(role))
            .map(|child| self.stamp_node(value, tree.handle(child)))
            .collect())
    }

    /// The modifier is owned by each comma-list occurrence, so repeated
    /// occurrences can alias one syntax node while declaring/assigning differently.
    pub fn comma_separated_arguments(
        &self,
        value: CodeValue,
    ) -> Result<Vec<(CodeValue, jai_codetree::CodeArgumentModifier)>, CodeTreeRuntimeError> {
        let (tree, handle) = self.node_projection(value)?;
        let node = tree
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::Aggregate)
            .map_err(map_code_tree_error)?;
        Ok(node
            .child_edges
            .iter()
            .filter(|edge| matches!(edge.role, jai_codetree::CodeChildRole::AggregateElement(_)))
            .map(|edge| {
                (
                    self.stamp_node(value, tree.handle(edge.node)),
                    edge.modifier,
                )
            })
            .collect())
    }

    pub fn struct_notes(&self, value: CodeValue) -> Result<Vec<Vec<u8>>, CodeTreeRuntimeError> {
        self.aggregate_notes(value, jai_codetree::CodeNodeKind::Struct)
    }

    pub fn enum_notes(&self, value: CodeValue) -> Result<Vec<Vec<u8>>, CodeTreeRuntimeError> {
        self.aggregate_notes(value, jai_codetree::CodeNodeKind::Enum)
    }

    fn aggregate_notes(
        &self,
        value: CodeValue,
        kind: jai_codetree::CodeNodeKind,
    ) -> Result<Vec<Vec<u8>>, CodeTreeRuntimeError> {
        let (tree, handle) = self.projection(value)?;
        let node = tree
            .node_of_kind(handle.node, kind)
            .map_err(map_code_tree_error)?;
        let note_role = if node.kind == jai_codetree::CodeNodeKind::Struct {
            jai_codetree::CodeChildRole::StructNote(0)
        } else {
            jai_codetree::CodeChildRole::EnumNote(0)
        };
        node.child_edges
            .iter()
            .filter(|edge| note_role.same_family(edge.role))
            .map(|edge| {
                tree.node(edge.node)
                    .map_err(map_code_tree_error)
                    .and_then(decoded_note)
            })
            .collect()
    }

    pub fn literal_s64(&self, value: CodeValue) -> Result<i64, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::Literal)?;
        match node.literal.as_ref() {
            Some(jai_codetree::CodeLiteralValue::Number {
                s64: Some(value), ..
            }) => Ok(*value),
            _ => Err(CodeTreeRuntimeError::InvalidLiteral(node.id)),
        }
    }

    pub fn operator_type(&self, value: CodeValue) -> Result<u32, CodeTreeRuntimeError> {
        let node = self.node(value)?;
        if !matches!(
            &node.kind,
            jai_codetree::CodeNodeKind::BinaryOperator
                | jai_codetree::CodeNodeKind::UnaryOperator
                | jai_codetree::CodeNodeKind::Subscript
                | jai_codetree::CodeNodeKind::CompoundDeclaration
        ) {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        if node.kind == jai_codetree::CodeNodeKind::CompoundDeclaration {
            Ok(node.operator_type.unwrap_or(0))
        } else {
            node.operator_type.ok_or(CodeTreeRuntimeError::InvalidValue)
        }
    }

    pub fn literal_string(&self, value: CodeValue) -> Result<Vec<u8>, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::Literal)?;
        match node.literal.as_ref() {
            Some(jai_codetree::CodeLiteralValue::String(value)) => Ok(value.clone()),
            _ => Err(CodeTreeRuntimeError::InvalidLiteral(node.id)),
        }
    }

    pub fn literal_value_type(&self, value: CodeValue) -> Result<u64, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::Literal)?;
        let category = match node.literal.as_ref() {
            Some(jai_codetree::CodeLiteralValue::Number { .. }) => LiteralCategory::Number,
            Some(jai_codetree::CodeLiteralValue::String(_)) => LiteralCategory::String,
            Some(jai_codetree::CodeLiteralValue::Character(_)) => LiteralCategory::Character,
            Some(jai_codetree::CodeLiteralValue::StructLiteral) => LiteralCategory::Struct,
            Some(jai_codetree::CodeLiteralValue::ArrayLiteral) => LiteralCategory::Array,
            Some(jai_codetree::CodeLiteralValue::Other(text))
                if matches!(text.as_str(), "true" | "false") =>
            {
                LiteralCategory::Boolean
            },
            Some(jai_codetree::CodeLiteralValue::Null) => LiteralCategory::Pointer,
            Some(jai_codetree::CodeLiteralValue::Other(_)) => LiteralCategory::Other,
            None => return Err(CodeTreeRuntimeError::InvalidLiteral(node.id)),
        };
        Ok(category.abi_value() as u64)
    }

    pub fn literal_values(
        &self,
        value: CodeValue,
    ) -> Result<CodeLiteralValues, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::Literal)
            .map_err(map_code_tree_error)?;
        let arguments = node
            .children_with(|role| {
                matches!(role, jai_codetree::CodeChildRole::StructLiteralArgument(_))
            })
            .map(|child| self.stamp_node(value, view.handle(child)))
            .collect();
        let type_expression = node
            .child(jai_codetree::CodeChildRole::StructLiteralTypeExpression)
            .map(|child| self.stamp_node(value, view.handle(child)));
        let array_element_type = node
            .child(jai_codetree::CodeChildRole::ArrayLiteralElementType)
            .map(|child| self.stamp_node(value, view.handle(child)));
        let array_alignment = node
            .child(jai_codetree::CodeChildRole::ArrayLiteralAlignment)
            .map(|child| self.stamp_node(value, view.handle(child)));
        let array_members = node
            .children_with(|role| {
                matches!(role, jai_codetree::CodeChildRole::ArrayLiteralMember(_))
            })
            .map(|child| self.stamp_node(value, view.handle(child)))
            .collect();
        let mut values = CodeLiteralValues {
            arguments,
            type_expression,
            array_element_type,
            array_alignment,
            array_members,
            ..CodeLiteralValues::default()
        };
        match node.literal.as_ref() {
            Some(jai_codetree::CodeLiteralValue::Number { text, kind, s64 }) => {
                let raw = text.trim();
                // Only the signed-value editor owns a leading minus inside a
                // literal node; source unary minus remains a separate node.
                let signed_decimal = match (*kind, *s64, raw.strip_prefix('-')) {
                    (jai_parse::NumberKind::DecimalInteger, Some(value), Some(magnitude))
                        if value < 0 =>
                    {
                        Some((magnitude, value))
                    },
                    _ => None,
                };
                if raw.starts_with('-') && signed_decimal.is_none() {
                    return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                }
                let integer_spelling = signed_decimal.map_or(raw, |(magnitude, _)| magnitude);
                let integer_value = match *kind {
                    jai_parse::NumberKind::DecimalInteger
                    | jai_parse::NumberKind::BinaryInteger
                    | jai_parse::NumberKind::OctalInteger
                    | jai_parse::NumberKind::HexInteger => {
                        match jai_parse::decode_integer_literal(integer_spelling.as_bytes(), *kind)
                        {
                            Ok(value) => Some(value),
                            Err(jai_parse::IntegerLiteralError::OutOfRange)
                                if signed_decimal.is_none() =>
                            {
                                None
                            },
                            Err(_) => return Err(CodeTreeRuntimeError::InvalidLiteral(node.id)),
                        }
                    },
                    jai_parse::NumberKind::DecimalFloat | jai_parse::NumberKind::HexFloat => None,
                };
                let signed_integer = if let Some((_, signed_value)) = signed_decimal {
                    let Some(magnitude) = integer_value else {
                        return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                    };
                    let integer = -num_bigint::BigInt::from(magnitude);
                    if integer != num_bigint::BigInt::from(signed_value) {
                        return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                    }
                    Some(integer)
                } else {
                    if let Some(value) = s64
                        && (*value < 0 || integer_value != u64::try_from(*value).ok())
                    {
                        return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                    }
                    None
                };
                values.u64 = if signed_decimal.is_some() {
                    0
                } else {
                    integer_value.unwrap_or_default()
                };
                let bits = match *kind {
                    jai_parse::NumberKind::DecimalInteger if signed_decimal.is_some() => {
                        let Some(value) = signed_integer.as_ref() else {
                            return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                        };
                        jai_semantic_model::FloatBits::from_integer(
                            value,
                            jai_semantic_model::FloatWidth::F64,
                        )
                        .map_err(|_| CodeTreeRuntimeError::InvalidLiteral(node.id))?
                    },
                    jai_parse::NumberKind::DecimalInteger
                    | jai_parse::NumberKind::DecimalFloat
                    | jai_parse::NumberKind::HexFloat => {
                        let spelling = String::from_utf8_lossy_owned(
                            jai_parse::normalize_number_literal(raw.as_bytes()),
                        );
                        jai_semantic_model::FloatLiteral {
                            lexeme: spelling,
                            kind: *kind,
                        }
                        .bits_at_width(jai_semantic_model::FloatWidth::F64)
                        .map_err(|_| CodeTreeRuntimeError::InvalidLiteral(node.id))?
                    },
                    jai_parse::NumberKind::BinaryInteger
                    | jai_parse::NumberKind::OctalInteger
                    | jai_parse::NumberKind::HexInteger => match integer_value {
                        Some(value) => jai_semantic_model::FloatBits::from_integer(
                            &num_bigint::BigInt::from(value),
                            jai_semantic_model::FloatWidth::F64,
                        )
                        .map_err(|_| CodeTreeRuntimeError::InvalidLiteral(node.id))?,
                        None => {
                            // Keep the full integer for float conversion even
                            // though Code_Literal_Values.u64 cannot hold it.
                            let mut constants = jai_semantic_model::ConstantInterner::new();
                            let (constant, diagnostics) =
                                jai_semantic_model::parse_constant(raw.as_bytes(), &mut constants);
                            if diagnostics
                                .iter()
                                .any(jai_semantic_model::UnplacedDiagnostic::is_error)
                            {
                                return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                            }
                            let Some(jai_semantic_model::ConstantValue::Integer(value)) =
                                constants.get(constant)
                            else {
                                return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                            };
                            jai_semantic_model::FloatBits::from_integer(
                                value,
                                jai_semantic_model::FloatWidth::F64,
                            )
                            .map_err(|_| CodeTreeRuntimeError::InvalidLiteral(node.id))?
                        },
                    },
                };
                let jai_semantic_model::FloatBits::F64(bits) = bits else {
                    return Err(CodeTreeRuntimeError::InvalidLiteral(node.id));
                };
                values.float64 = f64::from_bits(bits);
                values.s64 = s64.unwrap_or_default();
                // FLOAT follows the lexer's integer/float category.
                if matches!(
                    *kind,
                    jai_parse::NumberKind::DecimalFloat | jai_parse::NumberKind::HexFloat
                ) {
                    values.flags.insert(CodeLiteralValueFlags::FLOAT);
                }
                if raw.starts_with('-') {
                    values.flags.insert(CodeLiteralValueFlags::MINUS_SIGN);
                }
            },
            Some(
                jai_codetree::CodeLiteralValue::String(text)
                | jai_codetree::CodeLiteralValue::Character(text),
            ) => values.string = text.clone(),
            Some(jai_codetree::CodeLiteralValue::Other(text))
                if text == "true" || text == "false" =>
            {
                values.u64 = u64::from(text == "true");
                values.s64 = i64::from(text == "true");
                values.float64 = f64::from(u8::from(text == "true"));
            },
            Some(jai_codetree::CodeLiteralValue::Other(_))
            | Some(jai_codetree::CodeLiteralValue::Null)
            | Some(jai_codetree::CodeLiteralValue::StructLiteral)
            | Some(jai_codetree::CodeLiteralValue::ArrayLiteral)
            | None => {},
        }
        Ok(values)
    }

    pub fn type_instantiation_result(
        &self,
        value: CodeValue,
    ) -> Result<Option<jai_semantic_model::TypeInfoId>, CodeTreeRuntimeError> {
        self.type_value(value)
    }

    pub fn node_name(&self, value: CodeValue) -> Result<String, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        let name = match &node.kind {
            jai_codetree::CodeNodeKind::Declaration => view
                .declaration_name(handle.node)
                .map_err(map_code_tree_error)?,
            // Anonymous types have a source extent, but no binding name.
            jai_codetree::CodeNodeKind::Struct
            | jai_codetree::CodeNodeKind::Enum
            | jai_codetree::CodeNodeKind::ProcedureHeader => node.text.clone().unwrap_or_default(),
            _ => return Err(CodeTreeRuntimeError::InvalidValue),
        };
        Ok(name)
    }

    pub fn declaration_expression(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::Declaration)
            .map_err(map_code_tree_error)?;
        let Some(child) = node
            .child(jai_codetree::CodeChildRole::DeclarationExpression)
            .or_else(|| node.child(jai_codetree::CodeChildRole::DeclarationValue(0)))
        else {
            return Ok(None);
        };
        Ok(Some(self.stamp_node(value, view.handle(child))))
    }

    pub fn declaration_type_inst(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::Declaration)
            .map_err(map_code_tree_error)?;
        Ok(node
            .child(jai_codetree::CodeChildRole::DeclarationType)
            .map(|child| self.stamp_node(value, view.handle(child))))
    }

    pub fn procedure_flags(
        &self,
        value: CodeValue,
    ) -> Result<jai_codetree::CodeProcedureFlags, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::ProcedureHeader)?;
        Ok(node.procedure_flags)
    }

    pub fn procedure_header_arguments(
        &self,
        value: CodeValue,
    ) -> Result<Vec<jai_codetree::CodeNodeHandle>, CodeTreeRuntimeError> {
        self.procedure_header_declarations(value, false)
    }

    pub fn procedure_header_returns(
        &self,
        value: CodeValue,
    ) -> Result<Vec<jai_codetree::CodeNodeHandle>, CodeTreeRuntimeError> {
        self.procedure_header_declarations(value, true)
    }

    fn procedure_header_declarations(
        &self,
        value: CodeValue,
        returns: bool,
    ) -> Result<Vec<jai_codetree::CodeNodeHandle>, CodeTreeRuntimeError> {
        let (view, handle) = self.node_projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::ProcedureHeader)
            .map_err(map_code_tree_error)?;
        let mut declarations = node
            .child_edges
            .iter()
            .filter_map(|edge| match edge.role {
                jai_codetree::CodeChildRole::ProcedureParameter(index) if !returns => {
                    Some((index, edge.node))
                },
                jai_codetree::CodeChildRole::ProcedureReturn(index) if returns => {
                    Some((index, edge.node))
                },
                _ => None,
            })
            .collect::<Vec<_>>();
        declarations.sort_by_key(|(index, _)| *index);
        Ok(declarations
            .into_iter()
            .map(|(_, child)| view.handle(child))
            .collect())
    }

    pub fn declaration_notes(
        &self,
        value: CodeValue,
    ) -> Result<Vec<Vec<u8>>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let node = view.node(handle.node).map_err(map_code_tree_error)?;
        if !matches!(
            node.kind,
            jai_codetree::CodeNodeKind::Declaration
                | jai_codetree::CodeNodeKind::CompoundDeclaration
        ) {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        node.child_edges
            .iter()
            .filter(|edge| matches!(edge.role, jai_codetree::CodeChildRole::DeclarationNote(_)))
            .map(|edge| {
                view.node(edge.node)
                    .map_err(map_code_tree_error)
                    .and_then(decoded_note)
            })
            .collect()
    }

    pub fn procedure_header_notes(
        &self,
        value: CodeValue,
    ) -> Result<Vec<Vec<u8>>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::ProcedureHeader)
            .map_err(map_code_tree_error)?;
        node.child_edges
            .iter()
            .filter(|edge| {
                matches!(
                    edge.role,
                    jai_codetree::CodeChildRole::ProcedureHeaderNote(_)
                )
            })
            .map(|edge| {
                view.node(edge.node)
                    .map_err(map_code_tree_error)
                    .and_then(decoded_note)
            })
            .collect()
    }

    pub fn procedure_header_body(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let header = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::ProcedureHeader)
            .map_err(map_code_tree_error)?;
        Ok(header
            .child(jai_codetree::CodeChildRole::ProcedureHeaderBody)
            .map(|child| self.stamp_node(value, view.handle(child))))
    }

    pub fn identifier_name(&self, value: CodeValue) -> Result<String, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let name = view
            .identifier_name(handle.node)
            .map_err(map_code_tree_error)?;
        if name.is_empty() {
            return Err(CodeTreeRuntimeError::InvalidValue);
        }
        Ok(name)
    }

    pub fn procedure_expression(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let (view, handle) = self.projection(value)?;
        let node = view
            .node_of_kind(handle.node, jai_codetree::CodeNodeKind::ProcedureCall)
            .map_err(map_code_tree_error)?;
        // A module parameter group is a public call record with arguments
        // but no procedure expression. Its path belongs to the directive.
        Ok(node
            .child(jai_codetree::CodeChildRole::CallProcedureExpression)
            .map(|child| self.stamp_node(value, view.handle(child))))
    }

    pub fn procedure_arguments(
        &self,
        value: CodeValue,
    ) -> Result<
        Vec<(
            jai_codetree::CodeNodeHandle,
            Option<jai_codetree::CodeNodeHandle>,
        )>,
        CodeTreeRuntimeError,
    > {
        let (view, handle) = self.node_projection(value)?;
        view.node_of_kind(handle.node, jai_codetree::CodeNodeKind::ProcedureCall)
            .map_err(map_code_tree_error)?;
        view.arguments(handle.node)
            .map_err(map_code_tree_error)
            .map(|arguments| {
                arguments
                    .into_iter()
                    .map(|argument| {
                        (
                            view.handle(argument.expression),
                            argument.name.map(|name| view.handle(name)),
                        )
                    })
                    .collect()
            })
    }

    pub fn resolved_procedure_expression(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::ProcedureCall)?;
        let Some(reference) = node
            .procedure_call
            .as_ref()
            .and_then(|call| call.resolved_procedure_expression)
        else {
            return Ok(None);
        };
        let resolved = self.referenced_node(value, reference)?;
        let Some(resolved) = resolved else {
            return Ok(None);
        };
        self.node_of_kind(resolved, jai_codetree::CodeNodeKind::ProcedureHeader)?;
        Ok(Some(resolved))
    }

    pub fn arguments_sorted(
        &self,
        value: CodeValue,
    ) -> Result<Vec<Option<CodeValue>>, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::ProcedureCall)?;
        node.procedure_call
            .as_ref()
            .map(|call| {
                call.arguments_sorted
                    .iter()
                    .copied()
                    .map(|reference| {
                        reference
                            .map_or(Ok(None), |reference| self.referenced_node(value, reference))
                    })
                    .collect()
            })
            .unwrap_or_else(|| Ok(Vec::new()))
    }

    pub fn macro_expansion_block(
        &self,
        value: CodeValue,
    ) -> Result<Option<CodeValue>, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::ProcedureCall)?;
        let Some(reference) = node
            .procedure_call
            .as_ref()
            .and_then(|call| call.macro_expansion_block)
        else {
            return Ok(None);
        };
        let block = self.referenced_node(value, reference)?;
        let Some(block) = block else {
            return Ok(None);
        };
        self.node_of_kind(block, jai_codetree::CodeNodeKind::Block)?;
        Ok(Some(block))
    }

    pub fn num_return_values_received(
        &self,
        value: CodeValue,
    ) -> Result<u64, CodeTreeRuntimeError> {
        let node = self.node_of_kind(value, jai_codetree::CodeNodeKind::ProcedureCall)?;
        Ok(node
            .procedure_call
            .as_ref()
            .map_or(0, |call| call.num_return_values_received))
    }

    pub fn return_arguments(
        &self,
        value: CodeValue,
    ) -> Result<
        Vec<(
            jai_codetree::CodeNodeHandle,
            Option<jai_codetree::CodeNodeHandle>,
        )>,
        CodeTreeRuntimeError,
    > {
        let (view, handle) = self.node_projection(value)?;
        view.node_of_kind(handle.node, jai_codetree::CodeNodeKind::Return)
            .map_err(map_code_tree_error)?;
        view.arguments(handle.node)
            .map_err(map_code_tree_error)
            .map(|arguments| {
                arguments
                    .into_iter()
                    .map(|argument| {
                        (
                            view.handle(argument.expression),
                            argument.name.map(|name| view.handle(name)),
                        )
                    })
                    .collect()
            })
    }

    pub fn argument_expression(&self, value: &Value) -> Result<Value, CodeTreeRuntimeError> {
        let Value::Aggregate(aggregate) = value else {
            return Err(CodeTreeRuntimeError::InvalidValue);
        };
        aggregate
            .fields
            .get(&AggregateKey::Member("expression".into()))
            .cloned()
            .ok_or(CodeTreeRuntimeError::InvalidValue)
    }

    pub fn argument_name(&self, value: &Value) -> Result<Value, CodeTreeRuntimeError> {
        let Value::Aggregate(aggregate) = value else {
            return Err(CodeTreeRuntimeError::InvalidValue);
        };
        Ok(aggregate
            .fields
            .get(&AggregateKey::Member("name".into()))
            .cloned()
            .unwrap_or(Value::Null))
    }
}
