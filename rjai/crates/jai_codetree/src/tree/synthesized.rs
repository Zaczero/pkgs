//! Canonical presentation of syntax with no reusable parsed occurrence slots.
//! String rendering and structured replay share this traversal; the latter
//! retains syntactic decisions independently of the rendered spelling.

use super::render::RenderingRole;
use super::*;
use crate::{
    CodeChildRole as Role, CodeDeclarationFlags, CodeDirectiveImportFlags, CodeEnumFlags,
    CodeForFlags, CodeIfFlags, CodeProcedureFlags, CodeStructFlags, CodeTypeInstantiationFlags,
};

fn constraint_spelling(constraint: crate::CodeTypeConstraint) -> &'static str {
    match constraint {
        crate::CodeTypeConstraint::Subtype | crate::CodeTypeConstraint::AnonymousStruct => " / ",
        crate::CodeTypeConstraint::Interface => " / interface ",
    }
}

struct Writer<'a, 'b, 'c, const UTF8: bool> {
    tree: &'a CodeTree,
    anchors: &'b mut RenderAnchors<'c>,
    offset: usize,
    text: Vec<u8>,
    overflow: bool,
}

impl<const UTF8: bool> Writer<'_, '_, '_, UTF8> {
    fn directive_path(&mut self, node: &CodeNode, name: &[u8]) -> Result<(), CodeTreeError> {
        if name.is_empty()
            && let Some(path) = node.child(Role::DirectivePathExpression(0))
        {
            self.push(" ");
            self.node(path)?;
        } else if !name.is_empty() || !node.has_omitted_module_path() {
            self.push(" ");
            self.quoted(name)?;
        }
        self.optional(node, Role::DirectiveModuleParameters, "")?;
        self.optional(node, Role::DirectiveProgramParameters, "")
    }

    fn formal_list(&mut self, block: &CodeNode) -> Result<(), CodeTreeError> {
        self.push("(");
        self.list(block, |role| matches!(role, Role::BlockMember(_)), ", ")?;
        self.push(")");
        Ok(())
    }

    fn formal_declaration(
        &mut self,
        node: &CodeNode,
        formal: &crate::CodeFormalSyntax,
    ) -> Result<(), CodeTreeError> {
        if formal.is_using {
            self.push("using ");
            if let Some(names) = &formal.using_only {
                self.push("only(");
                self.push(&names.join(", "));
                self.push(") ");
            }
        }
        self.push(match formal.binder {
            Some(crate::CodeFormalBinder::Polymorphic) => "$",
            Some(crate::CodeFormalBinder::CompileTime) => "$$",
            None => "",
        });
        let name = node.text.as_deref().unwrap_or_default();
        self.push(name);
        if let Some(ty) = node.child(Role::DeclarationType) {
            if !name.is_empty() {
                self.push(": ");
            }
            self.node(ty)?;
        }
        if let Some(constraint) = formal.constraint {
            self.push(constraint_spelling(constraint));
            self.child(node, Role::DeclarationConstraint)?;
        }
        if formal.must {
            self.push(" #must");
        }
        if let Some(default) = node.child(Role::DeclarationExpression) {
            self.push(if formal.inferred { " := " } else { " = " });
            self.node(default)?;
        }
        self.notes(node)
    }

    fn notes(&mut self, node: &CodeNode) -> Result<(), CodeTreeError> {
        for note in node.children_with(|role| {
            matches!(
                role,
                Role::DeclarationNote(_)
                    | Role::StructNote(_)
                    | Role::EnumNote(_)
                    | Role::ProcedureHeaderNote(_)
            )
        }) {
            self.push(" ");
            self.node(note)?;
        }
        Ok(())
    }

    fn push(&mut self, text: &str) {
        if self.offset + self.text.len() + text.len() > self.anchors.byte_limit {
            self.overflow = true;
        } else if !self.overflow {
            self.text.extend_from_slice(text.as_bytes());
        }
    }

    fn check_capacity(&self, additional: usize) -> Result<(), CodeTreeError> {
        if self.overflow || self.offset + self.text.len() + additional > self.anchors.byte_limit {
            return Err(CodeTreeError::RenderLimit {
                variable: RENDER_BYTES.variable,
            });
        }
        Ok(())
    }

    fn quoted(&mut self, bytes: &[u8]) -> Result<(), CodeTreeError> {
        self.check_capacity(bytes.len() + 2)?;
        self.push(&jai_parse::quote_string_literal(bytes));
        self.check_capacity(0)
    }

    fn node(&mut self, node: CodeNodeId) -> Result<(), CodeTreeError> {
        self.occurrence(node, RenderingRole::Syntax)
    }

    fn occurrence(&mut self, node: CodeNodeId, role: RenderingRole) -> Result<(), CodeTreeError> {
        self.check_capacity(0)?;
        self.text
            .extend_from_slice(&self.tree.render_occurrence_inner::<UTF8>(
                node,
                self.anchors,
                self.offset + self.text.len(),
                role,
            )?);
        Ok(())
    }

    fn child(&mut self, node: &CodeNode, role: Role) -> Result<(), CodeTreeError> {
        let child = node
            .child(role)
            .ok_or_else(|| CodeTreeError::InvalidChildRole {
                parent: node.id,
                kind: node.kind.clone(),
                role,
                location: node.source.location().cloned().map(Box::new),
            })?;
        self.occurrence(child, RenderingRole::for_child(role))
    }

    fn optional(&mut self, node: &CodeNode, role: Role, prefix: &str) -> Result<(), CodeTreeError> {
        if let Some(child) = node.child(role) {
            self.push(prefix);
            self.occurrence(child, RenderingRole::for_child(role))?;
        }
        Ok(())
    }

    fn list(
        &mut self,
        node: &CodeNode,
        accepts: impl Fn(Role) -> bool,
        separator: &str,
    ) -> Result<(), CodeTreeError> {
        let mut first = true;
        for edge in &node.child_edges {
            if !accepts(edge.role) {
                continue;
            }
            if !first {
                self.push(separator);
            }
            first = false;
            self.occurrence(edge.node, RenderingRole::for_child(edge.role))?;
        }
        Ok(())
    }

    fn arguments(&mut self, tree: &CodeTree, node: &CodeNode) -> Result<(), CodeTreeError> {
        for (index, argument) in tree.arguments(node.id)?.into_iter().enumerate() {
            if index != 0 {
                self.push(", ");
            }
            if let Some(name) = argument.name {
                self.node(name)?;
                self.push(" = ");
            }
            self.node(argument.expression)?;
        }
        Ok(())
    }

    fn comma_targets(
        &mut self,
        list: &CodeNode,
        inherited: Option<crate::CodeArgumentModifier>,
    ) -> Result<(), CodeTreeError> {
        let mut first = true;
        for edge in &list.child_edges {
            if !matches!(edge.role, Role::AggregateElement(_)) {
                continue;
            }
            if !first {
                self.push(", ");
            }
            first = false;
            self.node(edge.node)?;
            if Some(edge.modifier) == inherited
                || self.tree.node(edge.node)?.kind == CodeNodeKind::Declaration
            {
                continue;
            }
            // Explicit target modifiers retain their source suffixes.
            self.push(match edge.modifier {
                crate::CodeArgumentModifier::None => "",
                crate::CodeArgumentModifier::Declare => ":",
                crate::CodeArgumentModifier::Assign => "=",
            });
        }
        Ok(())
    }

    fn declaration_properties(
        &mut self,
        properties: &CodeNode,
        operator: Option<u32>,
    ) -> Result<(), CodeTreeError> {
        let constant = matches!(properties.metadata, crate::CodeNodeData::Declaration { flags, .. }
            if flags.contains(CodeDeclarationFlags::IS_CONSTANT));
        let initializer = |role| {
            matches!(
                role,
                Role::DeclarationExpression | Role::DeclarationValue(_)
            )
        };
        let ty = properties.child(Role::DeclarationType);
        if let Some(ty) = ty {
            self.push(": ");
            self.node(ty)?;
        }
        let explicit = operator.filter(|value| *value != 0);
        if let Some(operator) = explicit {
            let spelling = jai_parse::compiler_operator_type_spelling(operator).ok_or(
                CodeTreeError::InvalidOperatorType {
                    node: properties.id,
                    value: operator,
                },
            )?;
            self.push(" ");
            self.push(match (ty.is_some(), spelling.as_str()) {
                (true, ":=") => "=",
                (true, "::") => ":",
                _ => &spelling,
            });
            self.push(" ");
            self.list(properties, initializer, ", ")?;
        } else if constant {
            self.push(if ty.is_some() { " : " } else { " :: " });
            self.list(properties, initializer, ", ")?;
        } else if ty.is_some() {
            if properties.child(Role::DeclarationExpression).is_some() {
                self.push(" = ");
                self.list(properties, initializer, ", ")?;
            }
        } else {
            // A zero-initialized compound record with an initializer
            // and no type has the ordinary inferred-declaration operator.
            self.push(" := ");
            self.list(properties, initializer, ", ")?;
        }
        self.optional(properties, Role::DeclarationAlignment, " #align ")?;
        self.notes(properties)
    }
}

impl CodeTree {
    pub(super) fn render_synthesized_node<const UTF8: bool>(
        &self,
        id: CodeNodeId,
        anchors: &mut RenderAnchors<'_>,
        output_offset: usize,
        role: RenderingRole,
    ) -> Result<Vec<u8>, CodeTreeError> {
        use CodeNodeKind as Kind;
        let node = self.node(id)?;
        let mut out = Writer::<UTF8> {
            tree: self,
            anchors,
            offset: output_offset,
            text: Vec::new(),
            overflow: false,
        };
        let name = || {
            if let Some(text) = node.text.as_deref() {
                return Ok(text);
            }
            let (_, spelling) = self
                .declaration_binder(id)?
                .ok_or(CodeTreeError::InvalidNamedNode(id))?;
            std::str::from_utf8(spelling).map_err(|_| CodeTreeError::InvalidNamedNode(id))
        };
        match &node.kind {
            Kind::Ident | Kind::Type | Kind::Context | Kind::Note | Kind::Extension { .. } => {
                out.push(name()?);
            },
            Kind::Literal => match node
                .literal
                .as_ref()
                .ok_or(CodeTreeError::InvalidLiteral(id))?
            {
                CodeLiteralValue::Number { text, .. } | CodeLiteralValue::Other(text) => {
                    out.push(text)
                },
                CodeLiteralValue::String(bytes) => out.quoted(bytes)?,
                CodeLiteralValue::Character(bytes) => {
                    out.push("#char ");
                    out.quoted(bytes)?;
                },
                CodeLiteralValue::Null => out.push("null"),
                CodeLiteralValue::StructLiteral => {
                    out.optional(node, Role::StructLiteralTypeExpression, "")?;
                    out.push(".{");
                    out.list(
                        node,
                        |role| matches!(role, Role::StructLiteralArgument(_)),
                        ", ",
                    )?;
                    out.push("}");
                },
                CodeLiteralValue::ArrayLiteral => {
                    out.optional(node, Role::ArrayLiteralElementType, "")?;
                    out.push(".[");
                    out.list(
                        node,
                        |role| matches!(role, Role::ArrayLiteralMember(_)),
                        ", ",
                    )?;
                    out.push("]");
                },
            },
            Kind::BinaryOperator | Kind::Subscript => {
                let subscript = node.kind == Kind::Subscript;
                let left = Role::BinaryLeft;
                let right = Role::BinaryRight;
                let operator = node
                    .operator_type
                    .ok_or(CodeTreeError::MissingOperatorType(id))?;
                let spelling = jai_parse::compiler_operator_type_spelling(operator).ok_or(
                    CodeTreeError::InvalidOperatorType {
                        node: id,
                        value: operator,
                    },
                )?;
                if node.child(left).is_none() {
                    out.list(node, |role| matches!(role, Role::BinaryOperand(_)), ", ")?;
                } else if subscript && operator == jai_parse::COMPILER_OPERATOR_TYPE_ARRAY_SUBSCRIPT
                {
                    out.child(node, left)?;
                    out.push("[");
                    out.child(node, right)?;
                    out.push("]");
                } else {
                    out.push("(");
                    out.child(node, left)?;
                    if spelling != "." {
                        out.push(" ");
                    }
                    out.push(&spelling);
                    if spelling != "." {
                        out.push(" ");
                    }
                    out.child(node, right)?;
                    out.push(")");
                }
            },
            Kind::UnaryOperator => {
                let operator = node
                    .operator_type
                    .ok_or(CodeTreeError::MissingOperatorType(id))?;
                let spelling = jai_parse::compiler_operator_type_spelling(operator).ok_or(
                    CodeTreeError::InvalidOperatorType {
                        node: id,
                        value: operator,
                    },
                )?;
                if spelling == ".*" {
                    out.child(node, Role::UnarySubexpression)?;
                    out.push(".*");
                } else {
                    out.push(&spelling);
                    out.child(node, Role::UnarySubexpression)?;
                }
            },
            Kind::ProcedureCall => {
                out.optional(node, Role::CallProcedureExpression, "")?;
                out.push("(");
                out.arguments(self, node)?;
                out.push(")");
                out.optional(node, Role::CallExpansionBlock, " ")?;
            },
            Kind::Declaration => {
                if let crate::CodeNodeData::Declaration {
                    formal: Some(formal),
                    ..
                } = &node.metadata
                {
                    out.formal_declaration(node, formal)?;
                } else if matches!(role, RenderingRole::ProcedureFormal)
                    && node.text.as_deref() == Some("")
                    && node.child(Role::DeclarationType).is_some()
                {
                    // A copied Compiler declaration has no authored formal metadata.
                    // Its signature position and empty name spell a bare type.
                    out.formal_declaration(node, &crate::CodeFormalSyntax::default())?;
                } else {
                    if matches!(role, RenderingRole::Syntax | RenderingRole::ProcedureFormal) {
                        out.push(name()?);
                    }
                    out.declaration_properties(node, None)?;
                }
            },
            Kind::CompoundDeclaration => {
                let list = node
                    .child(Role::CompoundAssignment)
                    .ok_or(CodeTreeError::InvalidArgumentsNode(id))?;
                let list = self.node(list)?;
                if list.kind != Kind::Aggregate {
                    return Err(CodeTreeError::InvalidArgumentsNode(list.id));
                }
                let properties = node
                    .child(Role::CompoundProperties)
                    .ok_or(CodeTreeError::InvalidArgumentsNode(id))?;
                let properties = self.node(properties)?;
                if properties.kind != Kind::Declaration {
                    return Err(CodeTreeError::WrongNodeKind {
                        node: properties.id,
                        expected: Kind::Declaration,
                        actual: properties.kind.clone(),
                    });
                }
                let assignment = node
                    .operator_type
                    .and_then(jai_parse::compiler_operator_type_spelling)
                    .is_some_and(|operator| operator == "=");
                let inherited = if assignment && properties.child(Role::DeclarationType).is_none() {
                    crate::CodeArgumentModifier::Assign
                } else {
                    crate::CodeArgumentModifier::Declare
                };
                out.comma_targets(list, Some(inherited))?;
                out.declaration_properties(properties, node.operator_type)?;
                out.optional(node, Role::DeclarationAlignment, " #align ")?;
                out.notes(node)?;
            },
            Kind::Block if matches!(role, super::render::RenderingRole::StructArguments) => {
                out.formal_list(node)?
            },
            Kind::Block => {
                out.push("{ ");
                for edge in &node.child_edges {
                    out.node(edge.node)?;
                    if !out.text.ends_with(b";") && !out.text.ends_with(b"}") {
                        out.push(";");
                    }
                    out.push(" ");
                }
                out.push("}");
            },
            Kind::TypeInstantiation => {
                if node.is_varargs_type() && !matches!(role, RenderingRole::SpreadElement) {
                    out.push("..");
                }
                if let crate::CodeNodeData::TypeInstantiation {
                    flags, modifiers, ..
                } = &node.metadata
                    && flags.contains(CodeTypeInstantiationFlags::TYPE_DIRECTIVE)
                {
                    out.push("#type");
                    for modifier in modifiers {
                        out.push(",");
                        out.push(modifier);
                    }
                    out.push(" ");
                    out.child(node, Role::TypeDirectiveTarget)?;
                } else if let crate::CodeNodeData::TypeInstantiation {
                    poly: Some(poly), ..
                } = &node.metadata
                {
                    out.push(if poly.compile_time { "$$" } else { "$" });
                    out.child(node, Role::TypeValuedExpression)?;
                    if let Some(constraint) = poly.constraint {
                        out.push(constraint_spelling(constraint));
                        out.child(node, Role::TypeConstraint)?;
                    }
                } else if node.child(Role::TypePointerTo).is_some() {
                    out.push("*");
                    out.child(node, Role::TypePointerTo)?;
                } else if node.child(Role::TypeArrayElementType).is_some() {
                    out.push("[");
                    out.optional(node, Role::TypeArrayDimension, "")?;
                    if let crate::CodeNodeData::TypeInstantiation { flags, .. } = node.metadata
                        && flags.contains(CodeTypeInstantiationFlags::RESIZABLE)
                    {
                        out.push("..");
                    }
                    out.push("]");
                    out.child(node, Role::TypeArrayElementType)?;
                } else {
                    let value = node
                        .child(Role::TypeValuedExpression)
                        .ok_or(CodeTreeError::InvalidArgumentsNode(node.id))?;
                    if self.node(value)?.kind == Kind::Aggregate {
                        out.comma_targets(self.node(value)?, None)?;
                    } else {
                        out.occurrence(value, RenderingRole::TypeOperand)?;
                    }
                }
            },
            Kind::ProcedureHeader => {
                if let Some(name) = &node.text
                    && !name.is_empty()
                {
                    out.push(name);
                    out.push(" :: ");
                }
                out.push("(");
                out.list(
                    node,
                    |role| matches!(role, Role::ProcedureParameter(_)),
                    ", ",
                )?;
                out.push(")");
                let returns: Vec<_> = node
                    .children_with(|role| matches!(role, Role::ProcedureReturn(_)))
                    .collect();
                if !returns.is_empty() {
                    out.push(" -> ");
                    let first = self.node(returns[0])?;
                    let parenthesized =
                        matches!(&node.metadata, crate::CodeNodeData::ProcedureHeader {
                            detached: Some(_),
                            ..
                        }) || returns.len() > 1
                            || first.text.as_deref().is_some_and(|name| !name.is_empty())
                            || first.child(Role::DeclarationExpression).is_some()
                            || matches!(&first.metadata, crate::CodeNodeData::Declaration {
                                formal: Some(crate::CodeFormalSyntax { must: true, .. }),
                                ..
                            });
                    if parenthesized {
                        out.push("(");
                    }
                    out.list(node, |role| matches!(role, Role::ProcedureReturn(_)), ", ")?;
                    if parenthesized {
                        out.push(")");
                    }
                }
                if let crate::CodeNodeData::ProcedureHeader { abi, .. } = &node.metadata {
                    for modifier in abi {
                        out.push(modifier.spelling());
                    }
                }
                for modifier in node
                    .children_with(|role| matches!(role, Role::ProcedureHeaderModifyDirective(_)))
                {
                    out.push(" ");
                    out.node(modifier)?;
                }
                if let Some(body) = node.child(Role::ProcedureHeaderBody) {
                    if node.procedure_flags.contains(CodeProcedureFlags::QUICK) {
                        out.push(" =>");
                    }
                    out.push(" ");
                    out.node(self.procedure_body_spelling(node, body)?)?;
                }
                out.notes(node)?;
            },
            Kind::ProcedureBody => out.child(node, Role::ProcedureBodyBlock)?,
            Kind::Struct | Kind::Enum => {
                let binder = node.metadata.aggregate_binder();
                let operand = matches!(role, RenderingRole::TypeOperand);
                let name = node.text.as_deref().filter(|name| !name.is_empty());
                let aggregate_note = |role| matches!(role, Role::StructNote(_) | Role::EnumNote(_));
                let declaration_note = |role| {
                    aggregate_note(role)
                        && binder.map_or(!operand && name.is_some(), |binder| {
                            binder.declaration_note(role)
                        })
                };
                if !operand
                    && let Some(name) = name
                    && !matches!(binder, Some(crate::CodeAggregateBinder::Declaration(_)))
                {
                    out.push(name);
                    out.push(" :: ");
                }
                out.push(match node.metadata {
                    crate::CodeNodeData::Struct { flags, .. }
                        if flags.contains(CodeStructFlags::UNION) =>
                    {
                        "union "
                    },
                    crate::CodeNodeData::Struct {
                        interface: true, ..
                    } => "interface ",
                    crate::CodeNodeData::Enum { flags, .. }
                        if flags.contains(CodeEnumFlags::FLAGS) =>
                    {
                        "enum_flags "
                    },
                    _ if node.kind == Kind::Struct => "struct ",
                    _ => "enum ",
                });
                if let Some(arguments) = node.child(Role::StructArgumentsBlock) {
                    let arguments = self.node(arguments)?;
                    out.formal_list(arguments)?;
                    out.push(" ");
                }
                for note in
                    node.children_with(|role| aggregate_note(role) && !declaration_note(role))
                {
                    out.node(note)?;
                    out.push(" ");
                }
                if node.child(Role::EnumBackingType).is_some() {
                    out.child(node, Role::EnumBackingType)?;
                    out.push(" ");
                }
                for modifier in
                    node.children_with(|role| matches!(role, Role::StructModifyDirective(_)))
                {
                    out.node(modifier)?;
                    out.push(" ");
                }
                if node.kind == Kind::Struct && node.child(Role::StructDeclarationBlock).is_some() {
                    out.child(node, Role::StructDeclarationBlock)?;
                } else if node.kind == Kind::Enum && node.child(Role::EnumMemberBlock).is_some() {
                    out.child(node, Role::EnumMemberBlock)?;
                } else {
                    out.push("{ ");
                    out.list(
                        node,
                        |role| matches!(role, Role::StructMember(_) | Role::EnumMember(_)),
                        "; ",
                    )?;
                    out.push(" }");
                }
                if !operand {
                    for note in node.children_with(declaration_note) {
                        out.push(" ");
                        out.node(note)?;
                    }
                }
            },
            Kind::Return => {
                out.push("return ");
                out.arguments(self, node)?;
            },
            Kind::If | Kind::Case | Kind::While => {
                let (keyword, condition, body) = match node.kind {
                    Kind::If => {
                        let flags = match node.metadata {
                            crate::CodeNodeData::If { flags, .. } => flags,
                            _ => CodeIfFlags::default(),
                        };
                        let keyword = match (
                            flags.contains(CodeIfFlags::IS_STATIC),
                            flags.contains(CodeIfFlags::IS_IFX),
                        ) {
                            (false, false) => "if ",
                            (false, true) => "ifx ",
                            (true, false) => "#if ",
                            (true, true) => "#ifx ",
                        };
                        (keyword, Role::IfCondition, Role::IfThenBlock)
                    },
                    Kind::Case => ("case ", Role::CaseCondition, Role::CaseThenBlock),
                    _ => ("while ", Role::WhileCondition, Role::WhileBlock),
                };
                out.push(keyword);
                out.child(node, condition)?;
                out.push(" ");
                out.child(node, body)?;
                out.optional(node, Role::IfElseBlock, " else ")?;
            },
            Kind::For => {
                out.push("for ");
                if let crate::CodeNodeData::For {
                    flags,
                    v2,
                    macro_selector,
                    ..
                } = &node.metadata
                {
                    if *v2 {
                        out.push("#v2 ");
                    }
                    if let Some(selector) = macro_selector {
                        out.push(":");
                        out.push(selector);
                        out.push(" ");
                    }
                    if flags.contains(CodeForFlags::POINTER) {
                        out.push("* ");
                    }
                    if flags.contains(CodeForFlags::REVERSE) {
                        out.push("< ");
                    }
                }
                out.optional(node, Role::ForPointerCondition, "*=")?;
                if node.child(Role::ForPointerCondition).is_some() {
                    out.push(" ");
                }
                out.optional(node, Role::ForReverseCondition, "<=")?;
                if node.child(Role::ForReverseCondition).is_some() {
                    out.push(" ");
                }
                let mut first = true;
                for edge in &node.child_edges {
                    if !matches!(
                        edge.role,
                        Role::ForValueDeclaration | Role::ForIndexDeclaration
                    ) {
                        continue;
                    }
                    if !first {
                        out.push(", ");
                    }
                    let binding = self.node(edge.node)?;
                    out.push(
                        binding
                            .text
                            .as_deref()
                            .ok_or(CodeTreeError::InvalidNamedNode(binding.id))?,
                    );
                    first = false;
                }
                if !first {
                    out.push(": ");
                }
                out.child(node, Role::ForIterationLeft)?;
                out.optional(node, Role::ForIterationRight, "..")?;
                out.push(" ");
                out.child(node, Role::ForBlock)?;
            },
            Kind::Break | Kind::Continue | Kind::Remove => {
                out.push(match node.kind {
                    Kind::Break => "break",
                    Kind::Continue => "continue",
                    _ => "remove",
                });
                if let crate::CodeLoopControlTarget::Named(target) = self.loop_control_target(id)? {
                    out.push(" ");
                    out.node(target.id)?;
                }
            },
            Kind::Defer => {
                out.push("defer ");
                out.child(node, Role::DeferBlock)?;
            },
            Kind::Using => {
                out.push("using ");
                out.child(node, Role::UsingExpression)?;
            },
            Kind::Cast => {
                let (automatic, mode) = match node.metadata {
                    crate::CodeNodeData::Cast { automatic, mode } => (automatic, mode),
                    _ => (false, jai_parse::CastMode::Checked),
                };
                // A surrounding mask belongs to the parent, not to this
                // synthesized `xx` operand when the text is parsed again.
                out.push(if automatic { "(xx" } else { "cast" });
                let modifier = mode.modifier();
                if !modifier.is_empty() {
                    out.push(",");
                    out.push(modifier);
                }
                if automatic {
                    out.push(" ");
                } else {
                    out.push("(");
                    out.child(node, Role::CastTargetType)?;
                    out.push(") ");
                }
                out.child(node, Role::CastExpression)?;
                if automatic {
                    out.push(")");
                }
            },
            Kind::Aggregate => {
                out.push("(");
                out.comma_targets(node, None)?;
                out.push(")");
            },
            Kind::Extract => {
                out.child(node, Role::ExtractFrom)?;
                if let crate::CodeNodeData::Extract { index: Some(index) } = node.metadata {
                    out.push(&format!(".{index}"));
                }
            },
            Kind::ExpressionQuery | Kind::TypeQuery => {
                use crate::code_node_data_flags as tag;
                let crate::CodeNodeData::Query { kind } = node.metadata else {
                    return Err(CodeTreeError::InvalidQueryKind(node.id));
                };
                let (name, role) = match (&node.kind, kind) {
                    (Kind::ExpressionQuery, tag::EXPRESSION_QUERY_KIND_TYPE_OF) => {
                        ("type_of(", Role::ExpressionQueryOperand)
                    },
                    (Kind::ExpressionQuery, tag::EXPRESSION_QUERY_KIND_IS_CONSTANT) => {
                        ("is_constant(", Role::ExpressionQueryOperand)
                    },
                    (Kind::ExpressionQuery, tag::EXPRESSION_QUERY_KIND_CODE_OF) => {
                        ("code_of(", Role::ExpressionQueryOperand)
                    },
                    (Kind::TypeQuery, tag::TYPE_QUERY_KIND_SIZE_OF) => {
                        ("size_of(", Role::TypeQueryOperand)
                    },
                    (Kind::TypeQuery, tag::TYPE_QUERY_KIND_TYPE_INFO) => {
                        ("type_info(", Role::TypeQueryOperand)
                    },
                    (Kind::TypeQuery, tag::TYPE_QUERY_KIND_INITIALIZER_OF) => {
                        ("initializer_of(", Role::TypeQueryOperand)
                    },
                    _ => return Err(CodeTreeError::InvalidQueryKind(node.id)),
                };
                out.push(name);
                out.child(node, role)?;
                out.push(")");
            },
            Kind::Line => out.child(node, Role::LineExpression)?,
            Kind::PushContext => {
                let block = node.child(Role::PushContextBlock);
                out.push("push_context");
                if let Some(mode) = &node.text {
                    out.push(",");
                    out.push(mode);
                } else if block.is_none() {
                    out.push(",defer_pop");
                }
                out.optional(node, Role::PushContextValue, " ")?;
                if let Some(block) = block {
                    out.push(" ");
                    out.node(block)?;
                } else {
                    out.push(";");
                }
            },
            Kind::ResolvedOverload => out.child(node, Role::ResolvedOverloadResult)?,
            Kind::MakeVarargs => {
                out.list(
                    node,
                    |role| matches!(role, Role::MakeVarargsExpression(_)),
                    ", ",
                )?;
            },
            Kind::Directive(directive) => {
                out.push(
                    directive
                        .canonical_name()
                        .ok_or(CodeTreeError::InvalidNamedNode(id))?,
                );
                let path_name = match &node.metadata {
                    crate::CodeNodeData::DirectiveImport {
                        name,
                        flags,
                        import_type,
                    } => {
                        if flags.contains(CodeDirectiveImportFlags::UNSHARED) {
                            out.push(",unshared");
                        }
                        out.push(match import_type {
                            crate::CodeProvidedImportType::ShortName => "",
                            crate::CodeProvidedImportType::PathToFile => ",file",
                            crate::CodeProvidedImportType::PathToDirectory => ",dir",
                            crate::CodeProvidedImportType::FullText => ",string",
                        });
                        Some(name)
                    },
                    crate::CodeNodeData::DirectiveLoad {
                        short_name,
                        string_modifier,
                        ..
                    } => {
                        if *string_modifier {
                            out.push(",string");
                        }
                        Some(short_name)
                    },
                    crate::CodeNodeData::DirectiveLibrary { name, .. } => Some(name),
                    crate::CodeNodeData::DirectiveRun(syntax) => {
                        out.push(match syntax.mode() {
                            crate::CodeRunMode::Ordinary => "",
                            crate::CodeRunMode::Host => ",host",
                            crate::CodeRunMode::Stallable => ",stallable",
                            crate::CodeRunMode::HostStallable => ",host,stallable",
                        });
                        None
                    },
                    _ => None,
                };
                if let Some(name) = path_name {
                    out.directive_path(node, name)?;
                } else {
                    for edge in &node.child_edges {
                        out.push(" ");
                        out.node(edge.node)?;
                    }
                }
            },
            Kind::Assembly | Kind::Placeholder => out.push(name()?),
        }
        // A structural edit synthesizes the record, not its surrounding
        // block. Keep a statement's terminator without adding one to
        // expression or detached occurrences that never owned one.
        if (node.kind == Kind::CompoundDeclaration || node.metadata.directive_path_name().is_some())
            && let Some(source) = self.source_location(id)
            && let Some(bytes) = self.source_backing(id)
            && bytes
                .get(source.range.start as usize..source.range.end as usize)
                .is_some_and(|text| text.ends_with(b";"))
        {
            out.push(";");
        }
        out.check_capacity(0)?;
        Ok(out.text)
    }
}
