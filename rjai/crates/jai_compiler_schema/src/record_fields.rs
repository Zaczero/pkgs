//! Only immediate typed fields belong to a record, not declarations in
//! nested types or procedures. Preserve their order for generated layouts.
use jai_parse::{DeclForm, NodeId, NodeView as V, Parsed, TokenKind as K};

pub(crate) fn declared_fields(parsed: &Parsed<'_>) -> Vec<(String, Option<NodeId>)> {
    let tree = &parsed.tree;
    let Some(body) = tree.file_items().into_iter().flatten().find_map(|id| {
        let V::Declaration { declaration, .. } = tree.node(id) else {
            return None;
        };
        tree.list(declaration.values)
            .find_map(|value| match tree.node(value) {
                V::Aggregate {
                    keyword: K::Struct,
                    parts,
                } => Some(parts.body),
                _ => None,
            })
    }) else {
        return vec![];
    };
    let V::Block { items } = tree.node(body) else {
        return vec![];
    };
    let mut fields = Vec::new();
    for id in tree.list(items) {
        let id = match tree.node(id) {
            V::Using { target, .. } => target,
            _ => id,
        };
        let V::Declaration {
            form: DeclForm::Typed,
            declaration,
        } = tree.node(id)
        else {
            continue;
        };
        for (i, target) in tree.list(declaration.targets).enumerate() {
            let V::Name { token, .. } = tree.node(target) else {
                continue;
            };
            let ty = declaration.ty.and_then(|ty| match tree.node(ty) {
                V::TypeList { types } => tree.list(types).nth(i),
                _ => Some(ty),
            });
            if let Some(name) = parsed.lexed.identifier_text(token) {
                fields.push((name.into_owned(), ty));
            }
        }
    }
    fields
}
