//! Authored CodeTree fixtures for VM tests, without the legacy parser.

use jai_base::{FileId, TextRange, UnitId};
pub(crate) use jai_codetree::test_fixtures::{expression, procedure_header};
use jai_codetree::{CodeNodeId, CodeTree, CodeTreeStore};

pub(crate) fn source_file(unit: UnitId, file: FileId, source: &[u8], name: &[u8]) -> CodeTree {
    let parsed = std::sync::Arc::new(jai_parse::parse_full_owned(file, source.into()));
    jai_codetree::project_source_code(unit, &parsed, name)
        .expect("full-file CodeTree graph")
        .expect("test source is supported by flat projection")
}

pub(crate) fn quoted_tree(unit: UnitId, file: FileId, source: &[u8]) -> CodeTree {
    let mut tree = jai_codetree::test_fixtures::captured_code_in_scope(unit, file, source, 0);
    tree.capture_scope = None;
    tree
}

pub(crate) fn append_procedure_header(
    unit: UnitId,
    file: FileId,
    source: &[u8],
    note_ranges: &[TextRange],
    graph: &mut CodeTree,
) -> CodeNodeId {
    let mut header = procedure_header(unit, file, source, note_ranges);
    header.source_name.clone_from(&graph.source_name);
    let header = CodeTreeStore::new().publish(header).unwrap();
    jai_codetree::append_retained_procedure_header(graph, &header).unwrap()
}
