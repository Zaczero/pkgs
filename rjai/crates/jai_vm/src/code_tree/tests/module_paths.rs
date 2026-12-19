//! Transfer retains syntax for future edits, not loader authority.

use jai_base::{FileId, UnitId};
use jai_codetree::{CodeNodeData, CodePresentation, CodeTree};

#[test]
fn load_string_syntax_survives_transfer_and_regeneration() {
    let source = b"#load,string; #load,string path(7); #load path(7);";
    let tree = crate::code_fixtures::source_file(UnitId(1118), FileId(1118), source, b"input.jai");
    let bytes = postcard::to_allocvec(&tree).unwrap();
    let mut transferred: CodeTree = postcard::from_bytes(&bytes).unwrap();
    transferred.validate().unwrap();
    for node in &mut transferred.nodes {
        if let CodeNodeData::DirectiveLoad {
            fully_pathed_filename,
            loaded_string,
            ..
        } = &node.metadata
        {
            assert!(fully_pathed_filename.is_empty() && loaded_string.is_empty());
            // No source gap is available to the synthesized rendering.
            node.presentation = CodePresentation::Synthesized;
        }
    }
    assert!(
        transferred
            .nodes
            .iter()
            .all(|n| transferred.authored_occurrence(n.id).is_none())
    );
    assert_eq!(transferred.render_bytes(transferred.root).unwrap(), source);
}
