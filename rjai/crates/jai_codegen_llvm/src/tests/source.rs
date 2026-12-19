//! Prepare authored test bodies through the production checker and JIR lowerer.

use super::*;

pub(super) struct SourceProgram(pub(super) std::sync::Arc<jai_jir::CertifiedJirProgram>);

impl SourceProgram {
    /// `roots` names the bodies that a synthesized no-context entry takes the
    /// address of. Leave empty when the fixture already declares its entry.
    pub(super) fn build(source: &[u8], roots: &[&str], target: jai_semantic_model::Target) -> Self {
        let root = jai_test_support::TestRoot::new("llvm-source");
        let path = root.join("fixture.jai");
        let mut bytes = source.to_vec();
        if !roots.is_empty() {
            bytes.extend_from_slice(b"\nmain :: () #no_context {\n");
            for (index, name) in roots.iter().enumerate() {
                writeln!(bytes, "root{index} := {name};").unwrap();
            }
            bytes.extend_from_slice(b"}\n");
        }
        std::fs::write(&path, bytes).unwrap();
        let config = Self::config(target);
        let plan = jai_session::build_native_program(&path, &config)
            .unwrap_or_else(|e| panic!("source fixture {}: {e:?}", path.display()));
        assert!(plan.checked.is_ok(), "{:?}", plan.checked.diagnostics());
        Self(std::sync::Arc::new(plan.certified))
    }

    pub(super) fn config(target: jai_semantic_model::Target) -> jai_session::SessionConfig {
        jai_session::SessionConfig {
            module_dirs: vec![
                std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules"),
            ],
            target,
            native_debug: true,
            stack_trace: false,
            ..Default::default()
        }
    }

    pub(super) fn key(&self, name: &str) -> &jai_jir::ExecutableBodyKey {
        let mut matches = self
            .0
            .graph()
            .functions()
            .filter(|(_, body)| body.debug_name.as_deref() == Some(name));
        let (key, _) = matches
            .next()
            .unwrap_or_else(|| panic!("fixture has no {name} body"));
        assert!(matches.next().is_none(), "ambiguous fixture body {name}");
        key
    }
    pub(super) fn body(&self, name: &str) -> &Function {
        self.0.graph().function(self.key(name)).unwrap()
    }
    pub(super) fn symbol(&self, name: &str) -> &str {
        &self.0.native_inputs().unwrap().emission_names()[self.key(name)]
    }
    pub(super) fn export(&self, name: &str) -> String {
        let key = self.key(name);
        self.0
            .native_inputs()
            .unwrap()
            .exports()
            .iter()
            .find(|e| &e.body == key)
            .expect("exported fixture body")
            .exported_symbol
            .clone()
    }
    pub(super) fn image(&self) -> &jai_jir::FrozenSemanticImage {
        self.0.image()
    }
}
