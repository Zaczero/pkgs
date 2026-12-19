//! Execute a named JIR test graph against its own certified stores. Resolve
//! calls by symbol, not signature: unrelated functions may share an ABI.

use std::rc::Rc;
use std::sync::Arc;

use jai_jir::{
    CertifiedJirProgram, DirectCallTarget, ExecutableGraph, ExecutableStage, JirRootKind,
};
use jai_semantic_model::{MetadataOwnerId, SemanticStoresImage};
use jai_vm::machine::{
    ExecutableInputProduct, ExecutionInputs, Fault, Machine, Outcome, RawReturn,
};

use super::*;

pub(super) fn program(
    stores: SemanticStoresImage,
    functions: &[(String, Function)],
    entry: &str,
    roots: jai_jir::FrozenSemanticRoots,
) -> Arc<CertifiedJirProgram> {
    program_for_target(TargetSpec::linux_x86_64(), stores, functions, entry, roots)
}

pub(super) fn program_for_target(
    target: TargetSpec,
    stores: SemanticStoresImage,
    functions: &[(String, Function)],
    entry: &str,
    roots: jai_jir::FrozenSemanticRoots,
) -> Arc<CertifiedJirProgram> {
    let universe = stores.universe_id();
    let keys = functions
        .iter()
        .enumerate()
        .map(|(i, (name, _))| {
            (
                name.as_str(),
                super::ir_module::test_body_key(universe, i as u32, ExecutableStage::Runtime),
            )
        })
        .collect::<BTreeMap<_, _>>();
    let mut graph = ExecutableGraph::builder();
    for (name, f) in functions {
        let key = &keys[name.as_str()];
        let mut f = f.clone();
        f.flags.runtime = true;
        for inst in &f.instructions {
            match &inst.kind {
                InstructionKind::Call {
                    callee: Callee::Direct { symbol, .. },
                    ..
                } => {
                    graph
                        .add_direct_call(
                            jai_jir::ExecutableInstructionSite::new(key.clone(), inst.id),
                            DirectCallTarget::Body(keys[symbol.as_str()].clone()),
                        )
                        .unwrap();
                },
                InstructionKind::FunctionRef { symbol, .. } => {
                    graph
                        .add_function_ref(
                            jai_jir::ExecutableInstructionSite::new(key.clone(), inst.id),
                            DirectCallTarget::Body(keys[symbol.as_str()].clone()),
                        )
                        .unwrap();
                },
                _ => {},
            }
        }
        graph.insert_function(key.clone(), f).unwrap();
    }
    let entry = keys[entry].clone();
    graph.add_root(entry.clone());
    let graph = graph.build().unwrap();
    let execution_owner = MetadataOwnerId(1);
    let image = jai_jir::FrozenSemanticImage::from_graph_with_roots(
        stores,
        target,
        execution_owner,
        [],
        [],
        roots,
        &graph,
    )
    .unwrap();
    Arc::new(
        CertifiedJirProgram::seal(
            graph,
            image,
            JirRootKind::Program { entry },
            jai_jir::JirCertificationIdentity {
                universe,
                target,
                execution_owner,
            },
            JirCapabilitySet::runtime_vm(),
            None,
        )
        .unwrap(),
    )
}

pub(super) fn run(
    machine: &mut Machine,
    program: Arc<CertifiedJirProgram>,
    key: &jai_jir::ExecutableBodyKey,
    args: &[ConstantValue],
    data: Option<&DataImage>,
) -> Result<RawReturn, Box<Fault>> {
    let product = ExecutableInputProduct::new(
        program.clone(),
        None,
        *program.image().target(),
        None,
        key.clone(),
        None,
    );
    if let Some(data) = data {
        machine.load_data_image(data, Some(&product))?;
    }
    let inputs: Rc<dyn ExecutionInputs> = Rc::new(product.clone());
    let args = machine.arguments(&product.image(), &inputs, key, args)?;
    match machine.run(
        inputs,
        key,
        &args,
        None,
        jai_base::RuntimeCheckMode::NONFATAL,
    )? {
        Outcome::Returned(result) => Ok(result),
        _ => panic!("VM did not return synchronously"),
    }
}
