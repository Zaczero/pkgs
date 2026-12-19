//! Compiler-API records as a metaprogram receives them: every message kind
//! and the `Build_Options` a workspace reports, placed by the layouts the
//! Compiler module actually declares.
//!
//! Machine addresses are host addresses and differ from run to run, so a
//! placed record is compared as a rendering that follows its strings, arrays
//! and pointers: every field, zeros included, and never through a null data
//! pointer whatever its count claims.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::rc::Rc;

use jai_base::FileId;
use jai_comptime_protocol::{
    CompilerCompletionError, CompilerMessageData, CompilerMessageKind, CompilerMessageLocationData,
    CompilerMessagePayload, TypecheckedCodeEntryData, TypecheckedCodeTreeData,
    TypecheckedProcedureHeaderData, TypecheckedProcedureHeaderLocation,
};
use jai_engine::{BuildOptions, CpuTag, OperatingSystemTag};
use jai_jir::{DirectCallTarget, ExecutableBodyKey, Function, InstId};
use jai_semantic_model::{
    AggregateKind, AggregateStore, PrimitiveType, Type, TypeId, TypeInterner,
};

use super::decode::resolved;
use super::marshal::{Answer, record};
use super::{Fault, Global, Image, Machine, Program};

/// The Compiler module's records, found by name as the driver finds them.
pub(super) struct Records<'a> {
    types: &'a TypeInterner,
    aggregates: &'a AggregateStore,
    code: crate::CodeCells,
    workspaces: Option<Rc<RefCell<jai_engine::WorkspaceStore>>>,
    product: std::sync::Arc<super::ExecutableInputProduct>,
}

impl Program for Records<'_> {
    fn type_info(
        &self,
        ty: jai_semantic_model::TypeId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no Type_Info records (type {})",
            ty.0
        )))
    }
    fn published_type_info_image(
        &self,
        id: jai_semantic_model::TypeInfoId,
    ) -> Result<crate::machine::TypeInfoImage, crate::machine::Fault> {
        Err(crate::machine::Fault::new(format!(
            "this program makes no published Type_Info image for {id}"
        )))
    }
    fn serve_workspace(
        &self,
        request: crate::machine::WorkspaceRequest,
    ) -> Result<crate::machine::WorkspaceReply, crate::machine::Fault> {
        let _ = request;
        Err(crate::machine::Fault::new(
            "this program has no Compiler workspace service",
        ))
    }

    fn incarnation(&self) -> Option<jai_jir::JirProgramIncarnation> {
        self.product.incarnation()
    }
    fn service_product(&self) -> Option<std::sync::Arc<super::ExecutableInputProduct>> {
        Some(self.product.clone())
    }
    fn function(&self, _key: &ExecutableBodyKey) -> Option<&Function> {
        None
    }
    fn call_target(&self, _caller: &ExecutableBodyKey, _: InstId) -> Option<&DirectCallTarget> {
        None
    }
    fn function_ref_target(
        &self,
        _caller: &ExecutableBodyKey,
        _: InstId,
    ) -> Option<&DirectCallTarget> {
        None
    }
    fn global(&self, _key: jai_jir::GlobalKey) -> Option<Global> {
        None
    }
    fn record_type(&self, name: &str) -> Option<TypeId> {
        let definition = self.aggregates.find_named(AggregateKind::Struct, name)?;
        self.types.iter().find_map(|(id, ty)| {
            matches!(ty, Type::Aggregate { definition: candidate, arguments }
                if *candidate == definition && arguments.is_empty())
            .then_some(id)
        })
    }
    fn code_cells(&self) -> Option<crate::CodeCells> {
        Some(self.code.clone())
    }
    fn workspace_store(&self) -> Option<&RefCell<jai_engine::WorkspaceStore>> {
        self.workspaces.as_deref()
    }
}

pub(super) fn compiler_wait_program(source: &str) -> std::sync::Arc<jai_jir::CertifiedJirProgram> {
    let root = jai_test_support::TestRoot::new("compiler-placement");
    let entry = root.join("wait.jai");
    std::fs::write(&entry, source).unwrap();
    let config = jai_session::SessionConfig {
        module_dirs: vec![std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../modules")],
        ..Default::default()
    };
    jai_session::SessionRunner::open(&entry, &config)
        .unwrap()
        .compiler_wait_fixture()
        .unwrap()
}

/// Use the actual receiving executable's Compiler module, including types
/// the host may place even though the body never names a particular message.
pub(super) fn with_compiler_records(check: impl FnOnce(&Image<'_>, &Records<'_>) + Send) {
    jai_base::run_on_compiler_stack(|| {
        let program = compiler_wait_program(
            r#"#import "Compiler";
#run { options: Build_Options; compiler_wait_for_message(); }
"#,
        );
        let body = program.runnable().unwrap().entry().clone();
        let target = *program.image().target();
        let product = std::sync::Arc::new(super::ExecutableInputProduct::new(
            program, None, target, None, body, None,
        ));
        let image = product.image();
        let code_store = Rc::new(RefCell::new(jai_codetree::CodeTreeStore::new()));
        let owner = jai_semantic_model::MetadataOwnerId::from(code_store.borrow().owner());
        let code_stores = BTreeMap::from([(owner, code_store.clone())]);
        let records = Records {
            workspaces: None,
            product: product.clone(),
            types: image.types,
            aggregates: image.aggregates,
            code: crate::CodeCells {
                destination: Some(code_store),
                stores: Rc::new(code_stores),
            },
        };
        check(&image, &records);
    });
}

fn word(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().expect("a word"))
}

#[test]
fn source_target_authority_follows_issued_allocation_not_record_bytes() {
    with_compiler_records(|image, records| {
        let store = Rc::new(RefCell::new(jai_engine::WorkspaceStore::new()));
        let workspace = store.borrow_mut().create("message-target").unwrap();
        let (_, cursor) = store
            .borrow_mut()
            .begin_intercept_with_cursor(workspace, 0)
            .unwrap();
        let module = jai_base::ModuleRootFingerprint::from_instance(
            jai_base::UnitInstanceFingerprint([17; 32]),
        );
        store
            .borrow_mut()
            .report_import(
                workspace,
                "Original".into(),
                jai_comptime_protocol::CompilerModuleType::File,
                "/original/module.jai".into(),
                "original-instance".into(),
                Some(jai_base::WorkspaceSourceDestination::Module(module)),
            )
            .unwrap();
        let records = Records {
            types: records.types,
            aggregates: records.aggregates,
            code: records.code.clone(),
            workspaces: Some(Rc::clone(&store)),
            product: records.product.clone(),
        };
        let observation = store
            .borrow()
            .resolve_compiler_message_cursor(&cursor)
            .unwrap();
        let mut machine = Machine::new().unwrap();
        let pointer = machine
            .publish_compiler_message(image, &records, &cursor, &observation, |_, _| Ok(|| {}))
            .unwrap()
            .unwrap();
        let allocation = machine
            .creator_services
            .as_ref()
            .unwrap()
            .published_messages
            .borrow()
            .values()
            .find(|allocation| allocation.address() == pointer)
            .unwrap()
            .value();
        let representation = allocation.clone().into_representation();
        let identity = machine
            .build_string_target(&representation)
            .unwrap()
            .unwrap();
        let super::IssuedMessage::Stored(stored) = &identity else {
            panic!("expected a store-issued message");
        };
        assert_eq!(
            stored
                .source_destination(&store.borrow(), workspace)
                .unwrap(),
            jai_base::WorkspaceSourceDestination::Module(module)
        );

        let reply_pointer = machine
            .memory
            .storage_reference(pointer)
            .unwrap()
            .pointer_representation();
        assert_eq!(
            machine.build_string_target(&reply_pointer).unwrap(),
            Some(identity.clone())
        );
        let subview = allocation
            .reference
            .array_data(1, 1)
            .pointer_representation();
        assert!(machine.build_string_target(&subview).is_err());
        assert!(machine.memory.free(pointer).is_err());
        let native = Machine::from_world(
            std::sync::Arc::clone(&machine.world),
            Rc::new(super::local::Execution::new(machine.world.memory.clone())),
            std::sync::Arc::clone(machine.execution_policy()),
            None,
            None,
        );
        assert_eq!(
            native.build_string_target(&representation).unwrap(),
            Some(identity.clone())
        );
        let size = machine
            .size_of(image, records.record_type("Message_Import").unwrap())
            .unwrap();
        let bytes = machine
            .memory
            .domain()
            .read_reference(&allocation.reference, size)
            .unwrap();
        let copied = machine
            .with_reply_allocations(|machine| {
                let copied = machine.allocate_reply_storage(size, 16)?;
                machine
                    .memory
                    .domain()
                    .write_reference(&copied.reference, &bytes)?;
                Ok(copied.retain(machine))
            })
            .unwrap();
        assert!(
            machine
                .build_string_target(&copied.value().into_representation())
                .is_err()
        );
        let interior = allocation
            .reference
            .offset_bytes(8)
            .unwrap()
            .pointer_representation();
        assert!(machine.build_string_target(&interior).is_err());
        let plain = jai_memory::Representation::initialized(&pointer.to_le_bytes()).unwrap();
        assert!(machine.build_string_target(&plain).is_err());
        assert!(
            Machine::new()
                .unwrap()
                .build_string_target(&representation)
                .is_err()
        );

        machine
            .memory
            .domain()
            .write_reference(
                &allocation.reference,
                &jai_memory::Representation::zeroed(size as usize).unwrap(),
            )
            .unwrap();
        assert_eq!(
            machine.build_string_target(&representation).unwrap(),
            Some(identity)
        );
        let null = jai_memory::Representation::initialized(&[0; 8]).unwrap();
        assert_eq!(machine.build_string_target(&null).unwrap(), None);
    });
}

/// `bytes`, a value of `ty` in `machine`, followed through its pointers.
fn render(
    machine: &mut Machine,
    image: &Image<'_>,
    ty: TypeId,
    bytes: &[u8],
    out: &mut String,
) -> Result<(), Fault> {
    if let Some(Type::Pointer { pointee, .. }) = resolved(image, ty)
        && is_code_node(image, *pointee)
        && let Some(reference) = machine.code_view_reference(word(bytes, 0))?
    {
        let value = reference.value();
        write!(out, "{value:?}").unwrap();
        return Ok(());
    }
    match resolved(image, ty) {
        Some(Type::Primitive(PrimitiveType::String)) => {
            let (data, count) = machine.descriptor_fields(image, ty)?;
            let (data, count) = (word(bytes, data), word(bytes, count));
            if data == 0 {
                write!(out, "null#{count}").unwrap();
            } else {
                let mut text = vec![0; count as usize];
                machine.memory.read(data, &mut text)?;
                write!(out, "{:?}", String::from_utf8_lossy(&text)).unwrap();
            }
        },
        Some(&Type::ArrayView { element } | &Type::ResizableArray { element }) => {
            out.push('[');
            let mut data = 0;
            let mut count = 0;
            let fields = machine.named_fields(image, ty)?;
            for (index, (name, offset, _)) in fields.iter().enumerate() {
                let end = fields.get(index + 1).map_or(bytes.len(), |next| next.1);
                match name.as_str() {
                    "data" => data = word(bytes, *offset),
                    "count" => count = word(bytes, *offset),
                    // `allocated` and the allocator, which the layout does
                    // not type: their bytes.
                    _ => {
                        write!(out, "{name}: ").unwrap();
                        for byte in &bytes[*offset..end] {
                            write!(out, "{byte:02x}").unwrap();
                        }
                        out.push_str("; ");
                    },
                }
            }
            write!(out, "count: {count}").unwrap();
            if data == 0 {
                out.push_str("; data: null");
            } else {
                let stride = machine.size_of(image, element)?;
                for index in 0..count {
                    let mut item = vec![0; stride as usize];
                    machine.memory.read(data + index * stride, &mut item)?;
                    out.push_str("; ");
                    render(machine, image, element, &item, out)?;
                }
            }
            out.push(']');
        },
        Some(&Type::Pointer { pointee, .. }) => match word(bytes, 0) {
            0 => out.push_str("null"),
            address => {
                let size = machine.size_of(image, pointee)?;
                let mut target = vec![0; size as usize];
                machine.memory.read(address, &mut target)?;
                out.push('&');
                render(machine, image, pointee, &target, out)?;
            },
        },
        Some(Type::Aggregate { definition, .. })
            if image.aggregates.get(*definition).is_some_and(|definition| {
                matches!(
                    definition.key.kind,
                    AggregateKind::Struct | AggregateKind::Union
                )
            }) =>
        {
            out.push('{');
            for (index, (name, offset, field)) in
                machine.named_fields(image, ty)?.into_iter().enumerate()
            {
                if index > 0 {
                    out.push_str(", ");
                }
                let field = field.expect("a typed record field");
                let size = machine.size_of(image, field)? as usize;
                write!(out, "{name}: ").unwrap();
                render(machine, image, field, &bytes[offset..offset + size], out)?;
            }
            out.push('}');
        },
        _ => {
            for byte in bytes {
                write!(out, "{byte:02x}").unwrap();
            }
        },
    }
    Ok(())
}

fn is_code_node(image: &Image<'_>, ty: TypeId) -> bool {
    match image.types.get(ty) {
        Some(Type::Primitive(PrimitiveType::CodeNode)) => true,
        Some(Type::Distinct { underlying, .. }) => is_code_node(image, *underlying),
        Some(Type::Aggregate { definition, .. }) => {
            image.aggregates.get(*definition).is_some_and(|definition| {
                definition.code_node_base || definition.code_node_kind.is_some()
            })
        },
        _ => false,
    }
}

fn location(filename: &[u8]) -> TypecheckedProcedureHeaderLocation {
    TypecheckedProcedureHeaderLocation {
        fully_pathed_filename: filename.to_vec(),
        l0: 11,
        c0: 12,
        l1: 13,
        c1: 14,
    }
}

fn entry(name: &[u8]) -> TypecheckedCodeEntryData {
    TypecheckedCodeEntryData {
        name: name.to_vec(),
        type_info_id: None,
        location: Some(location(b"/entry.jai")),
        notes: vec![b"@note".to_vec()],
        code_root: None,
    }
}

/// A message of `kind` with distinct values for the fields it delivers.
fn message(kind: CompilerMessageKind) -> CompilerMessageData {
    let texts = |names: &[&str]| names.iter().map(|name| name.as_bytes().to_vec()).collect();
    let header_source = b"header :: (a: s32, b: s32) {} @Test";
    let (procedure_headers, code_tree, all) = if kind == CompilerMessageKind::Typechecked {
        let unit = jai_base::UnitId(94_101);
        let file = FileId(94_102);
        let source_name = b"/header.jai";
        let mut graph =
            jai_codetree::procedure_header_graph(unit, file, header_source, Some(source_name));
        let root = crate::code_fixtures::append_procedure_header(
            unit,
            file,
            header_source,
            &[jai_base::TextRange::new(
                header_source.len() - 5,
                header_source.len(),
            )],
            &mut graph,
        );
        graph.nodes[graph.root.0 as usize]
            .child_edges
            .push(jai_codetree::CodeNodeChild {
                modifier: Default::default(),
                role: jai_codetree::CodeChildRole::BlockMember(0),
                node: root,
            });
        graph.nodes[root.0 as usize].procedure_flags = jai_codetree::CodeProcedureFlags::TYPE_ONLY;
        graph.nodes[root.0 as usize].procedure_argument_count = 2;
        let all = graph
            .preorder()
            .unwrap()
            .into_iter()
            .map(|handle| handle.node.0)
            .collect();
        (
            vec![TypecheckedProcedureHeaderData {
                name: b"header".to_vec(),
                procedure_flags: 1,
                type_info_id: None,
                location: Some(TypecheckedProcedureHeaderLocation {
                    fully_pathed_filename: source_name.to_vec(),
                    l0: 1,
                    c0: 1,
                    l1: 1,
                    c1: header_source.len() as i64,
                }),
                argument_count: 2,
                notes: vec![b"@Test".to_vec()],
                code_root: Some(root.0),
                foreign_library: b"libc".to_vec(),
                foreign_symbol: b"explicit_symbol".to_vec(),
            }],
            Some({
                let pin = jai_codetree::CodeTreeStore::new().publish(graph).unwrap();
                let graph = jai_codetree::CodeGraphImage::close(pin, |_, _| None).unwrap();
                TypecheckedCodeTreeData::from_graph(&graph).unwrap()
            }),
            all,
        )
    } else {
        (
            vec![TypecheckedProcedureHeaderData {
                name: b"header".to_vec(),
                procedure_flags: 1,
                type_info_id: None,
                location: Some(location(b"/header.jai")),
                argument_count: 2,
                notes: vec![b"@Test".to_vec()],
                code_root: None,
                foreign_library: Vec::new(),
                foreign_symbol: Vec::new(),
            }],
            None,
            Vec::new(),
        )
    };
    let mut data = CompilerMessageData {
        kind,
        phase: 2,
        workspace: 40 + kind.abi_value(),
        sequence: 77,
        text: format!("text-{}", kind.abi_value()).into_bytes(),
        location: Some(CompilerMessageLocationData {
            fully_pathed_filename: b"/located.jai".to_vec(),
            line_number: 31,
            character_number: 12,
        }),
        payload: CompilerMessagePayload {
            module_name: b"module-name".to_vec(),
            module_type: Some(jai_comptime_protocol::CompilerModuleType::File),
            enclosing_import: None,
            from_a_string: kind == CompilerMessageKind::File,
            fully_pathed_filename: b"/payload.jai".to_vec(),
            source_identity: b"source-identity".to_vec(),
            resolved_identity: b"resolved-identity".to_vec(),
            requested_name: b"requested-name".to_vec(),
            diagnostic_code: b"E_DIAGNOSTIC".to_vec(),
            declarations: vec![entry(b"declared")],
            all,
            procedure_headers,
            code_tree,
            procedure_bodies: vec![entry(b"body-a"), entry(b"body-b")],
            structs: vec![entry(b"Struct")],
            executable_name: b"executable".to_vec(),
            executable_write_failed: true,
            linker_exit_code: Some(-3),
            compiler_generated_object_files: texts(&["a.o", "b.o"]),
            support_object_files: texts(&["support.o"]),
            system_libraries: texts(&["libm.so"]),
            user_libraries: Vec::new(),
            error_code: Some(CompilerCompletionError::CompilationFailed),
        },
    };
    if kind == CompilerMessageKind::File {
        let mut parent = message(CompilerMessageKind::Import);
        parent.workspace = data.workspace;
        parent.sequence = 76;
        data.payload.enclosing_import = Some(Box::new(parent));
    }
    data
}

fn message_cases() -> Vec<(&'static str, &'static str, CompilerMessageData)> {
    let mut cases = vec![
        (
            "import",
            "Message_Import",
            message(CompilerMessageKind::Import),
        ),
        ("file", "Message_File", message(CompilerMessageKind::File)),
        (
            "failed_import",
            "Message_Failed_Import",
            message(CompilerMessageKind::FailedImport),
        ),
        (
            "typechecked",
            "Message_Typechecked",
            message(CompilerMessageKind::Typechecked),
        ),
        (
            "phase",
            "Message_Phase",
            message(CompilerMessageKind::Phase),
        ),
        (
            "debug_dump",
            "Message_Debug_Dump",
            message(CompilerMessageKind::DebugDump),
        ),
        ("error", "Message", message(CompilerMessageKind::Error)),
        (
            "complete",
            "Message_Complete",
            message(CompilerMessageKind::Complete),
        ),
    ];
    let mut unlocated = message(CompilerMessageKind::FailedImport);
    unlocated.location = None;
    cases.push((
        "failed_import_unlocated",
        "Message_Failed_Import",
        unlocated,
    ));
    let mut unlinked = message(CompilerMessageKind::Phase);
    unlinked.payload.linker_exit_code = None;
    cases.push(("phase_unlinked", "Message_Phase", unlinked));
    let mut succeeded = message(CompilerMessageKind::Complete);
    succeeded.payload.error_code = Some(CompilerCompletionError::None);
    cases.push(("complete_succeeded", "Message_Complete", succeeded));
    let mut unreported = message(CompilerMessageKind::Complete);
    unreported.payload.error_code = None;
    cases.push(("complete_unreported", "Message_Complete", unreported));
    cases
}

fn configured_options() -> BuildOptions {
    let mut options = BuildOptions {
        output_executable_name: b"configured".to_vec(),
        entry_point_name: "start".into(),
        import_path: vec![b"/modules".to_vec(), b"/more".to_vec()],
        additional_linker_arguments: vec!["-lz".into()],
        temporary_storage_size: 4096,
        do_output: true,
        ..BuildOptions::default()
    };
    options.commonly_propagated.os_target = OperatingSystemTag::MACOS;
    options.commonly_propagated.cpu_target = CpuTag::ARM64;
    options.commonly_propagated.machine_options[..6].copy_from_slice(b"-mfast");
    options.commonly_propagated.array_bounds_check = jai_engine::ArrayBoundsCheck::OFF;
    options.commonly_propagated.optimization_level = 2;
    options.commonly_propagated.maximum_polymorph_depth = 9;
    options
        .commonly_propagated
        .llvm_options
        .target_system_triple = "aarch64-apple-darwin".into();
    options.commonly_propagated.llvm_options.output_llvm_ir = true;
    options
}

fn rendered(machine: &mut Machine, image: &Image<'_>, ty: TypeId, bytes: &[u8]) -> String {
    let mut out = String::new();
    render(machine, image, ty, bytes, &mut out).expect("a renderable record");
    out
}

fn expected_message(
    schema: &jai_compiler_schema::Schema,
    name: &str,
    data: &CompilerMessageData,
) -> String {
    let record = schema
        .records
        .iter()
        .find(|record| record.name == name)
        .unwrap();
    let text = |value: &[u8]| format!("{:?}", String::from_utf8_lossy(value));
    let number = |value: i64| {
        value
            .to_le_bytes()
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>()
    };
    let list = |values: &[Vec<u8>]| {
        if values.is_empty() {
            "[count: 0; data: null]".to_owned()
        } else {
            format!(
                "[count: {}; {}]",
                values.len(),
                values
                    .iter()
                    .map(|v| text(v))
                    .collect::<Vec<_>>()
                    .join("; ")
            )
        }
    };
    let fields = record
        .fields
        .iter()
        .map(|field| {
            let value = match field.name.as_str() {
                "m" => expected_message(schema, "Message", data),
                "kind" => format!("{:02x}", data.kind.abi_value()),
                "workspace" => number(data.workspace),
                "module_type" => format!("{:02x}", data.payload.module_type.unwrap().abi_value()),
                "module_name" => text(&data.payload.module_name),
                "fully_pathed_filename" => text(&data.payload.fully_pathed_filename),
                "enclosing_import" => data.payload.enclosing_import.as_ref().map_or_else(
                    || "null".to_owned(),
                    |parent| format!("&{}", expected_message(schema, "Message_Import", parent)),
                ),
                "from_a_string" => format!("{:02x}", u8::from(data.payload.from_a_string)),
                "target_module_name" => text(&data.payload.requested_name),
                "diagnostic_code" => text(&data.payload.diagnostic_code),
                "location" => data.location.as_ref().map_or_else(
                    || "null".to_owned(),
                    |location| {
                        format!(
                            "&{{fully_pathed_filename: {}, line_number: {}, character_number: {}}}",
                            text(&location.fully_pathed_filename),
                            number(location.line_number),
                            number(location.character_number)
                        )
                    },
                ),
                "phase" => data
                    .phase
                    .to_le_bytes()
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect(),
                "executable_name" => text(&data.payload.executable_name),
                "executable_write_failed" => {
                    format!("{:02x}", u8::from(data.payload.executable_write_failed))
                },
                "linker_exit_code" => number(data.payload.linker_exit_code.unwrap_or(0).into()),
                "compiler_generated_object_files" => {
                    list(&data.payload.compiler_generated_object_files)
                },
                "support_object_files" => list(&data.payload.support_object_files),
                "system_libraries" => list(&data.payload.system_libraries),
                "user_libraries" => list(&data.payload.user_libraries),
                "dump_text" => text(&data.text),
                "error_code" => number(i64::from(matches!(
                    data.payload.error_code,
                    Some(CompilerCompletionError::CompilationFailed)
                ))),
                other => panic!("no expected value for {name}.{other}"),
            };
            format!("{}: {value}", field.name)
        })
        .collect::<Vec<_>>();
    format!("{{{}}}", fields.join(", "))
}

fn field(
    machine: &mut Machine,
    image: &Image<'_>,
    ty: TypeId,
    bytes: &[u8],
    name: &str,
) -> (TypeId, Vec<u8>) {
    let (_, offset, field_ty) = machine
        .named_fields(image, ty)
        .expect("record layout")
        .into_iter()
        .find(|(field, ..)| field == name)
        .unwrap_or_else(|| panic!("type {} has no `{name}` field", ty.0));
    let field_ty = field_ty.expect("typed record field");
    let size = machine.size_of(image, field_ty).expect("field layout") as usize;
    (field_ty, bytes[offset..offset + size].to_vec())
}

fn array_elements(
    machine: &mut Machine,
    image: &Image<'_>,
    ty: TypeId,
    bytes: &[u8],
) -> (TypeId, Vec<Vec<u8>>) {
    let element = match resolved(image, ty) {
        Some(Type::ArrayView { element } | Type::ResizableArray { element }) => *element,
        other => panic!("expected an array, got {other:?}"),
    };
    let stride = machine.size_of(image, element).expect("array stride") as usize;
    let (data_offset, count_offset) = machine
        .descriptor_fields(image, ty)
        .expect("array descriptor");
    let data = word(bytes, data_offset);
    let count = word(bytes, count_offset) as usize;
    let mut values = Vec::with_capacity(count);
    for index in 0..count {
        let mut value = vec![0; stride];
        machine
            .memory
            .read(data + (index * stride) as u64, &mut value)
            .expect("array element");
        values.push(value);
    }
    (element, values)
}

fn pointee(image: &Image<'_>, pointer: TypeId) -> TypeId {
    match resolved(image, pointer) {
        Some(Type::Pointer { pointee, .. }) => *pointee,
        other => panic!("expected a pointer, got {other:?}"),
    }
}

fn assert_typechecked_message(
    machine: &mut Machine,
    image: &Image<'_>,
    records: &Records<'_>,
    message_type: TypeId,
    bytes: &[u8],
) {
    let (all_ty, all) = field(machine, image, message_type, bytes, "all");
    let (all_entry_type, all) = array_elements(machine, image, all_ty, &all);
    assert!(!all.is_empty(), "TYPECHECKED all exposes the source graph");
    let (root_ty, root_expression) = field(machine, image, all_entry_type, &all[0], "expression");
    assert_eq!(
        Some(pointee(image, root_ty)),
        records.record_type("Code_Node")
    );
    let root_value = machine
        .code_view_reference(word(&root_expression, 0))
        .expect("live source Code_Node allocation")
        .expect("issued source Code_Node provenance")
        .value();
    let (root_kind, direct_children) = records
        .code
        .query(root_value, |runtime| {
            Ok((
                runtime.node(root_value)?.kind.clone(),
                runtime.children(root_value)?.len(),
            ))
        })
        .expect("source CodeTree root");
    assert_eq!(root_kind, jai_codetree::CodeNodeKind::Block);
    let (subexpressions_type, subexpressions) =
        field(machine, image, all_entry_type, &all[0], "subexpressions");
    let (_, subexpressions) = array_elements(machine, image, subexpressions_type, &subexpressions);
    assert_eq!(subexpressions.len(), direct_children);

    let (declarations_ty, declarations) =
        field(machine, image, message_type, bytes, "declarations");
    let (declaration_type, declarations) =
        array_elements(machine, image, declarations_ty, &declarations);
    assert_eq!(declarations.len(), 1);
    let (declaration_expression_type, declaration_expression) = field(
        machine,
        image,
        declaration_type,
        &declarations[0],
        "expression",
    );
    let record = pointee(image, declaration_expression_type);
    assert_eq!(Some(record), records.record_type("Code_Declaration"));
    let mut bytes_decl = vec![0; machine.size_of(image, record).unwrap() as usize];
    machine
        .memory
        .read(word(&declaration_expression, 0), &mut bytes_decl)
        .expect("Code_Declaration");
    let (name_ty, name) = field(machine, image, record, &bytes_decl, "name");
    assert_eq!(
        machine.decode_text(image, name_ty, &name).unwrap(),
        b"declared"
    );
    let (code_node_type, code_node) = field(machine, image, record, &bytes_decl, "node");
    let (location_type, location) = field(machine, image, code_node_type, &code_node, "location");
    for (name, expected) in [("l0", 11), ("c0", 12), ("l1", 13), ("c1", 14)] {
        let (ty, bytes) = field(machine, image, location_type, &location, name);
        assert_eq!(machine.decode_int(image, ty, &bytes).unwrap(), expected);
    }
    let (kind_type, kind) = field(machine, image, code_node_type, &code_node, "kind");
    assert_eq!(machine.decode_int(image, kind_type, &kind).unwrap(), 25);
    let (enclosing_load_type, enclosing_load) =
        field(machine, image, location_type, &location, "enclosing_load");
    assert!(matches!(
        resolved(image, enclosing_load_type),
        Some(Type::Pointer { .. })
    ));
    assert_eq!(word(&enclosing_load, 0), 0);
    let (serial_type, serial) = field(machine, image, code_node_type, &code_node, "serial");
    assert_eq!(machine.decode_int(image, serial_type, &serial).unwrap(), 0);

    let (headers_ty, headers) = field(machine, image, message_type, bytes, "procedure_headers");
    let (header_type, headers) = array_elements(machine, image, headers_ty, &headers);
    assert_eq!(headers.len(), 1);
    let (_, header_expression) = field(machine, image, header_type, &headers[0], "expression");
    let header_value = machine
        .code_view_reference(word(&header_expression, 0))
        .expect("live procedure header allocation")
        .expect("issued procedure header provenance")
        .value();
    let header = records
        .code
        .query(header_value, |runtime| {
            let node = runtime.node(header_value)?;
            Ok((
                node.kind.clone(),
                node.text.clone(),
                node.procedure_flags,
                runtime.source_filename(header_value, None)?,
                node.child_edges.len(),
            ))
        })
        .expect("procedure header CodeTree");
    assert_eq!(header.0, jai_codetree::CodeNodeKind::ProcedureHeader);
    assert_eq!(header.1.as_deref(), Some("header"));
    assert_eq!(header.2, jai_codetree::CodeProcedureFlags::TYPE_ONLY);
    assert_eq!(header.3, b"/header.jai");
    assert_eq!(header.4, 3);
    let (foreign_library_type, foreign_library) =
        field(machine, image, header_type, &headers[0], "foreign_library");
    let (foreign_symbol_type, foreign_symbol) =
        field(machine, image, header_type, &headers[0], "foreign_symbol");
    assert_eq!(
        machine
            .decode_text(image, foreign_library_type, &foreign_library)
            .unwrap(),
        b"libc"
    );
    assert_eq!(
        machine
            .decode_text(image, foreign_symbol_type, &foreign_symbol)
            .unwrap(),
        b"explicit_symbol"
    );

    let (bodies_ty, bodies) = field(machine, image, message_type, bytes, "procedure_bodies");
    let (body_type, bodies) = array_elements(machine, image, bodies_ty, &bodies);
    assert_eq!(bodies.len(), 2);
    for body in bodies {
        let (expression_type, body_expression) =
            field(machine, image, body_type, &body, "expression");
        let address = word(&body_expression, 0);
        assert!(address > 0, "procedure body expression is missing");
        let procedure_type = pointee(image, expression_type);
        let size = machine
            .size_of(image, procedure_type)
            .expect("Code_Procedure layout") as usize;
        let mut procedure = vec![0; size];
        machine
            .memory
            .read(address, &mut procedure)
            .expect("Code_Procedure");
        let (_, header) = field(machine, image, procedure_type, &procedure, "header");
        assert_eq!(word(&header, 0), 0);
    }

    let (structs_ty, structs) = field(machine, image, message_type, bytes, "structs");
    let (struct_type, structs) = array_elements(machine, image, structs_ty, &structs);
    assert_eq!(structs.len(), 1);
    let (struct_expression_type, struct_expression) =
        field(machine, image, struct_type, &structs[0], "expression");
    let struct_address = word(&struct_expression, 0);
    let struct_record_type = pointee(image, struct_expression_type);
    let size = machine
        .size_of(image, struct_record_type)
        .expect("Code_Struct layout") as usize;
    let mut struct_record = vec![0; size];
    machine
        .memory
        .read(struct_address, &mut struct_record)
        .expect("Code_Struct");
    let (name_type, name) = field(machine, image, struct_record_type, &struct_record, "name");
    assert_eq!(
        machine.decode_text(image, name_type, &name).unwrap(),
        b"Struct"
    );
    let (notes_type, notes) = field(machine, image, struct_record_type, &struct_record, "notes");
    let (note_type, notes) = array_elements(machine, image, notes_type, &notes);
    assert_eq!(notes.len(), 1);
    let (text_type, note_text) = field(machine, image, note_type, &notes[0], "text");
    assert_eq!(
        machine.decode_text(image, text_type, &note_text).unwrap(),
        b"note"
    );
}

/// Follow the promoted integer word through its physical owner.
pub(super) fn literal_word_offset(
    machine: &mut Machine,
    image: &Image<'_>,
    literal: TypeId,
) -> u64 {
    let mut field = |ty, name: &str| {
        machine
            .named_fields(image, ty)
            .unwrap()
            .into_iter()
            .find(|(candidate, ..)| candidate == name)
            .unwrap()
    };
    let (_, values_offset, values) = field(literal, "values");
    let (_, offset, _) = field(values.unwrap(), "_s64");
    (values_offset + offset) as u64
}

#[test]
fn code_node_views_alias_memory_without_mutating_or_retaining_source_stores() {
    with_compiler_records(|image, records| {
        let source = b"7";
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store
            .publish(crate::code_fixtures::expression(
                jai_base::UnitId(94_101),
                FileId(94_101),
                source,
            ))
            .unwrap();
        let value = crate::CodeValue::Code(crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        });
        let graph = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
        let reference = super::OwnedCodeReference::from_pin(
            crate::PinnedCodeValue::from_graph(value, graph).unwrap(),
            Some("view_literal.jai"),
        );
        drop(store);

        let mut machine = Machine::new().unwrap();
        let first = machine
            .code_node_view(image, records, reference.clone())
            .unwrap();
        let again = machine
            .code_node_view(image, records, reference.clone())
            .unwrap();
        assert!(std::sync::Arc::ptr_eq(&first, &again));
        assert_eq!(machine.code_values().views.len(), 1, "one revision view");
        assert_eq!(first.nodes.len(), 1, "one record, not a field temporary");
        let literal = records.record_type("Code_Literal").unwrap();
        let offset = literal_word_offset(&mut machine, image, literal);
        let root = &first.nodes[pin.root.0 as usize];
        let field = root.offset_bytes(offset as i128).unwrap();
        let replacement = jai_memory::Representation::initialized(&14_i64.to_le_bytes()).unwrap();
        machine
            .memory
            .domain()
            .write_reference(&field, &replacement)
            .unwrap();
        let observed = machine
            .memory
            .domain()
            .read_reference(
                &again.nodes[pin.root.0 as usize]
                    .offset_bytes(offset as i128)
                    .unwrap(),
                8,
            )
            .unwrap();
        assert_eq!(
            observed.initialized_bytes(0..8).unwrap(),
            &14_i64.to_le_bytes()
        );
        assert_eq!(
            crate::CodeTreeRuntime::from_graph(reference.captured().graph())
                .literal_s64(value)
                .unwrap(),
            7,
            "the Code snapshot remains immutable"
        );
        let issued = machine
            .code_view_reference(root.address())
            .unwrap()
            .unwrap();
        assert_eq!(issued.value().node(), value.node());

        let windows = jai_semantic_model::TargetSpec::windows_x86_64();
        let other_target = if image.target == &windows {
            jai_semantic_model::TargetSpec::linux_x86_64()
        } else {
            windows
        };
        let incompatible = Image {
            target: &other_target,
            ..*image
        };
        let refused = machine
            .code_node_view(&incompatible, records, reference)
            .err()
            .expect("one revision cannot acquire a second target layout in the same world");
        assert!(refused.message.contains("incompatible"), "{refused:?}");
        assert_eq!(machine.code_values().views.len(), 1);

        machine.memory.free(root.address()).unwrap();
        assert!(
            machine.code_view_reference(root.address()).is_err(),
            "retired storage cannot authenticate old node provenance"
        );
    });
}

#[test]
fn rejected_reply_keeps_published_code_view_list_and_string() {
    with_compiler_records(|image, records| {
        let mut store = jai_codetree::CodeTreeStore::new();
        let pin = store
            .publish(crate::code_fixtures::source_file(
                jai_base::UnitId(94_103),
                FileId(94_103),
                b"declared :: 7;",
                b"view_block.jai",
            ))
            .unwrap();
        let value = crate::CodeValue::Code(crate::OwnedCode {
            owner: store.owner().into(),
            handle: store.code_handle(pin.version()).unwrap(),
        });
        let graph = jai_codetree::CodeGraphImage::close(pin.clone(), |_, _| None).unwrap();
        let reference = super::OwnedCodeReference::from_pin(
            crate::PinnedCodeValue::from_graph(value, graph).unwrap(),
            Some("view_block.jai"),
        );
        drop(store);

        let mut machine = Machine::new().unwrap();
        let mut reply_addresses = [0; 2];
        let mut published = None;
        let failure = machine
            .with_reply_allocations::<()>(|machine| {
                let allocation = machine.allocate_reply_storage(16, 8)?;
                reply_addresses[0] = allocation.address();
                let pointer = allocation.into_representation();
                let weak = std::sync::Arc::downgrade(&pointer);
                drop(pointer);
                assert!(
                    weak.upgrade().is_none(),
                    "rollback retained pointer metadata"
                );

                published = Some(machine.code_node_view(image, records, reference)?);
                reply_addresses[1] = machine.allocate_reply_storage(16, 8)?.address();
                Err(Fault::new("reject outer reply"))
            })
            .unwrap_err();
        assert_eq!(failure.message, "reject outer reply");
        for address in reply_addresses {
            assert!(!machine.memory.domain().owns(address));
        }
        assert_eq!(machine.code_values().views.len(), 1);
        let view = published.unwrap();
        let block = records.record_type("Code_Block").unwrap();
        let mut block_bytes = vec![0; machine.size_of(image, block).unwrap() as usize];
        machine
            .memory
            .read(view.nodes[pin.root.0 as usize].address(), &mut block_bytes)
            .unwrap();
        let (list_ty, list) = field(&mut machine, image, block, &block_bytes, "members");
        let (_, members) = array_elements(&mut machine, image, list_ty, &list);
        assert_eq!(members.len(), 1);
        let declaration = records.record_type("Code_Declaration").unwrap();
        let mut bytes = vec![0; machine.size_of(image, declaration).unwrap() as usize];
        machine
            .memory
            .read(word(&members[0], 0), &mut bytes)
            .unwrap();
        let (name_ty, name) = field(&mut machine, image, declaration, &bytes, "name");
        assert_eq!(
            machine.decode_text(image, name_ty, &name).unwrap(),
            b"declared"
        );
    });
}

#[test]
fn every_compiler_message_kind_places_its_record() {
    with_compiler_records(|receiver, records| {
        let frozen = receiver.semantic.expect("certified wait receiver");
        let mut layouts = jai_semantic_model::LayoutStore::new();
        // Public type aliases (Code_Procedure_Body = Code_Procedure) have
        // one physical receiver layout per schema kind, not two aggregates.
        let mut kinds = std::collections::BTreeSet::new();
        for declared in jai_codetree::code_tree_schema::NODE_TYPES
            .iter()
            .filter(|row| row.base || row.kind.is_some_and(|kind| kinds.insert(kind)))
        {
            let id = receiver
                .aggregates
                .find_canonical(AggregateKind::Struct, declared.name)
                .unwrap_or_else(|| panic!("missing declared Compiler record {}", declared.name));
            assert!(frozen.demand_manifest().concrete_aggregates().contains(&id));
            let selected = frozen
                .get_aggregate(id)
                .expect("selected Code schema record");
            assert_eq!(selected.code_node_base, declared.base);
            assert_eq!(
                selected
                    .code_node_kind
                    .as_ref()
                    .and_then(|kind| kind.schema_kind())
                    .as_deref(),
                declared.kind
            );
            let ty = records
                .record_type(declared.name)
                .expect("selected Code schema type");
            assert!(frozen.get_type(ty).is_some());
            assert!(frozen.demand_manifest().code_layout_types().contains(&ty));
            for field in selected
                .field_records()
                .expect("checked Code fields")
                .iter()
            {
                assert!(
                    frozen
                        .get_type(field.ty().expect("typed Code field"))
                        .is_some()
                );
            }
            layouts
                .layout_of(receiver.types, receiver.aggregates, ty, receiver.target)
                .expect("physical Code layout in certified wait receiver");
        }
        // Marshal and read the reply with the receiving executable, not the live stores.
        let image = receiver;
        let mut machine = Machine::new().expect("machine");
        let schema =
            jai_compiler_schema::parse_schema(include_str!("../../../../schema/compiler.ron"))
                .expect("compiler schema");
        for (label, record, data) in message_cases() {
            let address = machine.place_message(image, records, &data).expect(label);
            // Read back as the record the kind names, which is what the
            // program casts the `*Message` it receives to.
            let ty = records.record_type(record).expect(record);
            let size = machine.size_of(image, ty).expect("a sized record");
            let mut bytes = vec![0; size as usize];
            machine
                .memory
                .read(address.address(), &mut bytes)
                .expect("a placed record");
            if label == "typechecked" {
                assert_typechecked_message(&mut machine, image, records, ty, &bytes);
            } else {
                assert_eq!(
                    rendered(&mut machine, image, ty, &bytes),
                    expected_message(&schema, record, &data),
                    "{label}"
                );
            }
        }
    });
}

#[test]
fn code_node_flag_and_message_kind_fields_use_their_declared_layouts() {
    with_compiler_records(|image, records| {
        let mut machine = Machine::new().expect("machine");
        let code_node = records.record_type("Code_Node").expect("Code_Node");
        let code_fields = machine
            .named_fields(image, code_node)
            .expect("Code_Node layout");
        let field = |name: &str| {
            code_fields
                .iter()
                .find(|(field, ..)| field == name)
                .unwrap_or_else(|| panic!("Code_Node has no `{name}` field"))
        };
        let (kind_offset, kind_type) = (
            field("kind").1,
            field("kind").2.expect("Code_Node.kind type"),
        );
        let (flags_offset, flags_type) = (
            field("node_flags").1,
            field("node_flags").2.expect("Code_Node.node_flags type"),
        );
        assert_eq!(kind_offset, 0);
        assert_eq!(machine.size_of(image, kind_type).unwrap(), 1);
        assert_eq!(flags_offset, 4);
        assert_eq!(machine.size_of(image, flags_type).unwrap(), 4);
        assert_eq!(field("type").1, 8);
        assert_eq!(field("location").1, 16);
        assert_eq!(field("serial").1, 40);

        let message = records.record_type("Message").expect("Message");
        let message_kind = machine
            .named_fields(image, message)
            .expect("Message layout")
            .into_iter()
            .find(|(name, ..)| name == "kind")
            .and_then(|(_, offset, ty)| ty.map(|ty| (offset, ty)))
            .expect("Message.kind field");
        assert_eq!(message_kind.0, 0);
        assert_eq!(machine.size_of(image, message_kind.1).unwrap(), 1);
    });
}

#[test]
fn retained_compiler_reply_preserves_the_original_live_message() {
    let counter = jai_base::SourceIssuanceCounter::new(94_101);
    let issuance = counter.issue();
    let mut message = message(CompilerMessageKind::Typechecked);
    let graph = message.payload.code_tree.as_mut().unwrap();
    let node = graph
        .nodes
        .iter_mut()
        .find(|node| node.text.is_some())
        .unwrap();
    let node_id = node.id;
    node.semantic_provider_declaration = Some(jai_codetree::CodeProviderDeclaration {
        owner: jai_codetree::CodeSemanticOwner {
            source: jai_base::SourceOwnerIdentity::Instance(jai_base::InstanceSourceOwner {
                unit: jai_base::UnitId(94_101),
                instance: jai_base::UnitInstanceFingerprint([94; 32]),
            }),
            file: FileId(94_102),
            revision: jai_base::SourceRevision(1),
        },
        source_issuance: Some(issuance),
        declaration: 3,
        declaration_fingerprint: [3; 32],
    });
    let original = message.clone();
    let source_pin = original
        .payload
        .code_tree
        .as_ref()
        .unwrap()
        .nodes
        .iter()
        .find_map(|node| node.source.retained_source().map(|(pin, _)| pin.clone()))
        .expect("the selected image retains its original source pin");
    let request = super::WorkspaceRequest::new(
        super::WorkspaceRequestIdentity {
            workspace_store: None,
            workspace: None,
            executable: None,
            source_owner: Some(jai_base::SourceOwnerIdentity::Instance(jai_base::UnitId(
                94_101,
            ))),
            activation: super::ActivationIdentity::fresh(),
            operation: 1,
            source_span: None,
            source_origin: None,
            report_source: None,
        },
        super::WorkspaceOperation::WaitForMessage,
    );
    let replay = request.clone();
    assert!(request.begin().unwrap().is_none());
    request
        .finish(Ok(super::WorkspaceReply::CompilerMessageRaw {
            message: Some(Box::new(message)),
        }))
        .unwrap();
    {
        let completion = request.reply_slot.try_read().unwrap();
        let Some(crate::HostCompletion::Returned(Ok(
            crate::HostEffectResult::CompilerWorkspaceMessage {
                message: Some(raw), ..
            },
        ))) = completion.as_ref()
        else {
            panic!("owned Compiler completion");
        };
        assert_eq!(
            raw.payload
                .code_tree
                .as_ref()
                .unwrap()
                .nodes
                .iter()
                .find(|node| node.id == node_id)
                .unwrap()
                .semantic_provider_declaration
                .unwrap()
                .source_issuance,
            Some(issuance),
            "the typed completion retains its original live source identity",
        );
    }
    for request in [&request, &replay] {
        let super::RetainedWorkspaceReply::CompilerMessageRaw {
            message: Some(restored),
        } = request.retained_reply().unwrap().unwrap().unwrap()
        else {
            panic!("replayed Compiler message");
        };
        assert_eq!(*restored, original);
        assert!(
            restored
                .payload
                .code_tree
                .as_ref()
                .unwrap()
                .nodes
                .iter()
                .filter_map(|node| node.source.retained_source())
                .any(|(pin, _)| pin.same_revision(&source_pin))
        );
        assert_eq!(
            restored
                .payload
                .code_tree
                .unwrap()
                .nodes
                .iter()
                .find(|node| node.id == node_id)
                .unwrap()
                .semantic_provider_declaration
                .unwrap()
                .source_issuance,
            Some(issuance),
        );
    }
    let mut unrelated = replay;
    unrelated.identity.operation += 1;
    assert!(
        unrelated.retained_reply().is_err(),
        "another operation cannot consume the retained message"
    );
    let malformed = super::WorkspaceRequest::new(
        request.identity.clone(),
        super::WorkspaceOperation::WaitForMessage,
    );
    *malformed.reply_slot.try_write().unwrap() = Some(crate::HostCompletion::Returned(Ok(
        crate::HostEffectResult::CompilerWorkspace {
            identity: malformed.identity.host_identity(),
            payload: vec![0xFF],
        },
    )));
    assert!(
        malformed.retained_reply().is_err(),
        "invalid encoded replies cannot become typed messages"
    );
}

#[test]
fn typechecked_code_tree_publication_waits_for_result_slot_commit() {
    with_compiler_records(|image, records| {
        let mut machine = Machine::new().expect("machine");
        let store = Rc::clone(
            records
                .code
                .destination
                .as_ref()
                .expect("Compiler CodeTree destination"),
        );
        let before = store.borrow().len();
        let result_type = records
            .record_type("Message_Typechecked")
            .expect("Message_Typechecked");
        let workspace_store = Rc::new(RefCell::new(jai_engine::WorkspaceStore::new()));
        let workspace = workspace_store
            .borrow_mut()
            .create("message-code-tree")
            .unwrap();
        let (_, cursor) = workspace_store
            .borrow_mut()
            .begin_intercept_with_cursor(workspace, 0)
            .unwrap();
        workspace_store
            .borrow_mut()
            .report_typechecked(
                workspace,
                Vec::<jai_engine::TypecheckedCodeEntry>::new(),
                Vec::<u32>::new(),
                Vec::<jai_engine::TypecheckedProcedureHeader>::new(),
                Vec::<jai_engine::TypecheckedCodeEntry>::new(),
                Vec::<jai_engine::TypecheckedCodeEntry>::new(),
            )
            .unwrap();
        let observation = workspace_store
            .borrow()
            .resolve_compiler_message_cursor(&cursor)
            .expect("resolve TYPECHECKED delivery");
        let jai_engine::CompilerMessageObservation::Selected { commit, .. } = &observation else {
            panic!("the issued cursor selects TYPECHECKED");
        };
        let message_program = Records {
            types: records.types,
            aggregates: records.aggregates,
            code: records.code.clone(),
            workspaces: Some(Rc::clone(&workspace_store)),
            product: records.product.clone(),
        };
        let kind = machine.kind(image, result_type).unwrap();
        let memory = machine.memory.clone();
        let failed = {
            let mut empty = jai_memory::Representation::uninitialized(0).unwrap();
            let mut slots = super::exec::SlotWindow::new(&mut empty, 0..0).unwrap();
            machine.publish_compiler_message(
                image,
                &message_program,
                &cursor,
                &observation,
                |address, _next_cursor| {
                    let reference = memory.storage_reference(address).ok_or_else(|| {
                        Fault::new("prepared compiler message pointer is not addressable")
                    })?;
                    let mut representation =
                        jai_memory::Representation::initialized(&address.to_le_bytes())
                            .map_err(|error| Fault::new(error.to_string()))?;
                    drop(
                        representation
                            .write_reference(
                                0..8,
                                &address.to_le_bytes(),
                                super::ReferenceInterpretation::Storage(reference),
                            )
                            .map_err(|error| Fault::new(error.error.to_string()))?,
                    );
                    let prepared = slots.prepare_put(0, kind, &representation)?;
                    let commit = slots.prepare_commit(&[prepared], &[])?;
                    Ok(move || commit.commit())
                },
            )
        };
        let fault = failed.expect_err("the record type cannot receive a pointer");
        assert!(
            fault.message.contains("slot"),
            "message placement failed before result-slot preparation: {fault:?}"
        );
        assert_eq!(store.borrow().len(), before);
        let retry = workspace_store
            .borrow()
            .resolve_compiler_message_cursor(&cursor)
            .expect("failed slot preparation retains the original message cursor");
        let jai_engine::CompilerMessageObservation::Selected { commit: retry, .. } = retry else {
            panic!("the refused cursor still selects TYPECHECKED");
        };
        assert_eq!(retry.sequence(), commit.sequence());

        machine
            .place_message(image, records, &message(CompilerMessageKind::Typechecked))
            .expect("a fully encoded message publishes its CodeTree");
        assert_eq!(store.borrow().len(), before + 1);
    });
}

#[test]
fn build_options_roundtrips_through_the_nested_guest_record() {
    with_compiler_records(|image, records| {
        let mut machine = Machine::new().expect("machine");
        let ty = records.record_type("Build_Options").expect("Build_Options");
        let size = machine.size_of(image, ty).expect("a sized record") as usize;
        let mut configured = configured_options();
        configured.commonly_propagated.machine_options[255] = 0xE7;
        for options in [BuildOptions::default(), configured] {
            let mut bytes = jai_memory::Representation::zeroed(size).unwrap();
            machine
                .encode_answer(
                    image,
                    records,
                    ty,
                    Answer::describe(&options).expect("Build_Options"),
                    &mut bytes,
                )
                .expect("encode Build_Options");
            let decoded: BuildOptions = machine
                .decode_serde(image, ty, bytes.initialized_bytes(0..size).unwrap())
                .expect("decode nested Build_Options");
            assert_eq!(decoded, options);
        }
    });
}

#[test]
fn fixed_machine_options_rejects_wrong_lengths_before_writing() {
    with_compiler_records(|image, records| {
        let mut machine = Machine::new().expect("machine");
        let options_type = records.record_type("Build_Options").expect("Build_Options");
        let common_type = machine
            .named_fields(image, options_type)
            .expect("Build_Options fields")
            .into_iter()
            .find(|(name, ..)| name == "Commonly_Propagated")
            .and_then(|(_, _, ty)| ty)
            .expect("Commonly_Propagated type");
        let machine_options_type = machine
            .named_fields(image, common_type)
            .expect("Commonly_Propagated fields")
            .into_iter()
            .find(|(name, ..)| name == "machine_options")
            .and_then(|(_, _, ty)| ty)
            .expect("machine_options type");
        let size = machine
            .size_of(image, machine_options_type)
            .expect("fixed machine_options layout") as usize;
        assert_eq!(size, 256);

        for count in [255, 257] {
            let mut bytes = jai_memory::Representation::initialized(&vec![0xA5; size]).unwrap();
            let error = machine
                .encode_answer(
                    image,
                    records,
                    machine_options_type,
                    Answer::List((0..count).map(|_| Answer::Int(0)).collect()),
                    &mut bytes,
                )
                .expect_err("a fixed array requires its declared number of items");
            assert!(
                error.message.contains("fixed array requires 256 elements"),
                "{count} items failed for another reason: {}",
                error.message
            );
            assert_eq!(bytes.initialized_bytes(0..size).unwrap(), vec![0xA5; size]);
        }
    });
}

/// A field the record does not declare is a drift between the host and the
/// Compiler module, and faults rather than vanishing.
#[test]
fn a_field_the_record_does_not_declare_faults() {
    with_compiler_records(|image, records| {
        let mut machine = Machine::new().expect("machine");
        let ty = records.record_type("Message_File").expect("Message_File");
        let size = machine.size_of(image, ty).expect("a sized record") as usize;
        let mut bytes = jai_memory::Representation::zeroed(size).unwrap();
        let fault = machine
            .encode_answer(
                image,
                records,
                ty,
                record([(
                    "fully_pathed_file_name",
                    Answer::Text(b"/drifted.jai".to_vec()),
                )]),
                &mut bytes,
            )
            .expect_err("an undeclared field");
        assert!(
            fault
                .message
                .contains("declares no field `fully_pathed_file_name`"),
            "{}",
            fault.message
        );
    });
}

#[test]
fn retained_image_reads_distinguish_one_past_from_the_next_root() {
    use jai_semantic_model::{
        DataImage, DataImageAllocation, DataImageAllocationOrigin, DataImageRoot,
    };

    with_compiler_records(|image, records| {
        let program = records
            .product
            .certified_reference()
            .unwrap()
            .program()
            .clone();
        let primitive = |kind| {
            image
                .types
                .iter()
                .find_map(|(id, ty)| (ty == &Type::Primitive(kind)).then_some(id))
                .unwrap()
        };
        let byte = primitive(PrimitiveType::U8);
        let void = primitive(PrimitiveType::Void);
        let allocation = |symbol: &str, offset| DataImageAllocation {
            symbol: symbol.into(),
            offset,
            size: 1,
            align: 1,
            carrier: None,
            origin: DataImageAllocationOrigin::ImageOwned,
        };
        let root = |symbol: &str, ty, one_past| DataImageRoot {
            symbol: symbol.into(),
            offset: 1,
            ty,
            one_past,
        };
        let data = DataImage {
            bytes: vec![0x11, 0x22],
            allocations: vec![allocation("first", 0), allocation("next", 1)],
            roots: vec![root("end", void, true), root("next", byte, false)],
            relocations: Vec::new(),
        };
        let mut machine = Machine::new().unwrap();
        machine.load_data_image(&data, None).unwrap();
        assert_eq!(machine.symbol_bytes("end", 0), Some(Vec::new()));
        assert_eq!(machine.symbol_bytes("next", 1), Some(vec![0x22]));
        machine
            .loaded_data_projection(program.clone(), &data.roots[1])
            .unwrap();
        machine
            .loaded_data_projection(program.clone(), &data.roots[0])
            .unwrap();
        // A nonempty layout cannot borrow the adjacent allocation's byte.
        let widened = DataImageRoot {
            ty: byte,
            ..data.roots[0].clone()
        };
        assert!(machine.loaded_data_projection(program, &widened).is_err());
        assert_eq!(machine.symbol_bytes("end", 1), None);
    });
}
