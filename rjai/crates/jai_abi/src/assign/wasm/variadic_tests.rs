use std::process::Command;

use jai_semantic_model::test_fixtures::{AggregateFieldInput, AggregateFieldTestSetup};
use jai_semantic_model::{AggregateKey, AggregateKind, PrimitiveType, Target, TargetSpec, Type};

use super::*;
use crate::CResultPolicy;
use crate::plan::{VariadicBufferEntryKind, VariadicTransport};

fn aggregate(
    types: &mut jai_semantic_model::TypeInterner,
    aggregates: &mut jai_semantic_model::AggregateStore,
    name: &str,
    fingerprint: u64,
    fields: &[(&str, TypeId)],
) -> TypeId {
    let definition = aggregates.declare(AggregateKey {
        kind: AggregateKind::Struct,
        qualified_name: name.into(),
        source_fingerprint: fingerprint,
    });
    aggregates.get_mut(definition).unwrap().publish_test_fields(
        fields
            .iter()
            .map(|(name, ty)| {
                (
                    (*name).into(),
                    jai_semantic_model::test_fixtures::default_field(*ty),
                    Vec::new(),
                )
            })
            .collect::<Vec<AggregateFieldInput>>(),
    );
    types.intern(Type::Aggregate {
        definition,
        arguments: Vec::new(),
    })
}

#[test]
fn variadic_singleton_buffer_interoperates_with_compiled_c_va_arg() {
    let (mut types, mut aggregates) = crate::test_support::classifier();
    let s32 = types.intern(Type::Primitive(PrimitiveType::S32));
    let u32 = types.intern(Type::Primitive(PrimitiveType::U32));
    let f32 = types.intern(Type::Primitive(PrimitiveType::F32));
    let u64 = types.intern(Type::Primitive(PrimitiveType::U64));
    let single = aggregate(&mut types, &mut aggregates, "Single", 3100, &[(
        "value", u32,
    )]);
    let float = aggregate(&mut types, &mut aggregates, "Float", 3101, &[(
        "value", f32,
    )]);
    let pair = aggregate(&mut types, &mut aggregates, "Pair", 3102, &[
        ("a", u64),
        ("b", u64),
    ]);
    let fixed = [s32];
    let tail = [single, float, pair, s32];
    let mut classifier = AbiClassifier::new(&types, &aggregates, TargetSpec::of(Target::Wasm64));
    let planned = plan(
        &mut classifier,
        &AbiSignature::c_variadic(&fixed, &tail, &[u64], CResultPolicy::Default).unwrap(),
    )
    .unwrap();
    let VariadicTransport::WasmBuffer(buffer) = planned.variadic else {
        panic!("wasm variadic call requires its buffer");
    };
    assert!(matches!(
        buffer.entries()[0].kind(),
        VariadicBufferEntryKind::Scalar {
            scalar: AbiScalar::Integer(IntegerWidth::W32),
            ..
        }
    ));
    assert!(matches!(
        buffer.entries()[1].kind(),
        VariadicBufferEntryKind::Scalar {
            scalar: AbiScalar::Float32,
            ..
        }
    ));
    assert!(matches!(
        buffer.entries()[2].kind(),
        VariadicBufferEntryKind::AggregatePointer { pointee, .. } if *pointee == pair
    ));

    let root = jai_test_support::TestRoot::new("wasm-variadic-singleton-wire");
    let source = root.join("control.c");
    let object = root.join("control.o");
    let wasm = root.join("control.wasm");
    std::fs::write(
        &source,
        r#"
#include <stdarg.h>
struct Single { unsigned value; };
struct Float { float value; };
struct Pair { unsigned long a, b; };
unsigned long consume(int tag, ...) {
    va_list args;
    va_start(args, tag);
    struct Single s = va_arg(args, struct Single);
    struct Float f = va_arg(args, struct Float);
    struct Pair p = va_arg(args, struct Pair);
    int last = va_arg(args, int);
    va_end(args);
    return tag + s.value + (unsigned long)(f.value * 10) + p.a + p.b + last;
}
"#,
    )
    .unwrap();
    let clang = jai_test_support::require_llvm_tool("clang");
    let clang = if std::env::var_os("JAI_CLANG").is_none() {
        // Nix's host wrapper injects flags that the wasm backend cannot accept.
        let original = clang
            .parent()
            .and_then(std::path::Path::parent)
            .map(|root| root.join("nix-support/orig-cc"));
        match original.filter(|path| path.is_file()) {
            Some(path) => {
                let original =
                    std::fs::read_to_string(path).expect("read wrapped Clang's original compiler");
                std::path::PathBuf::from(original.trim()).join("bin/clang")
            },
            None => clang,
        }
    } else {
        clang
    };
    let compiled = Command::new(clang)
        .args([
            "--target=wasm64-unknown-unknown",
            "-ffreestanding",
            "-O2",
            "-c",
        ])
        .arg(&source)
        .arg("-o")
        .arg(&object)
        .output()
        .unwrap();
    assert!(
        compiled.status.success(),
        "compile C oracle: {}",
        String::from_utf8_lossy(&compiled.stderr)
    );
    let linked = Command::new(
        jai_test_support::resolve_external_tool("wasm-ld")
            .expect("wasm-ld is required for the wasm64 C ABI control"),
    )
    .args([
        "-mwasm64",
        "--no-entry",
        "--import-memory",
        "--export=consume",
    ])
    .arg(&object)
    .arg("-o")
    .arg(&wasm)
    .output()
    .unwrap();
    assert!(
        linked.status.success(),
        "link C oracle: {}",
        String::from_utf8_lossy(&linked.stderr)
    );

    let values = [
        37_u32.to_le_bytes().to_vec(),
        2.5_f32.to_le_bytes().to_vec(),
        [41_u64.to_le_bytes(), 53_u64.to_le_bytes()].concat(),
        61_i32.to_le_bytes().to_vec(),
    ];
    let mut bytes = vec![0; buffer.layout().size() as usize];
    let mut writes = Vec::new();
    for (index, (entry, value)) in buffer.entries().iter().zip(&values).enumerate() {
        let range = entry.representation().unwrap();
        let stored = match entry.kind() {
            VariadicBufferEntryKind::Scalar { .. } => value.clone(),
            VariadicBufferEntryKind::AggregatePointer { .. } => {
                let address = 8192_u64 + index as u64 * 32;
                writes.push(format!(
                    "new Uint8Array(memory.buffer, {address}, {}).set({value:?});",
                    value.len()
                ));
                address.to_le_bytes().to_vec()
            },
            VariadicBufferEntryKind::Ignored => panic!("all wire actuals have payloads"),
        };
        assert_eq!(stored.len(), range.size().get() as usize);
        bytes[range.offset().get() as usize..range.end() as usize].copy_from_slice(&stored);
    }
    let script = format!(
        r#"
const fs = require("node:fs");
if (Number(process.versions.node.split(".")[0]) < 24) throw new Error("Node 24 or newer is required");
const module = new WebAssembly.Module(fs.readFileSync(process.argv[1]));
const memory = new WebAssembly.Memory({{initial: 2n, maximum: 8n, address: "i64"}});
const instance = new WebAssembly.Instance(module, {{env: {{memory}}}});
new Uint8Array(memory.buffer, 4096, {}).set({bytes:?});
{}
const actual = instance.exports.consume(7, 4096n);
if (actual !== 224n) throw new Error(`C va_arg returned ${{actual}}, wanted 224`);
console.log(actual.toString());
"#,
        bytes.len(),
        writes.join("\n")
    );
    let execution =
        Command::new(std::env::var_os("JAI_WASM_NODE").unwrap_or_else(|| "node".into()))
            .arg("-e")
            .arg(script)
            .arg(&wasm)
            .output()
            .unwrap();
    assert!(
        execution.status.success(),
        "C va_arg wire failed: {}",
        String::from_utf8_lossy(&execution.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&execution.stdout).trim(), "224");
}
