//! Differential parity between the JIR VM and native code from the LLVM backend.

use aggregates::{
    differential_case_aggregate, differential_case_aggregate_abi, differential_case_call,
    differential_case_reinterpret_array_to_integer,
    differential_case_reinterpret_preserves_member_bytes,
};
use places_and_traps::{
    differential_case_array_oob, differential_case_failure, differential_case_pointer,
    differential_case_pointer_aliases,
};
use scalars::{
    differential_case_checked_overflow, differential_case_narrowed_binary_operands,
    differential_case_scalar, differential_case_scalar_matrix,
};

use super::*;

mod aggregates;
mod places_and_traps;
mod scalars;
mod stack_trace;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DifferentialExpectation {
    Value(i64),
    Trap,
}

struct DifferentialStorageExpectation {
    symbol: &'static str,
    bytes: Vec<u8>,
}

struct DifferentialCase {
    name: String,
    types: TypeInterner,
    constants: ConstantInterner,
    aggregates: AggregateStore,
    functions: Vec<(String, jai_jir::Function)>,
    entry: &'static str,
    expectation: DifferentialExpectation,
    data_image: Option<DataImage>,
    storage: Option<DifferentialStorageExpectation>,
}

fn differential_signature(parameters: Vec<TypeId>, returns: Vec<TypeId>) -> ExecutableSignature {
    ExecutableSignature {
        parameters,
        returns,
        calling_convention: jai_semantic_model::ExecutableCallingConvention::Jai,
        context_type: None,
        variadic: false,
        compile_time_only: false,
    }
}

// The VM, JIR data image, LLVM object, caller and development archives must
// all describe the same executable target. Run every case on the test host.
fn differential_target() -> jai_semantic_model::FrozenTarget {
    jai_semantic_model::FrozenTarget::of(jai_semantic_model::Target::HOST)
}

// A no-context Jai entry with no parameters takes just an output pointer
// per result. Let Clang place that pointer according to the target ABI.
fn differential_startup(
    entry: &str,
    result: Option<&Type>,
    storage: Option<&DifferentialStorageExpectation>,
) -> String {
    let entry = jai_jir::native_symbol(entry);
    let Some(result) = result else {
        return format!("extern void {entry}(void);\nint main(void) {{ {entry}(); return 0; }}\n");
    };
    let ty = match result {
        Type::Primitive(PrimitiveType::Bool | PrimitiveType::U8) => "unsigned char",
        Type::Primitive(PrimitiveType::S8) => "signed char",
        Type::Primitive(PrimitiveType::U16) => "unsigned short",
        Type::Primitive(PrimitiveType::S16) => "short",
        Type::Primitive(PrimitiveType::U32) => "unsigned int",
        Type::Primitive(PrimitiveType::S32) => "int",
        Type::Primitive(PrimitiveType::U64) => "unsigned long long",
        Type::Primitive(PrimitiveType::S64) => "long long",
        _ => panic!("unsupported differential return type {result:?}"),
    };
    let writer = jai_runtime_abi::WRITE_BYTES_SYMBOL;
    let mut source = format!(
        r#"
extern __INT64_TYPE__ {writer}(__INT64_TYPE__, const unsigned char *, __INT64_TYPE__);
extern void {entry}({ty} *);
int main(void) {{
    {ty} value;
    {entry}(&value);
    __UINT64_TYPE__ word = value;
    {writer}(1, (const unsigned char *)&word, sizeof word);
"#
    );
    if let Some(storage) = storage {
        let symbol = jai_jir::native_symbol(storage.symbol);
        let count = storage.bytes.len();
        source.push_str(&format!(
            "    extern unsigned char {symbol}[];\n    {writer}(1, {symbol}, {count});\n"
        ));
    }
    source.push_str("    return 0;\n}\n");
    source
}

fn run_differential_case(case: DifferentialCase) -> std::process::Output {
    let entry = case
        .functions
        .iter()
        .find(|(name, _)| name == case.entry)
        .map(|(_, function)| function)
        .unwrap();
    let mut stores = jai_semantic_model::SemanticStoreOwner::new()
        .snapshot()
        .builder();
    stores.types = case.types;
    stores.constants = case.constants;
    stores.aggregates = case.aggregates;
    let stores = stores.finish();
    let target = differential_target();
    let program = vm::program_for_target(
        *target.semantic(),
        stores.clone(),
        &case.functions,
        case.entry,
        case.data_image
            .as_ref()
            .map(jai_jir::FrozenSemanticRoots::from_data_image)
            .unwrap_or_default(),
    );
    let jai_jir::JirRootKind::Program { entry: key } = program.root_kind() else {
        unreachable!()
    };
    let mut machine = jai_vm::machine::Machine::new().unwrap();
    let result = vm::run(
        &mut machine,
        program.clone(),
        key,
        &[],
        case.data_image.as_ref(),
    );
    let vm_details = result
        .as_ref()
        .err()
        .map(|e| e.message.as_str())
        .unwrap_or("");
    let vm_outcome = match &result {
        Ok(result) => {
            let word = result
                .iter()
                .next()
                .expect("VM returned no integer")
                .unwrap();
            let signed = matches!(
                stores
                    .types()
                    .get(entry.signatures[&entry.signature].returns[0]),
                Some(Type::Primitive(
                    PrimitiveType::S8
                        | PrimitiveType::S16
                        | PrimitiveType::S32
                        | PrimitiveType::S64
                ))
            );
            let mut value = [if signed && word.last().unwrap() & 0x80 != 0 {
                255
            } else {
                0
            }; 8];
            value[..word.len()].copy_from_slice(word);
            DifferentialExpectation::Value(i64::from_le_bytes(value))
        },
        Err(_) => DifferentialExpectation::Trap,
    };
    let vm_return_bytes = match vm_outcome {
        DifferentialExpectation::Value(value) => Some(value.to_le_bytes().to_vec()),
        DifferentialExpectation::Trap => None,
    };
    if let Some(storage) = case.storage.as_ref() {
        let bytes = machine
            .symbol_bytes(storage.symbol, storage.bytes.len() as u64)
            .unwrap_or_else(|| {
                panic!(
                    "{}: VM storage root `{}` is missing",
                    case.name, storage.symbol
                )
            });
        assert_eq!(bytes, storage.bytes, "{}: VM mutated storage", case.name);
    }
    assert_eq!(
        vm_outcome, case.expectation,
        "{}: VM result: {vm_details}",
        case.name
    );

    let references = case
        .functions
        .iter()
        .map(|(name, function)| (name.as_str(), function))
        .collect::<Vec<_>>();
    let mut emitter = LlvmModuleEmitter::new_with_aggregates(
        stores.types(),
        stores.constants(),
        stores.aggregates(),
        &target,
    );
    if let Some(image) = case.data_image.as_ref() {
        emitter = emitter.with_data_image(image);
    }
    let entry_signature = entry.signatures.get(&entry.signature).unwrap();
    let return_ty = entry_signature.returns.first().copied();
    let startup = differential_startup(
        case.entry,
        return_ty.map(|ty| stores.types().get(ty).unwrap()),
        case.storage.as_ref(),
    );

    let root_dir =
        jai_test_support::TestRoot::new(&format!("codegen-llvm-differential-{}", case.entry));
    let object = root_dir.join("program.o");
    let (bytes, _) = required_toolchain()
        .compile_one_module(
            &emitter,
            crate::ir_module::ModuleFunctions::Standalone(&references),
            &LlvmCodegenOptions::default(),
            NativeModuleOutput {
                format: LlvmOutputFormat::Object,
                dumps: &[],
                native_support: None,
            },
        )
        .unwrap();
    std::fs::write(&object, bytes).unwrap();
    let startup_source = root_dir.join("program-start.c");
    let startup_object = root_dir.join("program-start.o");
    let executable = root_dir.join(format!("program{}", std::env::consts::EXE_SUFFIX));
    std::fs::write(&startup_source, startup).unwrap();
    assert!(
        Command::new(jai_test_support::require_llvm_tool("clang"))
            .args(["-target", target.codegen_triple(), "-c"])
            .arg(&startup_source)
            .arg("-o")
            .arg(&startup_object)
            .status()
            .unwrap()
            .success()
    );
    let mut plan = jai_link::LinkPlan::new(jai_link::OutputKind::Executable, &executable, target);
    plan.objects.push(object);
    let mut startup_plan = jai_link::StartupPlan::c_runtime();
    startup_plan.objects.push(startup_object);
    plan.startup = Some(startup_plan);
    required_linker().link(&plan).unwrap();
    if cfg!(all(target_os = "linux", target_arch = "x86_64")) {
        assert_linux_x64_executable(&executable);
    }
    let native = Command::new(&executable).output().unwrap();
    assert_eq!(
        native.status.success(),
        matches!(vm_outcome, DifferentialExpectation::Value(_)),
        "{}: {native:?}",
        case.name
    );
    let expected_output_len = return_ty.map_or(0, |_| {
        8 + case
            .storage
            .as_ref()
            .map_or(0, |storage| storage.bytes.len())
    });
    let (native_return_bytes, native_storage) = if native.status.success()
        && native.stdout.len() == expected_output_len
        && return_ty.is_some()
    {
        let (returned, storage) = native.stdout.split_at(8);
        (
            Some(returned.to_vec()),
            (!storage.is_empty()).then(|| storage.to_vec()),
        )
    } else {
        (None, None)
    };
    let native_outcome = native_return_bytes
        .as_ref()
        .and_then(|bytes| bytes.as_slice().try_into().ok())
        .map(i64::from_le_bytes)
        .map_or(
            DifferentialExpectation::Trap,
            DifferentialExpectation::Value,
        );
    assert_eq!(
        native_return_bytes, vm_return_bytes,
        "{}: VM and LLVM returned bytes",
        case.name
    );
    if let Some(storage) = case.storage.as_ref() {
        assert_eq!(
            native_storage.as_deref(),
            Some(storage.bytes.as_slice()),
            "{}: LLVM mutated storage",
            case.name
        );
    }
    assert_eq!(
        native_outcome, vm_outcome,
        "{}: VM and LLVM disagree",
        case.name
    );
    assert_eq!(
        native_outcome, case.expectation,
        "{}: LLVM result",
        case.name
    );
    native
}

fn differential_integer_type(types: &mut TypeInterner, name: &str) -> TypeId {
    let primitive = match name {
        "u8" => PrimitiveType::U8,
        "u16" => PrimitiveType::U16,
        "u32" => PrimitiveType::U32,
        "u64" => PrimitiveType::U64,
        "s8" => PrimitiveType::S8,
        "s16" => PrimitiveType::S16,
        "s32" => PrimitiveType::S32,
        "s64" => PrimitiveType::S64,
        _ => panic!("unknown differential integer type {name}"),
    };
    types.intern(Type::Primitive(primitive))
}

fn differential_integer_constant(
    builder: &mut FunctionBuilder,
    constants: &mut ConstantInterner,
    block: jai_jir::BlockId,
    ty: TypeId,
    value: i128,
) -> ValueId {
    let constant = constants.intern(ConstantValue::Integer(value.into()));
    builder.append_constant(block, ty, constant, None).unwrap()
}

fn differential_float_constant(
    builder: &mut FunctionBuilder,
    constants: &mut ConstantInterner,
    block: jai_jir::BlockId,
    ty: TypeId,
    lexeme: &str,
) -> ValueId {
    let constant = constants.intern(ConstantValue::Float(jai_semantic_model::FloatLiteral {
        lexeme: lexeme.into(),
        kind: jai_parse::NumberKind::DecimalFloat,
    }));
    builder.append_constant(block, ty, constant, None).unwrap()
}

fn differential_bool_constant(
    builder: &mut FunctionBuilder,
    constants: &mut ConstantInterner,
    block: jai_jir::BlockId,
    bool_ty: TypeId,
    value: bool,
) -> ValueId {
    let constant = constants.intern(ConstantValue::Bool(value));
    builder
        .append_constant(block, bool_ty, constant, None)
        .unwrap()
}

fn differential_as_s64(
    builder: &mut FunctionBuilder,
    block: jai_jir::BlockId,
    s64: TypeId,
    ty: TypeId,
    value: ValueId,
) -> ValueId {
    if ty == s64 {
        value
    } else {
        builder
            .append_cast(block, s64, value, CastKind::Unchecked, None)
            .unwrap()
    }
}

fn differential_check_expected(
    builder: &mut FunctionBuilder,
    constants: &mut ConstantInterner,
    block: jai_jir::BlockId,
    s64: TypeId,
    bool_ty: TypeId,
    verdict: ValueId,
    actual: ValueId,
    expected: i64,
) -> ValueId {
    let expected =
        differential_integer_constant(builder, constants, block, s64, i128::from(expected));
    let equal = builder
        .append_compare(block, bool_ty, actual, expected, CompareOp::Equal, None)
        .unwrap();
    let equal = differential_as_s64(builder, block, s64, bool_ty, equal);
    builder
        .append_binary(
            block,
            s64,
            verdict,
            equal,
            BinaryOp::And,
            OverflowMode::Wrapping,
            None,
        )
        .unwrap()
}

fn differential_selected(selected: Option<&[&str]>, name: &str) -> bool {
    selected.is_none_or(|names| names.contains(&name))
}

fn differential_wrap_u(value: u128, bits: u16) -> u128 {
    if bits == 128 {
        value
    } else {
        value & ((1u128 << bits) - 1)
    }
}

fn differential_wrap_s(value: i128, bits: u16) -> i128 {
    let modulus = 1i128 << bits;
    let mut value = value % modulus;
    if value < 0 {
        value += modulus;
    }
    let sign = 1i128 << (bits - 1);
    if value >= sign {
        value - modulus
    } else {
        value
    }
}

fn differential_u_as_i64(value: u128, bits: u16) -> i64 {
    differential_wrap_u(value, bits) as u64 as i64
}

/// Integer type spelling, bit width, and operand pairs to exercise.
type IntegerCases<'a, T> = &'a [(&'a str, u16, &'a [(T, T)])];

#[test]
fn vm_and_llvm_differential_matrix_agrees_on_values_and_failures() {
    for case in [
        differential_case_scalar(),
        differential_case_aggregate(),
        differential_case_reinterpret_array_to_integer(),
        differential_case_reinterpret_preserves_member_bytes(),
        differential_case_pointer(),
        differential_case_call(),
        differential_case_array_oob("fixed array before beginning", "array", -1),
        differential_case_array_oob("fixed array after end", "array", 2),
        differential_case_array_oob("view before beginning", "view", -1),
        differential_case_array_oob("view after end", "view", 2),
        differential_case_array_oob("resizable array before beginning", "resizable", -1),
        differential_case_array_oob("resizable array after end", "resizable", 2),
        differential_case_aggregate_abi(),
    ] {
        run_differential_case(case);
    }
    let failure = run_differential_case(differential_case_failure());
    assert!(
        failure.stderr.starts_with(b"Assertion failed: assertion\n"),
        "{failure:?}"
    );
}

#[test]
fn vm_runtime_parity_smoke_high_signal() {
    let names = [
        "u8_200_shr_1",
        "u8_200_shr_8",
        "u32_1073741824_shr_32",
        "u8_200_>_100",
        "u8_128_>_127",
        "u32_2147483648_>_2147483647",
        "u8_200_+_100",
        "s8_-128_<_127",
        "cast_u8_200_to_s8",
        "cast_s8_-1_to_u8",
        "f32_to_s32",
        "bool_and_tt",
        "checked_s32_add",
    ];
    run_differential_case(differential_case_scalar_matrix(Some(&names)));
    run_differential_case(differential_case_checked_overflow());
}

#[test]
fn vm_runtime_scalar_parity_matrix() {
    run_differential_case(differential_case_scalar_matrix(None));
    run_differential_case(differential_case_checked_overflow());
}

#[test]
fn vm_runtime_parity_narrows_binary_operands_before_operation() {
    run_differential_case(differential_case_narrowed_binary_operands());
}

#[test]
fn vm_runtime_parity_nested_pointer_places_and_aliases() {
    run_differential_case(differential_case_pointer_aliases());
}
