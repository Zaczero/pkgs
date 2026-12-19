#![forbid(unsafe_code)]

use std::env;
use std::hint::black_box;
use std::time::Instant;

use jai_semantic_model::{
    ConstantInterner, PrimitiveType, TargetSpec, Type, TypeInfoId, TypeInfoStore,
};
use serde_json::json;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Unique,
    Reuse,
    NoPublication,
}

impl Mode {
    fn parse(value: &str) -> Option<Self> {
        match value {
            "unique" => Some(Self::Unique),
            "reuse" => Some(Self::Reuse),
            "none" => Some(Self::NoPublication),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Unique => "unique",
            Self::Reuse => "reuse",
            Self::NoPublication => "none",
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Config {
    mode: Mode,
    iterations: usize,
    sample_every: usize,
}

fn main() {
    let result = parse_args(env::args().skip(1))
        .and_then(|config| jai_base::run_on_compiler_stack(|| run(config)));
    if let Err(error) = result {
        eprintln!("type-info registry benchmark: {error}");
        std::process::exit(1);
    }
}

fn parse_args(arguments: impl Iterator<Item = String>) -> Result<Config, String> {
    let mut mode = Mode::Unique;
    let mut iterations = 131_072;
    let mut sample_every = 8_192;
    let mut arguments = arguments.peekable();
    while let Some(argument) = arguments.next() {
        match argument.as_str() {
            "--mode" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--mode requires unique, reuse, or none".to_owned())?;
                mode = Mode::parse(&value).ok_or_else(|| {
                    format!("unknown mode `{value}`; expected unique, reuse, or none")
                })?;
            },
            "--iterations" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--iterations requires a positive integer".to_owned())?;
                iterations = value
                    .parse()
                    .map_err(|_| format!("invalid iteration count `{value}`"))?;
            },
            "--sample-every" => {
                let value = arguments
                    .next()
                    .ok_or_else(|| "--sample-every requires a positive integer".to_owned())?;
                sample_every = value
                    .parse()
                    .map_err(|_| format!("invalid sample interval `{value}`"))?;
            },
            "--bench" => {},
            "--help" | "-h" => {
                println!(
                    "usage: cargo bench --bench type_info_registry -- [--mode unique|reuse|none] [--iterations N] [--sample-every N]"
                );
                std::process::exit(0);
            },
            value => return Err(format!("unknown argument `{value}`")),
        }
    }
    if iterations == 0 {
        return Err("--iterations must be positive".into());
    }
    if sample_every == 0 {
        return Err("--sample-every must be positive".into());
    }
    Ok(Config {
        mode,
        iterations,
        sample_every,
    })
}

type TypeInfoGraph = (TypeInfoStore, ConstantInterner, TypeInfoId);

fn make_graph() -> TypeInfoGraph {
    let owner = jai_semantic_model::SemanticStoreOwner::new();
    let source_type = owner
        .types_mut()
        .intern(Type::Primitive(PrimitiveType::S32));
    let mut infos = TypeInfoStore::new();
    let mut construction = owner.construction();
    let root = infos
        .type_info(&mut construction, source_type, &TargetSpec::linux_x86_64())
        .expect("primitive TypeInfo graph is reflectable");
    (infos, ConstantInterner::new(), root)
}

fn run(config: Config) -> Result<(), String> {
    let revision = env::var("JAI_BENCH_REVISION").unwrap_or_else(|_| "unknown".into());
    let persistent_graph = (config.mode == Mode::Reuse).then(make_graph);
    let stack_floor_configured = jai_base::stack_floor_is_configured();
    let started = Instant::now();
    let (rss, pss) = process_memory();
    emit_sample(
        &revision,
        config,
        stack_floor_configured,
        started,
        0,
        0,
        rss,
        pss,
    );

    let mut published_images = 0;
    for iteration in 1..=config.iterations {
        match config.mode {
            Mode::Unique => {
                let (infos, constants, root) = make_graph();
                let published = jai_vm::publish_type_info_image(&infos, &constants, root)
                    .ok_or_else(|| "unique TypeInfo graph publication failed".to_owned())?;
                black_box(published);
                black_box(infos.len());
                published_images += 1;
            },
            Mode::Reuse => {
                let (infos, constants, root) = persistent_graph
                    .as_ref()
                    .expect("reuse mode has a persistent graph");
                let published = jai_vm::publish_type_info_image(infos, constants, *root)
                    .ok_or_else(|| "reused TypeInfo graph publication failed".to_owned())?;
                black_box(published);
                if iteration == 1 {
                    published_images = 1;
                }
            },
            Mode::NoPublication => {
                let (infos, constants, root) = make_graph();
                black_box((infos.len(), constants, root));
            },
        }

        if iteration % config.sample_every == 0 || iteration == config.iterations {
            let (rss, pss) = process_memory();
            emit_sample(
                &revision,
                config,
                stack_floor_configured,
                started,
                iteration,
                published_images,
                rss,
                pss,
            );
        }
    }
    Ok(())
}

fn emit_sample(
    revision: &str,
    config: Config,
    stack_floor_configured: bool,
    started: Instant,
    iteration: usize,
    published_images: usize,
    rss: Option<u64>,
    pss: Option<u64>,
) {
    let elapsed_ns = started.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64;
    println!(
        "{}",
        json!({
            "benchmark": "jai.type_info_registry.v1",
            "revision": revision,
            "mode": config.mode.name(),
            "iterations": config.iterations,
            "sample_every": config.sample_every,
            "sample_iteration": iteration,
            "published_images": published_images,
            "elapsed_ns": elapsed_ns,
            "stack_floor_configured": stack_floor_configured,
            "rss_bytes": rss,
            "pss_bytes": pss,
        })
    );
}

fn process_memory() -> (Option<u64>, Option<u64>) {
    (
        proc_memory_value("/proc/self/status", "VmRSS:"),
        proc_memory_value("/proc/self/smaps_rollup", "Pss:"),
    )
}

fn proc_memory_value(path: &str, key: &str) -> Option<u64> {
    std::fs::read_to_string(path)
        .ok()?
        .lines()
        .find_map(|line| line.strip_prefix(key))
        .and_then(|value| value.trim().strip_suffix(" kB"))
        .and_then(|value| value.parse::<u64>().ok())
        .map(|value| value.saturating_mul(1024))
}
