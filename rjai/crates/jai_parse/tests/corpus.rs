#![forbid(unsafe_code)]

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

use jai_base::FileId;
use jai_parse::{TokenKind, parse};
use jai_test_support::corpus_provenance;

fn for_each_syntax_file<T, F>(items: &[T], worker_cap: jai_base::WorkerCap, work: F)
where
    T: Sync,
    F: Fn(&T) + Sync,
{
    if items.is_empty() {
        return;
    }
    let workers = worker_cap.workers_for(items.len(), None);
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        for _ in 0..workers {
            let next = &next;
            let work = &work;
            jai_base::spawn_compiler_thread(scope, move || {
                while let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
                    work(item);
                }
            });
        }
    });
}

fn check_fidelity(path: &Path, source: &[u8], parsed: &jai_parse::Parsed<'_>) {
    let lexed = &parsed.lexed;
    let tokens = lexed.tokens();
    let mut reconstructed = Vec::with_capacity(source.len());
    for id in tokens.ids() {
        let range = tokens.span(id);
        let gap = &source[reconstructed.len()..range.start as usize];
        reconstructed.extend_from_slice(gap);
        reconstructed.extend_from_slice(lexed.text(id));
        assert_eq!(
            tokens.kind(id) == TokenKind::Eof,
            lexed.text(id).is_empty(),
            "{}",
            path.display()
        );
    }
    assert_eq!(
        tokens.kinds().last(),
        Some(&TokenKind::Eof),
        "{}",
        path.display()
    );
    assert_eq!(reconstructed, source, "{}", path.display());
}

#[test]
#[ignore = "requires JAI_CORPUS_ROOT and JAI_CORPUS_BASELINES"]
fn corpus_test_syntax() {
    let files = corpus_provenance::load_corpus(&corpus_provenance::corpus_root()).files;
    let visited = AtomicUsize::new(0);
    let worker_cap =
        jai_test_support::reserved_worker_cap().expect("resolve bounded corpus worker capacity");
    for_each_syntax_file(&files, worker_cap, |path| {
        let source = fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        check_fidelity(path, &source, &parse(FileId(0), &source));
        visited.fetch_add(1, Ordering::Relaxed);
    });
    assert_eq!(
        visited.load(Ordering::Relaxed),
        files.len(),
        "corpus sweep visited {} of {} selected files",
        visited.load(Ordering::Relaxed),
        files.len()
    );
}

#[test]
fn syntax_pool_observes_reserved_width_and_visits_every_item() {
    use std::sync::Barrier;

    let items = (0..6).collect::<Vec<_>>();
    let barrier = Barrier::new(2);
    let active = AtomicUsize::new(0);
    let maximum = AtomicUsize::new(0);
    let completed = std::sync::Mutex::new(Vec::new());
    for_each_syntax_file(
        &items,
        jai_base::WorkerCap::limited(std::num::NonZeroUsize::new(2).unwrap()),
        |item| {
            let active_now = active.fetch_add(1, Ordering::AcqRel) + 1;
            maximum.fetch_max(active_now, Ordering::AcqRel);
            if *item < 2 {
                barrier.wait();
            }
            completed.lock().unwrap().push(*item);
            active.fetch_sub(1, Ordering::AcqRel);
        },
    );
    let mut completed = completed.into_inner().unwrap();
    completed.sort_unstable();
    assert_eq!(maximum.load(Ordering::Acquire), 2);
    assert_eq!(completed, items);
}

#[test]
fn all_shipped_modules_parse() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../modules");
    let files = corpus_provenance::jai_files(&root);
    // Missing startup inputs must not silently narrow the sweep.
    for required in [
        "Preload/module.jai",
        "Runtime_Support/module.jai",
        "Basic/module.jai",
        "POSIX/module.jai",
        "Basic/Leak_Report.jai",
        "Basic/Memory_Debugger.jai",
        "Basic/Temporary_Storage.jai",
        "Basic/Int128.jai",
        "Runtime_Support_Crash_Handler/module.jai",
    ] {
        assert!(
            files.contains(&root.join(required)),
            "missing startup source {required}"
        );
    }
    let mut failures = 0;
    for (index, path) in files.iter().enumerate() {
        let source = fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        let parsed = parse(
            FileId(u32::try_from(index).expect("module file count")),
            &source,
        );
        check_fidelity(path, &source, &parsed);
        for diag in parsed.diagnostics().take(6) {
            eprintln!(
                "{}:{:?}: [{}] {}",
                path.display(),
                diag.location,
                diag.code,
                diag.message
            );
        }
        failures += parsed.diagnostics().count();
    }
    assert_eq!(failures, 0, "shipped Jai syntax diagnostics");
}

/// A report rather than a pass/fail compatibility claim: external checkouts
/// can contain deliberately malformed fixtures and sources from older Jai eras.
#[test]
#[ignore = "exploratory report over locally provisioned example checkouts"]
fn real_world_examples_parse() {
    let start = Instant::now();
    let root = corpus_provenance::corpus_root();
    let files = corpus_provenance::jai_files(&root);
    let file_limit = sample_limit("RJAI_EXAMPLES_MAX_FILES", 40);
    let diagnostic_limit = sample_limit("RJAI_EXAMPLES_MAX_DIAGNOSTICS", 3);
    eprintln!("example source root: {}", root.display());
    let (mut bytes, mut tokens, mut nodes, mut failing_files, mut diagnostics) = (0, 0, 0, 0, 0);
    let mut buckets = HashMap::new();
    for (index, path) in files.iter().enumerate() {
        let source = fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        let parsed = parse(
            FileId(u32::try_from(index).expect("corpus file count")),
            &source,
        );
        bytes += source.len();
        tokens += parsed.lexed.tokens().len();
        nodes += parsed.tree.node_count();
        let mut file_count = 0;
        for diag in parsed.diagnostics() {
            *buckets
                .entry((diag.code, diag.message.clone()))
                .or_insert(0_usize) += 1;
            if failing_files < file_limit && file_count < diagnostic_limit {
                if file_count == 0 {
                    let shown = path.strip_prefix(&root).expect("example is under its root");
                    eprintln!("{}:", shown.display());
                }
                let offset = diag.location.unwrap().1.start as usize;
                let nearby = &source[offset.saturating_sub(24)..(offset + 72).min(source.len())];
                eprintln!(
                    "  byte {offset} [{}] {} near {:?}",
                    diag.code,
                    diag.message,
                    String::from_utf8_lossy(nearby)
                );
            }
            file_count += 1;
        }
        diagnostics += file_count;
        failing_files += usize::from(file_count != 0);
    }
    eprintln!(
        "{} example files: {failing_files} failing files, {diagnostics} diagnostics, {bytes} bytes, {tokens} tokens, {nodes} nodes; corpus wall time {:?}",
        files.len(),
        start.elapsed()
    );
    if failing_files > file_limit {
        eprintln!(
            "{} additional failing files omitted",
            failing_files - file_limit
        );
    }
    let mut buckets: Vec<_> = buckets.into_iter().collect();
    buckets.sort_unstable_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    for ((code, message), count) in buckets.into_iter().take(12) {
        eprintln!("  {count:>5} [{code}] {message}");
    }
}

fn sample_limit(variable: &str, default: usize) -> usize {
    match std::env::var(variable) {
        Ok(value) => value
            .parse()
            .unwrap_or_else(|_| panic!("{variable} must be a nonnegative integer")),
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => panic!("{variable}: {error}"),
    }
}
