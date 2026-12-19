//! Corpus file population and the parser-driven, project-balanced file sample.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) fn corpus_project_name(corpus_root: &Path, path: &Path) -> String {
    path.strip_prefix(corpus_root)
        .ok()
        .and_then(|path| path.components().next())
        .map(|component| component.as_os_str().to_string_lossy().into_owned())
        .unwrap_or_else(|| "<unknown>".into())
}

fn parallel_filter_map<T, R, F>(items: &[T], worker_cap: jai_base::WorkerCap, work: F) -> Vec<R>
where
    T: Sync,
    R: Send,
    F: Fn(&T) -> Option<R> + Sync,
{
    if items.is_empty() {
        return Vec::new();
    }
    let workers = worker_cap.workers_for(items.len(), None);
    let next = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let parsers = (0..workers)
            .map(|_| {
                let work = &work;
                let next = &next;
                jai_base::spawn_compiler_thread(scope, move || {
                    let mut selected = Vec::new();
                    while let Some(item) = items.get(next.fetch_add(1, Ordering::Relaxed)) {
                        if let Some(result) = work(item) {
                            selected.push(result);
                        }
                    }
                    selected
                })
            })
            .collect::<Vec<_>>();
        parsers
            .into_iter()
            .flat_map(|parser| parser.join().expect("corpus parser panicked"))
            .collect()
    })
}

pub(super) fn account_sampled_file_projects(
    files: &[(usize, PathBuf)],
    eligible_projects: usize,
    corpus_root: &Path,
) -> BTreeMap<String, usize> {
    let distinct_paths = files
        .iter()
        .map(|(_, path)| path)
        .collect::<BTreeSet<_>>()
        .len();
    assert!(
        distinct_paths == files.len(),
        "project-balanced selection must not duplicate files"
    );

    let mut project_files = BTreeMap::new();
    for (_, path) in files {
        *project_files
            .entry(corpus_project_name(corpus_root, path))
            .or_default() += 1;
    }
    assert!(
        project_files.len() == eligible_projects,
        "the first selection round must represent every qualifying project"
    );
    project_files
}

/// Only declaration and procedure modifiers set this procedure's ABI: a
/// modifier inside a callback parameter does not make its caller an entry.
pub(super) fn syntax_has_differential_entry(source: &[u8]) -> bool {
    use jai_parse::{NodeView as V, TokenKind as K};
    fn candidate(parsed: &jai_parse::Parsed<'_>, declaration: jai_parse::DeclSyntax) -> bool {
        let tree = &parsed.tree;
        let tokens = parsed.lexed.tokens();
        let mut values = tree.list(declaration.values);
        let Some(value) = values.next() else {
            return false;
        };
        if values.next().is_some() {
            return false;
        }
        let V::Procedure { signature, .. } = tree.node(value) else {
            return false;
        };
        if signature.body.is_none() || tree.list(signature.results).len() != 1 {
            return false;
        }
        let defaulted = |id| matches!(tree.node(id), V::Declaration { declaration, .. } if !declaration.values.is_empty());
        if !tree.list(signature.params).all(defaulted) {
            return false;
        }
        let generic = |id| {
            tokens
                .ids_in(tree.span(id))
                .any(|t| matches!(tokens.kind(t), K::Dollar | K::DollarDollar))
        };
        if tree
            .list(signature.params)
            .chain(tree.list(signature.results))
            .any(generic)
        {
            return false;
        }
        let mut native = false;
        for id in tree
            .list(declaration.modifiers)
            .chain(tree.list(signature.modifiers))
        {
            if let V::Directive { token, .. } = tree.node(id) {
                match tokens.kind(token) {
                    // An expansion is instantiated at its use site, not a
                    // standalone procedure with an independently callable body.
                    K::DirExpand => return false,
                    K::DirNoContext | K::DirCCall => native = true,
                    _ => {},
                }
            }
        }
        native
    }
    let parsed = jai_parse::parse_outline(jai_base::FileId(0), source);
    parsed.tree.nodes().any(|(_,node)| matches!(node, V::Declaration {declaration,..} if candidate(&parsed,declaration)))
}

/// Whether `source` spells a directive `syntax_has_differential_entry` can accept.
/// Both kinds are lexed only from these exact token texts, and a token's text is a slice
/// of its source, so a file without either spelling cannot qualify.
fn mentions_native_entry_directive(source: &[u8]) -> bool {
    source.iter().enumerate().any(|(at, byte)| {
        *byte == b'#' && {
            let rest = &source[at..];
            rest.starts_with(b"#no_context") || rest.starts_with(b"#c_call")
        }
    })
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RankedCorpusFile {
    index: usize,
    path: PathBuf,
    source_bytes: u64,
    relative_path: PathBuf,
}

fn project_balanced_sample(
    mut project_entries: BTreeMap<String, Vec<RankedCorpusFile>>,
    bound: usize,
) -> Vec<RankedCorpusFile> {
    if bound == 0 || project_entries.is_empty() {
        return Vec::new();
    }
    assert!(
        bound >= project_entries.len(),
        "selection bound {bound} cannot represent all {} eligible projects",
        project_entries.len()
    );
    assert!(
        project_entries.values().all(|entries| !entries.is_empty()),
        "every eligible project must have at least one file"
    );

    for entries in project_entries.values_mut() {
        entries.sort_by(|left, right| {
            left.source_bytes
                .cmp(&right.source_bytes)
                .then_with(|| left.relative_path.cmp(&right.relative_path))
        });
    }

    let total_files = project_entries.values().map(Vec::len).sum::<usize>();
    let mut selected = Vec::with_capacity(bound.min(total_files));
    for entries in project_entries.values() {
        selected.push(entries[0].clone());
    }
    let mut round = 1;
    while selected.len() < bound {
        let mut added = false;
        for entries in project_entries.values() {
            if selected.len() >= bound {
                break;
            }
            if let Some(entry) = entries.get(round) {
                selected.push(entry.clone());
                added = true;
            }
        }
        if !added {
            break;
        }
        round += 1;
    }
    if bound <= total_files {
        assert_eq!(
            selected.len(),
            bound,
            "project-balanced selection exhausted before reaching its bound"
        );
    }
    selected
}

/// Return the deterministic file population that can contain a native entry.
///
/// The standalone startup can only call a source procedure without Jai's
/// implicit context (`#no_context`) or with the C ABI (`#c_call`). Parse each
/// corpus file first so comments and strings cannot act as declarations. Keep
/// one cheapest representative per project, then fill the file budget in
/// deterministic project rounds; `scan_file` remains authoritative for
/// procedure admission.
pub(super) fn differential_file_sample(
    corpus_root: &Path,
    all_files: Vec<(usize, PathBuf)>,
    bound: usize,
    worker_cap: jai_base::WorkerCap,
) -> (usize, usize, Vec<(usize, PathBuf)>) {
    // Files are independent. Keep each parse on a compiler-sized stack and
    // obey the enclosing differential test's worker cap.
    let mut files = parallel_filter_map(&all_files, worker_cap, |(index, path)| {
        let source = fs::read(path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
        (mentions_native_entry_directive(&source) && syntax_has_differential_entry(&source))
            .then(|| (*index, path.clone()))
    });
    files.sort_unstable_by_key(|(index, _)| *index);
    let potential_files = files.len();
    let mut project_files = BTreeMap::<String, Vec<RankedCorpusFile>>::new();
    for (index, path) in files {
        let source_bytes = fs::metadata(&path)
            .unwrap_or_else(|error| panic!("{}: {error}", path.display()))
            .len();
        let relative_path = path
            .strip_prefix(corpus_root)
            .unwrap_or_else(|_| panic!("{} is outside the corpus root", path.display()))
            .to_owned();
        let project = corpus_project_name(corpus_root, &path);
        project_files
            .entry(project)
            .or_default()
            .push(RankedCorpusFile {
                index,
                path,
                source_bytes,
                relative_path,
            });
    }
    let eligible_projects = project_files.len();
    let selected = project_balanced_sample(project_files, bound);
    assert_eq!(
        selected.len(),
        bound.min(potential_files),
        "project-balanced corpus selection did not fill its bound"
    );
    let aggregate_source_bytes = selected.iter().map(|file| file.source_bytes).sum::<u64>();
    let max_source_bytes = selected
        .iter()
        .map(|file| file.source_bytes)
        .max()
        .unwrap_or(0);
    let selected_files = selected
        .into_iter()
        .map(|file| (file.index, file.path))
        .collect::<Vec<_>>();
    println!(
        "Project-balanced production selection: files={} projects={} aggregate_source_bytes={} max_source_bytes={}",
        selected_files.len(),
        eligible_projects,
        aggregate_source_bytes,
        max_source_bytes
    );
    (potential_files, eligible_projects, selected_files)
}

#[test]
fn syntax_differential_entry_requires_concrete_executable_observable_procedure() {
    let parse_entry = syntax_has_differential_entry;

    assert!(parse_entry(
        b"entry :: inline () -> s32 #must #no_context {return 1;}"
    ));
    assert!(!parse_entry(
        b"macro :: () -> s32 #expand #no_context {return 1;}"
    ));
    assert!(
        !parse_entry(b"declaration :: () -> s32 #no_context;"),
        "an ABI declaration without a body must not select the file"
    );
    assert!(
        !parse_entry(b"#no_context\nrequired :: (value: s32) -> s32 { return value; }"),
        "a procedure with a required parameter must not select the file"
    );
    assert!(
        parse_entry(b"#no_context\nbraced :: () -> s32 { return 7; }"),
        "a zero-parameter braced procedure must select the file"
    );
    assert!(
        parse_entry(b"#c_call\narrow :: () -> s32 => 7;"),
        "a zero-parameter arrow procedure must select the file"
    );
    assert!(
        parse_entry(b"defaulted :: (value: s32 = 7) -> s32 #no_context { return value; }"),
        "a procedure whose parameters all have defaults must select the file"
    );
    assert!(
        !parse_entry(
            b"#no_context\ngeneric :: ($T: Type = s32, value: $T = 7) -> s32 { return 0; }"
        ),
        "generic binders and references must not select the file"
    );
    assert!(
        !parse_entry(b"#no_context\nvoid :: () {}"),
        "a procedure without a return role must not select the file"
    );
    assert!(
        !parse_entry(b"#no_context\nmultiple :: () -> (left: s32, right: s32) {}"),
        "a procedure with multiple return roles must not select the file"
    );
}

#[test]
fn differential_parser_pool_observes_width_and_completes_every_item() {
    let items = (0..6).collect::<Vec<_>>();
    let barrier = std::sync::Barrier::new(2);
    let active = AtomicUsize::new(0);
    let maximum = AtomicUsize::new(0);
    let selected = parallel_filter_map(
        &items,
        jai_base::WorkerCap::limited(std::num::NonZeroUsize::new(2).unwrap()),
        |item| {
            let active_now = active.fetch_add(1, Ordering::AcqRel) + 1;
            maximum.fetch_max(active_now, Ordering::AcqRel);
            if *item < 2 {
                barrier.wait();
            }
            active.fetch_sub(1, Ordering::AcqRel);
            Some(*item)
        },
    );
    let mut selected = selected;
    selected.sort_unstable();
    assert_eq!(maximum.load(Ordering::Acquire), 2);
    assert_eq!(selected, items);
}

#[test]
fn project_balanced_sampler_orders_costs_and_preserves_production_accounting() {
    let file = |index, source_bytes, relative_path| RankedCorpusFile {
        index,
        path: PathBuf::from(relative_path),
        source_bytes,
        relative_path: PathBuf::from(relative_path),
    };
    let projects = BTreeMap::from([
        ("alpha".to_owned(), vec![
            file(2, 100, "alpha/z.jai"),
            file(1, 10, "alpha/b.jai"),
            file(0, 10, "alpha/a.jai"),
        ]),
        ("bravo".to_owned(), vec![
            file(4, 6, "bravo/b.jai"),
            file(3, 5, "bravo/a.jai"),
        ]),
        ("charlie".to_owned(), vec![file(5, 1, "charlie/a.jai")]),
        ("delta".to_owned(), vec![file(6, 7, "delta/a.jai")]),
    ]);
    let selected = project_balanced_sample(projects.clone(), 6);
    assert_eq!(
        selected.iter().map(|file| file.index).collect::<Vec<_>>(),
        vec![0, 3, 5, 6, 1, 4],
        "selection must take every cheapest file, then round-robin the next costs"
    );
    assert_eq!(
        selected,
        project_balanced_sample(projects, 6),
        "cost and path ties must remain deterministic"
    );
    assert_eq!(
        selected[4..]
            .iter()
            .map(|file| file.index)
            .collect::<Vec<_>>(),
        vec![1, 4],
        "the second round must stay project-balanced instead of globally cheapest"
    );

    let corpus_root = Path::new("synthetic-corpus");
    let synthetic_selection = selected
        .iter()
        .map(|file| (file.index, corpus_root.join(&file.relative_path)))
        .collect::<Vec<_>>();
    let selected_projects = account_sampled_file_projects(&synthetic_selection, 4, corpus_root);
    assert_eq!(
        selected_projects,
        BTreeMap::from([
            ("alpha".to_owned(), 2),
            ("bravo".to_owned(), 2),
            ("charlie".to_owned(), 1),
            ("delta".to_owned(), 1),
        ]),
        "synthetic selection accounting must retain each selected project and file count"
    );
}

fn assert_sample_accounting_panics_with(
    files: &[(usize, PathBuf)],
    eligible_projects: usize,
    expected_reason: &str,
) {
    let corpus_root = Path::new("synthetic-corpus");
    let payload = match std::panic::catch_unwind(|| {
        account_sampled_file_projects(files, eligible_projects, corpus_root)
    }) {
        Ok(_) => panic!("malformed sample must be rejected"),
        Err(payload) => payload,
    };
    let reason = payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str));
    assert_eq!(reason, Some(expected_reason));
}

#[test]
fn sampled_file_project_accounting_rejects_duplicate_paths() {
    let files = vec![
        (0, PathBuf::from("synthetic-corpus/alpha/a.jai")),
        (1, PathBuf::from("synthetic-corpus/alpha/a.jai")),
    ];
    assert_sample_accounting_panics_with(
        &files,
        1,
        "project-balanced selection must not duplicate files",
    );
}

#[test]
fn sampled_file_project_accounting_rejects_missing_eligible_project() {
    let files = vec![(0, PathBuf::from("synthetic-corpus/alpha/a.jai"))];
    assert_sample_accounting_panics_with(
        &files,
        2,
        "the first selection round must represent every qualifying project",
    );
}
