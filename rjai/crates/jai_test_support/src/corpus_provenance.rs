//! Source discovery and committed checkout validation for external corpus tests.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::{fmt, fs};

#[derive(Debug, Eq, PartialEq)]
enum CorpusProvenanceError {
    MissingRoot(PathBuf),
    NonSubmoduleRoot(PathBuf),
    AbsentCheckout(PathBuf),
    MissingGitdir(PathBuf),
    UninitializedSubmodule(PathBuf),
    GitlinkMismatch {
        path: PathBuf,
        expected: String,
        actual: String,
    },
    DirtyTrackedFiles {
        path: PathBuf,
        entry: String,
    },
    UntrackedContents {
        path: PathBuf,
        entry: String,
    },
    MetadataUnavailable {
        path: PathBuf,
        operation: String,
        detail: String,
    },
}

impl fmt::Display for CorpusProvenanceError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        const PROVISION: &str =
            "run `git submodule update --init --recursive examples` in the external superproject";
        match self {
            Self::MissingRoot(path) => write!(
                formatter,
                "required corpus root is absent at {}; {PROVISION}",
                path.display()
            ),
            Self::NonSubmoduleRoot(path) => write!(
                formatter,
                "corpus root {} is a local directory, expected committed submodules underneath it",
                path.display()
            ),
            Self::AbsentCheckout(path) => write!(
                formatter,
                "gitlink checkout is absent at {}; {PROVISION}",
                path.display()
            ),
            Self::MissingGitdir(path) => write!(
                formatter,
                "gitlink checkout {} has no Git metadata; {PROVISION}",
                path.display()
            ),
            Self::UninitializedSubmodule(path) => write!(
                formatter,
                "gitlink checkout {} has Git metadata but no initialized commit; {PROVISION}",
                path.display()
            ),
            Self::GitlinkMismatch {
                path,
                expected,
                actual,
            } => write!(
                formatter,
                "gitlink checkout {} is at {}, but the superproject pins {}; checkout the pinned revision",
                path.display(),
                actual,
                expected
            ),
            Self::DirtyTrackedFiles { path, entry } => write!(
                formatter,
                "gitlink checkout {} has modified or staged tracked files ({entry}); restore or commit the checkout before running the corpus",
                path.display()
            ),
            Self::UntrackedContents { path, entry } => write!(
                formatter,
                "gitlink checkout {} contains untracked content ({entry}); remove it or add it to the submodule before running the corpus",
                path.display()
            ),
            Self::MetadataUnavailable {
                path,
                operation,
                detail,
            } => write!(
                formatter,
                "could not inspect Git metadata for {} during {operation}: {detail}; {PROVISION}",
                path.display()
            ),
        }
    }
}

/// A complete source population and its reviewed parser eligibility counts.
pub struct Corpus {
    pub files: Vec<PathBuf>,
    pub eligible_files: usize,
    pub eligible_projects: usize,
}

pub fn corpus_root() -> PathBuf {
    let root = PathBuf::from(
        std::env::var_os("JAI_CORPUS_ROOT")
            .expect("set JAI_CORPUS_ROOT to the external superproject's examples directory"),
    );
    assert!(root.is_absolute(), "JAI_CORPUS_ROOT must be absolute");
    root
}

pub fn baseline(name: &str) -> String {
    let directory = std::env::var_os("JAI_CORPUS_BASELINES")
        .expect("set JAI_CORPUS_BASELINES to the directory of reviewed corpus baselines");
    let path = Path::new(&directory).join(name);
    assert!(path.is_absolute(), "JAI_CORPUS_BASELINES must be absolute");
    fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()))
}

/// The file count applies to the whole corpus, before any differential sampling.
pub fn load_corpus(root: &Path) -> Corpus {
    let nested = validate_corpus_root(root).unwrap_or_else(|error| panic!("{error}"));
    let files = corpus_files(root, nested, &baseline("exclusions.txt"));
    let counts = baseline("counts.tsv");
    let fields: [&str; 3] = counts
        .trim_end_matches(['\r', '\n'])
        .split('\t')
        .collect::<Vec<_>>()
        .try_into()
        .expect(
            "counts.tsv requires tab-separated total files, eligible files and eligible projects",
        );
    let [total, eligible_files, eligible_projects] = fields.map(|field| {
        field
            .parse::<usize>()
            .expect("counts.tsv requires unsigned counts")
    });
    assert_eq!(files.len(), total, "incomplete or changed corpus");
    Corpus {
        files,
        eligible_files,
        eligible_projects,
    }
}

fn corpus_files(root: &Path, mut excluded: BTreeSet<PathBuf>, exclusions: &str) -> Vec<PathBuf> {
    for directory in exclusions.lines().filter(|line| !line.is_empty()) {
        assert!(
            Path::new(directory)
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_))),
            "expected corpus-relative directory: {directory}"
        );
        excluded.insert(root.join(directory));
    }
    discover(root, &excluded, true)
}

/// Discover regular sources without following symlinks or entering Git metadata.
pub fn jai_files(root: &Path) -> Vec<PathBuf> {
    discover(root, &BTreeSet::new(), false)
}

fn discover(root: &Path, excluded: &BTreeSet<PathBuf>, follow_links: bool) -> Vec<PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        let entries =
            fs::read_dir(&dir).unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
        for entry in entries {
            let entry = entry.unwrap_or_else(|error| panic!("{}: {error}", dir.display()));
            let path = entry.path();
            let mut ty = entry
                .file_type()
                .unwrap_or_else(|error| panic!("{}: {error}", path.display()));
            if follow_links && ty.is_symlink() {
                match fs::metadata(&path) {
                    Ok(metadata) => ty = metadata.file_type(),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(error) => panic!("{}: {error}", path.display()),
                }
            }
            if ty.is_dir() {
                if entry.file_name() != ".git" && !excluded.contains(&path) {
                    pending.push(path);
                }
            } else if ty.is_file() && path.extension().is_some_and(|ext| ext == "jai") {
                files.push(path);
            }
        }
    }
    assert!(!files.is_empty(), "no Jai sources under {}", root.display());
    files.sort_unstable();
    files
}

struct Gitlink {
    path: PathBuf,
    commit: String,
}

/// Verify the committed gitlinks below `root` and every nested submodule they contain.
///
/// The parent tree is read from its committed `HEAD`, not its mutable index. This makes a
/// staged gitlink update observable as a mismatch instead of silently changing the expected pin.
fn validate_corpus_root(root: &Path) -> Result<BTreeSet<PathBuf>, CorpusProvenanceError> {
    let repository = root
        .parent()
        .expect("examples root has a repository parent");
    let metadata = match fs::metadata(root) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            return Err(CorpusProvenanceError::MissingRoot(root.to_owned()));
        },
        Err(error) => {
            return Err(metadata_error(
                root,
                "inspecting corpus root",
                error.to_string(),
            ));
        },
    };
    if !metadata.is_dir() {
        return Err(CorpusProvenanceError::NonSubmoduleRoot(root.to_owned()));
    }

    let relative_root = root.strip_prefix(repository).unwrap();
    let mut pending = gitlinks(repository, Some(relative_root), root)?;
    if pending.is_empty() {
        return Err(CorpusProvenanceError::NonSubmoduleRoot(root.to_owned()));
    }

    let mut nested = BTreeSet::new();
    while let Some(gitlink) = pending.pop() {
        verify_checkout(&gitlink)?;
        let mut children = gitlinks(&gitlink.path, None, &gitlink.path)?;
        if children.is_empty() {
            continue;
        }
        nested.extend(children.iter().map(|child| child.path.clone()));
        // A publisher that marks a submodule `update = none` keeps it out of
        // recursive checkouts. Exclude its path but do not require a checkout.
        let unpopulated = publisher_unpopulated_gitlinks(&gitlink.path)?;
        children.retain(|child| !unpopulated.contains(&child.path));
        pending.extend(children);
    }
    Ok(nested)
}

/// The gitlinks that `repository`'s committed `.gitmodules` declares `update = none`.
fn publisher_unpopulated_gitlinks(
    repository: &Path,
) -> Result<BTreeSet<PathBuf>, CorpusProvenanceError> {
    let output = git_for_checkout(repository)
        .args([
            "config",
            "--blob",
            "HEAD:.gitmodules",
            "--get-regexp",
            r"^submodule\..*\.(path|update)$",
        ])
        .output()
        .map_err(|error| metadata_error(repository, "reading .gitmodules", error.to_string()))?;
    // Exit 1 means no matching key, and a checkout without `.gitmodules` has none.
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        if output.status.code() == Some(1) || stderr.contains("HEAD:.gitmodules") {
            return Ok(BTreeSet::new());
        }
        return Err(metadata_error(
            repository,
            "reading .gitmodules",
            stderr.trim().to_owned(),
        ));
    }
    let mut paths = std::collections::BTreeMap::new();
    let mut skipped = BTreeSet::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let Some((key, value)) = line.split_once(' ') else {
            continue;
        };
        if let Some(name) = key.strip_suffix(".path") {
            paths.insert(name.to_owned(), value.to_owned());
        } else if let Some(name) = key.strip_suffix(".update")
            && value == "none"
        {
            skipped.insert(name.to_owned());
        }
    }
    Ok(skipped
        .iter()
        .filter_map(|name| paths.get(name))
        .map(|path| repository.join(path))
        .collect())
}

fn gitlinks(
    repository: &Path,
    prefix: Option<&Path>,
    display_path: &Path,
) -> Result<Vec<Gitlink>, CorpusProvenanceError> {
    let mut command = git_for_checkout(repository);
    command.args(["ls-tree", "-r", "-z", "HEAD", "--"]);
    if let Some(prefix) = prefix.filter(|prefix| !prefix.as_os_str().is_empty()) {
        command.arg(prefix);
    }
    let output = command.output().map_err(|error| {
        metadata_error(
            display_path,
            "listing committed gitlinks",
            error.to_string(),
        )
    })?;
    if !output.status.success() {
        return Err(metadata_error(
            display_path,
            "listing committed gitlinks",
            String::from_utf8_lossy(&output.stderr).trim().to_owned(),
        ));
    }

    let mut result = Vec::new();
    for record in output
        .stdout
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
    {
        let Some(separator) = record.iter().position(|byte| *byte == b'\t') else {
            continue;
        };
        let metadata = String::from_utf8_lossy(&record[..separator]);
        let mut fields = metadata.split_whitespace();
        if fields.next() != Some("160000") || fields.next() != Some("commit") {
            continue;
        }
        let Some(commit) = fields.next() else {
            continue;
        };
        let relative = String::from_utf8_lossy(&record[separator + 1..]);
        result.push(Gitlink {
            path: repository.join(relative.as_ref()),
            commit: commit.to_owned(),
        });
    }
    Ok(result)
}

/// Anchor Git to the physical checkout instead of its persisted `core.worktree`.
fn git_for_checkout(repository: &Path) -> Command {
    let mut command = Command::new("git");
    command
        .env("GIT_OPTIONAL_LOCKS", "0")
        .current_dir(repository)
        .args(["--git-dir=.git", "--work-tree=."]);
    command
}

/// One `git status` answers every per-checkout question: its HEAD, tracked
/// changes against HEAD (staged or not, including a nested gitlink at the wrong
/// commit), and untracked or ignored content. Nested checkouts are verified in
/// their own turn, so their contents are not inspected from the parent.
fn verify_checkout(gitlink: &Gitlink) -> Result<(), CorpusProvenanceError> {
    let path = &gitlink.path;
    if !path
        .try_exists()
        .map_err(|error| metadata_error(path, "inspecting checkout", error.to_string()))?
    {
        return Err(CorpusProvenanceError::AbsentCheckout(path.clone()));
    }
    let gitdir = path.join(".git");
    match jai_base::if_present(fs::symlink_metadata(&gitdir)) {
        Ok(Some(_)) => {},
        Ok(None) => return Err(CorpusProvenanceError::MissingGitdir(path.clone())),
        Err(error) => {
            return Err(metadata_error(
                &gitdir,
                "inspecting gitdir",
                error.to_string(),
            ));
        },
    }
    let status = git_for_checkout(path)
        .args([
            "--no-optional-locks",
            "status",
            "--porcelain=v2",
            "--branch",
            "-z",
            "--untracked-files=normal",
            "--ignored=traditional",
            "--ignore-submodules=dirty",
        ])
        .output()
        .map_err(|error| metadata_error(path, "reading checkout status", error.to_string()))?;
    if !status.status.success() {
        return Err(CorpusProvenanceError::MissingGitdir(path.clone()));
    }

    let mut head = None;
    let mut tracked = None;
    let mut untracked = None;
    let mut records = status
        .stdout
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty());
    while let Some(record) = records.next() {
        let text = String::from_utf8_lossy(record);
        if let Some(oid) = text.strip_prefix("# branch.oid ") {
            head = Some(oid.to_owned());
        } else if let Some(entry) = text.strip_prefix("? ").or_else(|| text.strip_prefix("! ")) {
            untracked.get_or_insert_with(|| entry.to_owned());
        } else if !text.starts_with('#') {
            // Tracked records end in a path after a kind-specific number of fields, and a
            // rename's source path follows as a record of its own.
            let fields = match text.as_bytes().first() {
                Some(b'2') => {
                    records.next();
                    10
                },
                Some(b'u') => 11,
                _ => 9,
            };
            let entry = text.splitn(fields, ' ').nth(fields - 1).unwrap_or(&text);
            tracked.get_or_insert_with(|| entry.to_owned());
        }
    }

    let actual = head.ok_or_else(|| {
        metadata_error(
            path,
            "reading checkout status",
            "status reported no HEAD".into(),
        )
    })?;
    if actual == "(initial)" {
        return Err(CorpusProvenanceError::UninitializedSubmodule(path.clone()));
    }
    if actual != gitlink.commit {
        return Err(CorpusProvenanceError::GitlinkMismatch {
            path: path.clone(),
            expected: gitlink.commit.clone(),
            actual,
        });
    }
    if let Some(entry) = tracked {
        return Err(CorpusProvenanceError::DirtyTrackedFiles {
            path: path.clone(),
            entry,
        });
    }
    if let Some(entry) = untracked {
        return Err(CorpusProvenanceError::UntrackedContents {
            path: path.clone(),
            entry,
        });
    }
    Ok(())
}

fn metadata_error(path: &Path, operation: &str, detail: String) -> CorpusProvenanceError {
    CorpusProvenanceError::MetadataUnavailable {
        path: path.to_owned(),
        operation: operation.into(),
        detail,
    }
}

#[cfg(test)]
#[allow(clippy::disallowed_methods, reason = "test fixture path assertions")]
mod tests {
    use std::collections::BTreeSet;
    use std::fs;
    use std::path::Path;
    use std::process::Command;

    use super::{corpus_files, publisher_unpopulated_gitlinks};
    use crate::TestRoot;

    #[test]
    fn missing_complete_corpus_names_its_provisioning_command() {
        let fixture = TestRoot::new("missing-corpus");
        let error = super::validate_corpus_root(&fixture.join("examples")).unwrap_err();
        assert!(matches!(
            error,
            super::CorpusProvenanceError::MissingRoot(_)
        ));
        assert!(
            error
                .to_string()
                .contains("git submodule update --init --recursive examples")
        );
    }

    #[test]
    fn only_update_none_submodules_are_publisher_unpopulated() {
        let fixture = TestRoot::new("corpus-update-none");
        let repository = fixture.join("checkout");
        fs::create_dir_all(&repository).unwrap();
        let git = |arguments: &[&str]| {
            let status = Command::new("git")
                .arg("-C")
                .arg(&repository)
                .args([
                    "-c",
                    "user.name=t",
                    "-c",
                    "user.email=t@t",
                    "-c",
                    "commit.gpgsign=false",
                ])
                .args(arguments)
                .status()
                .unwrap();
            assert!(status.success(), "git {arguments:?}");
        };
        git(&["init", "-q"]);
        assert!(
            publisher_unpopulated_gitlinks(&repository)
                .unwrap()
                .is_empty()
        );
        fs::write(
            repository.join(".gitmodules"),
            "[submodule \"prebuilt\"]\n\tpath = lib/prebuilt\n\turl = https://example.invalid/a\n\tupdate = none\n\
             [submodule \"source\"]\n\tpath = modules/source\n\turl = https://example.invalid/b\n\tupdate = checkout\n\
             [submodule \"plain\"]\n\tpath = modules/plain\n\turl = https://example.invalid/c\n",
        )
        .unwrap();
        git(&["add", ".gitmodules"]);
        git(&["commit", "-q", "-m", "modules"]);

        let stale_worktree = fixture
            .join("retired-checkout")
            .to_string_lossy()
            .into_owned();
        assert!(!Path::new(&stale_worktree).exists());
        git(&["config", "core.worktree", &stale_worktree]);

        assert_eq!(
            publisher_unpopulated_gitlinks(&repository).unwrap(),
            BTreeSet::from([repository.join("lib/prebuilt")])
        );
    }

    #[test]
    fn corpus_excludes_parser_fixtures_but_keeps_adjacent_jai_sources() {
        let fixture = TestRoot::new("corpus-parser-fixtures");
        let root = fixture.join("examples");
        let parser = root.join("reader");
        for path in [
            parser.join("tests/fixture.jai"),
            parser.join("vendor/main.jai"),
            parser.join(".git/ignored.jai"),
            parser.join("tests-old/neighbor.jai"),
            parser.join("src/parser.jai"),
            root.join("editor/server/main.jai"),
        ] {
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, b"main :: () {}\n").unwrap();
        }

        assert_eq!(
            corpus_files(
                &root,
                BTreeSet::from([root.join("reader/vendor")]),
                "reader/tests\n"
            ),
            [
                root.join("editor/server/main.jai"),
                parser.join("src/parser.jai"),
                parser.join("tests-old/neighbor.jai"),
            ]
        );
    }
}
