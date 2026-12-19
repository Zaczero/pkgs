//! Reviewed completions retain their denominator across admission and sample changes.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use super::DifferentialMode;
use super::observation::Candidate;

pub(super) fn expected_completions(mode: DifferentialMode) -> BTreeSet<String> {
    let contents = jai_test_support::corpus_provenance::baseline(match mode {
        DifferentialMode::Broad => "expected_broad.tsv",
        DifferentialMode::Default => "expected_default.tsv",
    });
    parse_completions(&contents)
}

fn parse_completions(contents: &str) -> BTreeSet<String> {
    let rows = contents
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .map(str::to_owned)
        .collect::<Vec<_>>();
    for row in &rows {
        let fields = row.split('\t').collect::<Vec<_>>();
        assert!(
            fields.len() == 3
                && !fields[0].is_empty()
                && !fields[1].is_empty()
                && fields[2].parse::<u32>().is_ok(),
            "malformed completion identity: {row:?}"
        );
        assert!(
            Path::new(fields[0])
                .components()
                .all(|part| matches!(part, std::path::Component::Normal(_))),
            "completion path must be corpus-relative: {row:?}"
        );
    }
    assert!(
        rows.windows(2).all(|pair| pair[0] < pair[1]),
        "completion identities must be sorted and unique"
    );
    rows.into_iter().collect()
}

pub(super) fn procedure_identity(name: &str, source_start: u32) -> String {
    format!("{name}\t{source_start}")
}

pub(super) fn file_identity(root: &Path, path: &Path, procedure: &str) -> String {
    format!(
        "{}\t{procedure}",
        path.strip_prefix(root)
            .expect("differential source must be inside corpus")
            .to_str()
            .expect("completion paths must be UTF-8")
    )
}

pub(super) fn candidate_identity(root: &Path, candidate: &Candidate) -> String {
    file_identity(root, &candidate.path, &candidate.identity)
}

pub(super) fn select_sample(
    root: &Path,
    candidates: Vec<Candidate>,
    expected: &BTreeSet<String>,
    bound: usize,
) -> Vec<Candidate> {
    assert!(
        expected.len() <= bound,
        "reviewed completion population exceeds the native sample budget"
    );
    let (mut required, additions): (Vec<_>, Vec<_>) = candidates
        .into_iter()
        .partition(|candidate| expected.contains(&candidate_identity(root, candidate)));
    required.extend(super::observation::select_candidates(
        additions,
        bound - required.len(),
    ));
    required
}

#[derive(Debug)]
pub(super) enum CompletionStatus {
    NotAdmitted(String),
    Admitted,
    NotSelected,
    Excluded(super::native::NativeStageExclusion),
    Disagreement(String),
    Completed,
}

pub(super) fn completion_failures(
    expected: &BTreeSet<String>,
    statuses: &BTreeMap<String, CompletionStatus>,
) -> Vec<String> {
    let mut failures = Vec::new();
    if expected.is_empty() {
        failures.push(
            "completion baseline is empty; review the sorted COMPLETED_IDENTITY rows and populate the mode's expected TSV".into(),
        );
    }
    for identity in expected {
        match statuses.get(identity) {
            Some(CompletionStatus::Completed) => {},
            Some(CompletionStatus::NotAdmitted(reason)) => {
                failures.push(format!("{identity}: not admitted: {reason}"));
            },
            Some(CompletionStatus::Excluded(exclusion)) => failures.push(format!(
                "{identity}: {}: {}",
                exclusion.stage.label(),
                exclusion.reason
            )),
            Some(CompletionStatus::Disagreement(reason)) => {
                failures.push(format!("{identity}: {reason}"));
            },
            Some(status) => failures.push(format!("{identity}: {status:?}")),
            None => failures.push(format!("{identity}: source declaration absent")),
        }
    }
    failures
}

#[test]
fn reviewed_population_requires_each_completion_despite_new_admissions() {
    let expected = parse_completions("# reviewed\na.jai\tfirst\t1\nb.jai\tsecond\t2\n");
    assert_eq!(expected.len(), 2);
    let mut statuses = expected
        .iter()
        .map(|identity| (identity.clone(), CompletionStatus::Completed))
        .collect::<BTreeMap<_, _>>();
    assert!(completion_failures(&expected, &statuses).is_empty());
    let missing = expected.first().unwrap();
    statuses.remove(missing);
    statuses.insert(
        "new.jai\treplacement\t0".into(),
        CompletionStatus::Completed,
    );
    assert_eq!(completion_failures(&expected, &statuses), [format!(
        "{missing}: source declaration absent"
    )]);
}

#[test]
fn required_completion_cannot_be_replaced_by_a_new_completion() {
    let expected = BTreeSet::from(["a.jai\told\t0".into()]);
    let statuses = BTreeMap::from([
        (
            "a.jai\told\t0".into(),
            CompletionStatus::NotAdmitted("requires context".into()),
        ),
        ("b.jai\tnew\t0".into(), CompletionStatus::Completed),
    ]);
    assert_eq!(completion_failures(&expected, &statuses), [
        "a.jai\told\t0: not admitted: requires context"
    ]);
    let restored = BTreeMap::from([("a.jai\told\t0".into(), CompletionStatus::Completed)]);
    assert!(completion_failures(&expected, &restored).is_empty());
}

#[test]
fn empty_completion_baseline_refuses_to_pass() {
    assert!(
        completion_failures(&BTreeSet::new(), &BTreeMap::new())[0]
            .starts_with("completion baseline is empty")
    );
}

#[test]
fn required_completion_retains_native_failure_cause() {
    let expected = BTreeSet::from(["a.jai\told\t0".into()]);
    let statuses = BTreeMap::from([(
        "a.jai\told\t0".into(),
        CompletionStatus::Excluded(super::native::NativeStageExclusion::new(
            super::native::NativeStage::Link,
            "missing writer symbol",
        )),
    )]);
    assert_eq!(completion_failures(&expected, &statuses), [
        "a.jai\told\t0: link: missing writer symbol"
    ]);
}

#[test]
fn required_completion_reports_absence_and_nonselection() {
    let expected = BTreeSet::from(["a.jai\tmissing\t0".into(), "b.jai\told\t0".into()]);
    let statuses = BTreeMap::from([("b.jai\told\t0".into(), CompletionStatus::NotSelected)]);
    assert_eq!(completion_failures(&expected, &statuses), [
        "a.jai\tmissing\t0: source declaration absent",
        "b.jai\told\t0: NotSelected"
    ]);
}

#[test]
fn required_completion_survives_changed_sample_ranking() {
    let root = Path::new("corpus");
    let candidate = |name: &str, outcome| Candidate {
        identity: procedure_identity(name, 0),
        index: 0,
        path: root.join("a.jai"),
        name: name.into(),
        signature: jai_jir::SignatureId(0),
        program: None,
        return_kind: super::observation::NativeReturn::Void,
        arguments: Vec::new(),
        regions: Vec::new(),
        result: super::observation::DiffResult {
            outcome,
            storage: Vec::new(),
            fault: None,
        },
    };
    let expected = BTreeSet::from(["a.jai\told\t0".into()]);
    let selected = select_sample(
        root,
        vec![
            candidate("new", super::observation::VmOutcome::Value(vec![73])),
            candidate("old", super::observation::VmOutcome::Normal),
        ],
        &expected,
        1,
    );
    assert_eq!(selected.len(), 1);
    assert_eq!(candidate_identity(root, &selected[0]), "a.jai\told\t0");
}
