//! Rank repairs for an unresolved name at the public diagnostic boundary.

use jai_session::{CheckResult, SessionConfig, Target, check_entry};

use super::{Scratch, stock_metaprogram_config};

fn assert_help(result: &CheckResult, name: &str, expected: &[&str]) {
    let report = result.diagnostic_report().unwrap();
    let message = format!("undeclared name {name}");
    let group = report
        .groups()
        .iter()
        .find(|group| group.primary.diagnostic.message == message)
        .unwrap_or_else(|| panic!("expected {message}: {:?}", result.diagnostics()));
    let help: Vec<_> = group
        .related
        .iter()
        .filter(|record| record.diagnostic.is_help)
        .map(|record| record.diagnostic.message.as_str())
        .collect();
    assert_eq!(help, expected, "{:?}", result.diagnostics());
}

#[test]
fn lava_fountain_calls_suggest_math_instead_of_min() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        target: Target::Wasm64,
        ..stock_metaprogram_config()
    };
    let source = r#"#import "Basic";
        main :: () {
            particles: [120] struct { vx, vy: float; };
            for *p, i: particles {
                p.vx = 0.85 * sin(cast(float) (i * 37));
                p.vy = 1.0 + 0.25 * cos(cast(float) i);
            }
        }"#;
    let result = check_entry(&scratch.file("main.jai", source), &config).unwrap();
    assert_eq!(result.diagnostic_report().unwrap().groups().len(), 2);
    for name in ["sin", "cos"] {
        assert_help(&result, name, &[&format!(
            "`{name}` is exported by module `Math`; add `#import \"Math\";`"
        )]);
    }
}

#[test]
fn exact_qualifications_outrank_spelling_but_tied_aliases_do_not_guess() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        module_dirs: vec![scratch.path().to_owned()],
        ..SessionConfig::default()
    };
    let check = |imports: &str| {
        let source = format!(
            r#"{imports}
            print :: (x: int) #no_context {{}}
            main :: () #no_context {{ paint(1); }}"#
        );
        check_entry(&scratch.file("main.jai", &source), &config).unwrap()
    };
    assert_help(&check(""), "paint", &["did you mean `print`?"]);
    scratch.file("Canvas.jai", "paint :: (x: int) #no_context {}");
    assert_help(&check(r#"C :: #import "Canvas";"#), "paint", &[
        "use `C.paint`",
    ]);
    assert_help(
        &check(r#"C :: #import "Canvas"; D :: #import "Canvas";"#),
        "paint",
        &[],
    );

    // The exact name alone isn't enough: this export cannot take one argument.
    scratch.file("Canvas.jai", "paint :: (x: int, y: int) #no_context {}");
    assert_help(&check(""), "paint", &["did you mean `print`?"]);
}

#[test]
fn spinning_donut_reports_both_return_values() {
    let scratch = Scratch::new();
    let config = SessionConfig {
        target: Target::Wasm64,
        ..stock_metaprogram_config()
    };
    let source = r#"#import "Basic";
        circle :: (angle: float) -> float, float {
            return cos(angle), sin(angle);
        }
        main :: () { x, y := circle(1.0); }"#;
    let result = check_entry(&scratch.file("main.jai", source), &config).unwrap();
    assert_eq!(result.diagnostic_report().unwrap().groups().len(), 2);
    for name in ["cos", "sin"] {
        assert_help(&result, name, &[&format!(
            "`{name}` is exported by module `Math`; add `#import \"Math\";`"
        )]);
    }
}
