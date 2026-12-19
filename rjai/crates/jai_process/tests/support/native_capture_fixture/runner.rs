use super::*;
#[path = "runner/observation.rs"]
mod observation;
#[path = "runner/startup.rs"]
mod startup;

pub(in crate::native::capture) fn process_entry(
    entry: &str,
    runner_case: fn(&mut RunnerContext) -> RunnerObservation,
) {
    let result = match std::env::var(ROLE).as_deref() {
        Ok("guardian") => guardian_main(),
        Ok("runner") => runner_main(entry, runner_case),
        Ok("helper") => helper_main(),
        other => Err(format!("unexpected native capture fixture role {other:?}")),
    };
    if let Err(error) = result {
        panic!("native capture fixture: {error}");
    }
}

pub(super) fn runner_main(
    entry: &str,
    runner_case: fn(&mut RunnerContext) -> RunnerObservation,
) -> Result<(), String> {
    let root = PathBuf::from(fixture_env(ROOT)?);
    let socket_path = PathBuf::from(fixture_env(GUARDIAN_SOCKET)?);
    let case = fixture_env(CASE)?;
    let run_id = fixture_env(RUN_ID)?;
    let startup_deadline = Instant::now() + CONTROLLER_READY;
    let mut control = manager::connect_private_socket(&socket_path, startup_deadline)
        .map_err(|failure| failure.detail)?;
    let mut hello = Encoder::default();
    hello.string(&run_id)?;
    hello.u32(std::process::id());
    write_frame(
        &mut control,
        Frame {
            kind: RUNNER_HELLO,
            payload: hello.0,
        },
        startup_deadline,
        FixturePhase::RunnerStartup,
        None,
    )
    .map_err(|failure| failure.detail)?;
    let (prepared, receipt) = capture_custody::prepare(&run_id);
    let mut context = RunnerContext {
        case,
        root,
        run_id,
        entry: entry.to_owned(),
        control,
        deadline: Instant::now() + FIXTURE_DEADLINE - Duration::from_secs(3),
        prepared: Some(prepared),
        receipt,
        admission: HelperAdmission::NotRequested,
        pending_owned: None,
        helper_startup_requested: false,
        startup_failure_observation: None,
        startup_failure: None,
        descendant_error: None,
    };
    let observation = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        runner_case(&mut context)
    })) {
        Ok(observation) => observation,
        Err(_) => RunnerObservation::not_observed("runner case panicked before reporting"),
    };
    context.finish(&observation)
}

pub(super) fn guardian_main() -> Result<(), String> {
    guardian::run()
}

pub struct RunnerContext {
    pub case: String,
    pub root: PathBuf,
    run_id: String,
    entry: String,
    control: UnixStream,
    deadline: Instant,
    prepared: Option<capture_custody::PreparedCaptureReceipt>,
    receipt: capture_custody::ReceiptReader,
    admission: HelperAdmission,
    pending_owned: Option<super::NativeChild>,
    helper_startup_requested: bool,
    startup_failure_observation: Option<RunnerObservation>,
    startup_failure: Option<FixtureFailure>,
    descendant_error: Option<ProcessObservationError>,
}

impl RunnerContext {}
