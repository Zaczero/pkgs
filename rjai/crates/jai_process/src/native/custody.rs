use std::process::{Command, ExitStatus};
use std::sync::{Arc, Mutex};

use super::capture::{NativeChild, NativeChildFailure, spawn_native_child_inner};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupExit {
    pub pid: u32,
    pub code: i32,
    pub status: i32,
}

impl GroupExit {
    pub fn valid(self) -> bool {
        self.pid > 0
            && self.pid <= i32::MAX as u32
            && matches!(self.code, 1..=3)
            && self.status >= 0
            && (self.code == 1 || self.status != 0)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConsumedWait {
    DirectChild { pid: u32, status: ExitStatus },
    GroupExit(GroupExit),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PrivateChildEvidence {
    NotSpawned,
    RunnerWait(ConsumedWait),
    GuardianWait(GroupExit),
}

impl ConsumedWait {
    pub fn pid(self) -> u32 {
        match self {
            Self::DirectChild { pid, .. } => pid,
            Self::GroupExit(exit) => exit.pid,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ChildSlot {
    Pending(u32),
    Consumed(ConsumedWait),
}

impl ChildSlot {
    pub fn pid(self) -> u32 {
        match self {
            Self::Pending(pid) => pid,
            Self::Consumed(wait) => wait.pid(),
        }
    }

    fn consume(&mut self, wait: ConsumedWait) -> Result<(), CustodyFault> {
        match *self {
            Self::Pending(pid) if pid == wait.pid() => {
                *self = Self::Consumed(wait);
                Ok(())
            },
            Self::Pending(_) => Err(CustodyFault::MemberMismatch),
            Self::Consumed(_) => Err(CustodyFault::DuplicateReceipt),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DescendantSlot {
    NotPermitted,
    Installing,
    Absent,
    Registered(ChildSlot),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DrainEnd {
    Echild,
    #[cfg(windows)]
    JobEmpty,
    #[cfg(target_os = "macos")]
    GroupGone,
    WaitError(i32),
    UnexpectedNoStatus,
    EvidenceUnavailable,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Teardown {
    NotStarted,
    InProgress,
    Finished(DrainEnd),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CustodyFault {
    MemberMismatch,
    DuplicateReceipt,
    LateEnrollment,
    MissingEnrollment,
    PoisonedRetention,
    InvalidGroupExit { pid: i32, code: i32, status: i32 },
    InvalidDescendantTransition,
    UnexpectedMember,
    EvidenceUnavailable,
}

impl std::fmt::Display for CustodyFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "capture custody: {self:?}")
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CaptureRecord {
    NotSpawned,
    Owned {
        helper: ChildSlot,
        descendant: DescendantSlot,
        teardown: Teardown,
        fault: Option<CustodyFault>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReceiptSnapshot {
    pub run_id: Arc<str>,
    pub record: CaptureRecord,
}

struct SharedReceipt {
    run_id: Arc<str>,
    record: Mutex<ReceiptState>,
}

struct ReceiptState {
    record: CaptureRecord,
    private_evidence: Vec<PrivateChildEvidence>,
}

impl SharedReceipt {
    fn with_state<T>(&self, operation: impl FnOnce(&mut ReceiptState) -> T) -> T {
        let mut record = match self.record.lock() {
            Ok(record) => record,
            Err(poison) => {
                let mut record = poison.into_inner();
                if let CaptureRecord::Owned { fault, .. } = &mut record.record {
                    fault.get_or_insert(CustodyFault::PoisonedRetention);
                }
                record
            },
        };
        operation(&mut record)
    }

    fn with_record<T>(&self, operation: impl FnOnce(&mut CaptureRecord) -> T) -> T {
        self.with_state(|state| operation(&mut state.record))
    }
}

pub struct PreparedCaptureReceipt {
    writer: ReceiptWriter,
}

pub struct ReceiptReader {
    shared: Arc<SharedReceipt>,
}

pub(crate) struct ReceiptWriter {
    shared: Arc<SharedReceipt>,
}

pub fn prepare(run_id: &str) -> (PreparedCaptureReceipt, ReceiptReader) {
    let shared = Arc::new(SharedReceipt {
        run_id: Arc::from(run_id),
        record: Mutex::new(ReceiptState {
            record: CaptureRecord::NotSpawned,
            private_evidence: Vec::new(),
        }),
    });
    (
        PreparedCaptureReceipt {
            writer: ReceiptWriter {
                shared: Arc::clone(&shared),
            },
        },
        ReceiptReader { shared },
    )
}

impl PreparedCaptureReceipt {
    pub fn spawn(self, command: &mut Command) -> Result<NativeChild, NativeChildFailure> {
        spawn_native_child_inner(command, Some(self.writer))
    }
}

impl ReceiptReader {
    /// Takes queued child-wait evidence for the fixture report.
    pub fn take_private_evidence(&self) -> Vec<PrivateChildEvidence> {
        self.shared
            .with_state(|state| std::mem::take(&mut state.private_evidence))
    }

    pub fn snapshot(&self) -> ReceiptSnapshot {
        ReceiptSnapshot {
            run_id: Arc::clone(&self.shared.run_id),
            record: self.shared.with_record(|record| *record),
        }
    }
}

impl ReceiptWriter {
    #[cfg(any(test, target_os = "linux"))]
    pub(crate) fn reserve_wait_evidence(&self) -> Result<(), String> {
        self.shared.with_state(|state| {
            state.private_evidence.try_reserve(1).map_err(|error| {
                if let CaptureRecord::Owned { fault, .. } = &mut state.record {
                    fault.get_or_insert(CustodyFault::EvidenceUnavailable);
                }
                format!("reserve consuming wait evidence: {error}")
            })
        })
    }

    pub(crate) fn installed(&self, pid: u32) {
        self.shared.with_record(|record| {
            *record = CaptureRecord::Owned {
                helper: ChildSlot::Pending(pid),
                descendant: DescendantSlot::NotPermitted,
                teardown: Teardown::NotStarted,
                fault: None,
            };
        });
    }

    pub(crate) fn begin_descendant_installation(&self) -> Result<(), CustodyFault> {
        self.shared.with_record(|record| {
            let CaptureRecord::Owned {
                descendant,
                teardown,
                fault,
                ..
            } = record
            else {
                return Err(CustodyFault::MissingEnrollment);
            };
            let error = if *teardown != Teardown::NotStarted {
                Some(CustodyFault::LateEnrollment)
            } else if *descendant != DescendantSlot::NotPermitted {
                Some(CustodyFault::InvalidDescendantTransition)
            } else {
                None
            };
            if let Some(error) = error {
                fault.get_or_insert(error);
                return Err(error);
            }
            *descendant = DescendantSlot::Installing;
            Ok(())
        })
    }

    pub(crate) fn register_descendant(&self, descendant_pid: u32) -> Result<(), CustodyFault> {
        self.shared.with_record(|record| {
            let CaptureRecord::Owned {
                helper,
                descendant,
                teardown,
                fault,
            } = record
            else {
                return Err(CustodyFault::MissingEnrollment);
            };
            let error = if *teardown != Teardown::NotStarted {
                Some(CustodyFault::LateEnrollment)
            } else if *descendant != DescendantSlot::Installing
                || descendant_pid == 0
                || descendant_pid > i32::MAX as u32
                || helper.pid() == descendant_pid
            {
                Some(CustodyFault::InvalidDescendantTransition)
            } else {
                None
            };
            if let Some(error) = error {
                fault.get_or_insert(error);
                return Err(error);
            }
            *descendant = DescendantSlot::Registered(ChildSlot::Pending(descendant_pid));
            Ok(())
        })
    }

    pub(crate) fn descendant_not_spawned(&self) -> Result<(), CustodyFault> {
        self.shared.with_record(|record| {
            let CaptureRecord::Owned {
                descendant,
                teardown,
                fault,
                ..
            } = record
            else {
                return Err(CustodyFault::MissingEnrollment);
            };
            let error = if *teardown != Teardown::NotStarted {
                Some(CustodyFault::LateEnrollment)
            } else if *descendant != DescendantSlot::Installing {
                Some(CustodyFault::InvalidDescendantTransition)
            } else {
                None
            };
            if let Some(error) = error {
                fault.get_or_insert(error);
                return Err(error);
            }
            *descendant = DescendantSlot::Absent;
            Ok(())
        })
    }

    pub(crate) fn seal_no_descendant(&self) -> Result<(), CustodyFault> {
        self.shared.with_record(|record| {
            let CaptureRecord::Owned {
                descendant,
                teardown,
                fault,
                ..
            } = record
            else {
                return Err(CustodyFault::MissingEnrollment);
            };
            let error = if *teardown != Teardown::NotStarted {
                Some(CustodyFault::LateEnrollment)
            } else if *descendant != DescendantSlot::NotPermitted {
                Some(CustodyFault::InvalidDescendantTransition)
            } else {
                None
            };
            if let Some(error) = error {
                fault.get_or_insert(error);
                return Err(error);
            }
            *descendant = DescendantSlot::Absent;
            Ok(())
        })
    }

    pub(crate) fn begin(&self) {
        self.shared.with_record(|record| {
            if let CaptureRecord::Owned {
                descendant,
                teardown,
                fault,
                ..
            } = record
            {
                if matches!(
                    *descendant,
                    DescendantSlot::NotPermitted | DescendantSlot::Installing
                ) {
                    fault.get_or_insert(CustodyFault::MissingEnrollment);
                }
                *teardown = Teardown::InProgress;
            }
        });
    }

    pub(crate) fn consumed(&self, wait: ConsumedWait) {
        self.shared.with_state(|state| {
            if let CaptureRecord::Owned {
                helper,
                descendant,
                fault,
                ..
            } = &mut state.record
            {
                let result = if helper.pid() == wait.pid() {
                    helper.consume(wait)
                } else if let DescendantSlot::Registered(member) = descendant
                    && member.pid() == wait.pid()
                {
                    member.consume(wait)
                } else if matches!(wait, ConsumedWait::GroupExit(_)) {
                    state
                        .private_evidence
                        .push(PrivateChildEvidence::RunnerWait(wait));
                    Err(CustodyFault::UnexpectedMember)
                } else {
                    return;
                };
                if let Err(error) = result {
                    fault.get_or_insert(error);
                }
            }
        });
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn fault(&self, error: CustodyFault) {
        self.shared.with_record(|record| {
            if let CaptureRecord::Owned { fault, .. } = record {
                fault.get_or_insert(error);
            }
        });
    }

    pub(crate) fn finish(&self, end: DrainEnd) {
        self.shared.with_record(|record| {
            if let CaptureRecord::Owned { teardown, .. } = record {
                *teardown = Teardown::Finished(end);
            }
        });
    }
}

#[cfg(target_os = "linux")]
#[doc(hidden)]
pub fn copy_wait_child(
    pid: rustix::process::Pid,
    status: rustix::process::WaitStatus,
) -> Result<GroupExit, CustodyFault> {
    let pid = pid.as_raw_pid();
    let raw_status = status.as_raw();
    if pid <= 0 {
        return Err(CustodyFault::InvalidGroupExit {
            pid,
            code: 0,
            status: raw_status,
        });
    }
    let (code, status) = if status.exited() {
        (1, status.exit_status())
    } else if status.signaled() {
        (
            if raw_status & 0x80 != 0 { 3 } else { 2 },
            status.terminating_signal(),
        )
    } else {
        return Err(CustodyFault::InvalidGroupExit {
            pid,
            code: 0,
            status: raw_status,
        });
    };
    let Some(status) = status else {
        return Err(CustodyFault::InvalidGroupExit {
            pid,
            code,
            status: raw_status,
        });
    };
    let result = GroupExit {
        pid: pid as u32,
        code,
        status,
    };
    if !result.valid() {
        Err(CustodyFault::InvalidGroupExit { pid, code, status })
    } else {
        Ok(result)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod wait_tests {
    use std::os::unix::process::CommandExt;
    use std::process::{Child, Command, Stdio};

    use rustix::process::{
        Pid, Signal, WaitId, WaitIdOptions, WaitOptions, WaitStatus, kill_process, waitid,
        waitpgid, waitpid,
    };

    use super::*;

    #[derive(Clone, Copy, Debug)]
    enum WaitTarget {
        Pid,
        Pgid,
    }

    struct RunningChild {
        child: Child,
        reaped: bool,
    }

    impl RunningChild {
        fn pid(&self) -> Pid {
            Pid::from_raw(self.child.id() as i32).unwrap()
        }
    }

    impl Drop for RunningChild {
        fn drop(&mut self) {
            if self.reaped {
                return;
            }
            let kill = self.child.kill();
            if let Err(wait) = self.child.wait()
                && !std::thread::panicking()
            {
                panic!("cannot reap fixture child: {wait}; termination result: {kill:?}");
            }
        }
    }

    fn spawn_script(script: &str, pgid: Option<Pid>) -> RunningChild {
        let mut command = Command::new("sh");
        command
            .args(["-c", script])
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        match pgid {
            Some(pgid) => {
                command.process_group(pgid.as_raw_pid());
            },
            None => {
                command.process_group(0);
            },
        }
        RunningChild {
            child: command.spawn().expect("spawn status-control child"),
            reaped: false,
        }
    }

    struct WaitFixture {
        child: RunningChild,
        leader: Option<RunningChild>,
    }

    impl WaitFixture {
        fn spawn(script: &str, target: WaitTarget) -> Self {
            let leader = match target {
                WaitTarget::Pid => None,
                WaitTarget::Pgid => Some(spawn_script("exec sleep 60", None)),
            };
            let child = spawn_script(script, leader.as_ref().map(RunningChild::pid));
            Self { child, leader }
        }

        fn wait_id(&self, target: WaitTarget) -> WaitId<'_> {
            match target {
                WaitTarget::Pid => WaitId::Pid(self.child.pid()),
                WaitTarget::Pgid => WaitId::Pgid(Some(self.leader.as_ref().unwrap().pid())),
            }
        }

        fn wait(&mut self, target: WaitTarget, options: WaitOptions) -> (Pid, WaitStatus) {
            let (pid, status) = match target {
                WaitTarget::Pid => waitpid(Some(self.child.pid()), options),
                WaitTarget::Pgid => waitpgid(self.leader.as_ref().unwrap().pid(), options),
            }
            .expect("wait for child status")
            .expect("child returned a wait status");
            // A terminal wait transfers reaping out of the guard, even if a
            // later assertion fails. A stop notification does not.
            if status.exited() || status.signaled() {
                if self.child.pid() == pid {
                    self.child.reaped = true;
                } else if let Some(leader) = self.leader.as_mut()
                    && leader.pid() == pid
                {
                    leader.reaped = true;
                }
            }
            (pid, status)
        }
    }

    fn wait_exit(script: &str, target: WaitTarget) -> GroupExit {
        let mut fixture = WaitFixture::spawn(script, target);
        let (waited_pid, status) = fixture.wait(target, WaitOptions::empty());
        assert_eq!(waited_pid, fixture.child.pid());
        copy_wait_child(waited_pid, status).expect("valid exited-child status")
    }

    fn assert_wait_paths(script: &str, code: i32, status: i32) {
        for target in [WaitTarget::Pid, WaitTarget::Pgid] {
            let exit = wait_exit(script, target);
            assert_eq!(
                (exit.code, exit.status),
                (code, status),
                "{target:?}: {script}"
            );
        }
    }

    fn stopped_wait(script: &str, target: WaitTarget) -> Result<GroupExit, CustodyFault> {
        let mut fixture = WaitFixture::spawn(script, target);
        waitid(
            fixture.wait_id(target),
            WaitIdOptions::STOPPED | WaitIdOptions::NOWAIT,
        )
        .expect("observe stopped child")
        .expect("stopped child returned status");
        let (waited_pid, status) = fixture.wait(target, WaitOptions::UNTRACED);
        let child_pid = fixture.child.pid();
        assert_eq!(waited_pid, child_pid);
        assert!(status.stopped());
        let result = copy_wait_child(waited_pid, status);
        kill_process(child_pid, Signal::CONT).expect("continue stopped child");
        let (reaped_pid, status) = fixture.wait(WaitTarget::Pid, WaitOptions::empty());
        assert_eq!(reaped_pid, child_pid);
        assert!(status.exited() || status.signaled());
        result
    }

    #[test]
    fn wait_child_copy_preserves_zero_exit_for_pid_and_pgid_waits() {
        assert_wait_paths("exit 0", 1, 0);
    }

    #[test]
    fn wait_child_copy_preserves_nonzero_exit_for_pid_and_pgid_waits() {
        assert_wait_paths("exit 3", 1, 3);
    }

    #[test]
    fn wait_child_copy_preserves_signal_exit_for_pid_and_pgid_waits() {
        assert_wait_paths("kill -TERM $$", 2, 15);
    }

    #[test]
    fn wait_child_copy_preserves_core_dump_for_pid_and_pgid_waits() {
        assert_wait_paths("kill -ABRT $$", 3, 6);
    }

    #[test]
    fn wait_child_copy_rejects_stopped_status_for_pid_and_pgid_waits() {
        for target in [WaitTarget::Pid, WaitTarget::Pgid] {
            assert!(
                matches!(
                    stopped_wait("kill -STOP $$; exit 0", target),
                    Err(CustodyFault::InvalidGroupExit { .. })
                ),
                "{target:?}"
            );
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn model() -> (ReceiptWriter, ReceiptReader) {
        let (prepared, reader) = prepare("run-model-31");
        prepared.writer.installed(3101);
        (prepared.writer, reader)
    }

    #[test]
    fn exact_registered_member_retains_pid_code_and_status_after_writer_drop() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        writer.begin();
        let exit = GroupExit {
            pid: 3102,
            code: 2,
            status: 9,
        };
        writer.consumed(ConsumedWait::GroupExit(exit));
        writer.finish(DrainEnd::Echild);
        drop(writer);
        let CaptureRecord::Owned {
            helper,
            descendant,
            teardown,
            fault,
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(helper, ChildSlot::Pending(3101));
        assert_eq!(
            descendant,
            DescendantSlot::Registered(ChildSlot::Consumed(ConsumedWait::GroupExit(exit)))
        );
        assert_eq!(teardown, Teardown::Finished(DrainEnd::Echild));
        assert_eq!(fault, None);
    }

    #[test]
    fn group_echild_and_unregistered_pid_never_consume_pending_slots() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        writer.begin();
        writer.consumed(ConsumedWait::GroupExit(GroupExit {
            pid: 3199,
            code: 1,
            status: 37,
        }));
        writer.finish(DrainEnd::Echild);
        let CaptureRecord::Owned {
            helper, descendant, ..
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(helper, ChildSlot::Pending(3101));
        assert_eq!(
            descendant,
            DescendantSlot::Registered(ChildSlot::Pending(3102))
        );
    }

    #[test]
    fn invalid_descendant_transitions_have_specific_faults() {
        let (writer, _) = model();
        assert_eq!(
            writer.register_descendant(3102),
            Err(CustodyFault::InvalidDescendantTransition)
        );
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        assert_eq!(
            writer.register_descendant(3103),
            Err(CustodyFault::InvalidDescendantTransition)
        );
        writer.begin();
        assert_eq!(
            writer.register_descendant(3104),
            Err(CustodyFault::LateEnrollment)
        );
    }

    #[test]
    fn unpermitted_and_installing_descendants_cannot_become_absent_at_teardown() {
        let (writer, reader) = model();
        writer.begin();
        assert_eq!(reader.snapshot().record, CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::NotPermitted,
            teardown: Teardown::InProgress,
            fault: Some(CustodyFault::MissingEnrollment),
        });

        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.begin();
        assert_eq!(reader.snapshot().record, CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::Installing,
            teardown: Teardown::InProgress,
            fault: Some(CustodyFault::MissingEnrollment),
        });
    }

    #[test]
    fn no_descendant_and_failed_spawn_are_explicit_absent_results() {
        let (writer, reader) = model();
        writer.seal_no_descendant().unwrap();
        writer.begin();
        writer.finish(DrainEnd::Echild);
        assert_eq!(reader.snapshot().record, CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::Absent,
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: None,
        });

        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.descendant_not_spawned().unwrap();
        writer.begin();
        writer.finish(DrainEnd::Echild);
        assert_eq!(reader.snapshot().record, CaptureRecord::Owned {
            helper: ChildSlot::Pending(3101),
            descendant: DescendantSlot::Absent,
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: None,
        });
    }

    #[test]
    fn group_exit_without_descendant_identity_is_a_retention_fault() {
        let (writer, reader) = model();
        writer.seal_no_descendant().unwrap();
        writer.reserve_wait_evidence().unwrap();
        writer.consumed(ConsumedWait::GroupExit(GroupExit {
            pid: 3102,
            code: 1,
            status: 0,
        }));
        let CaptureRecord::Owned {
            helper,
            descendant,
            fault,
            ..
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(helper, ChildSlot::Pending(3101));
        assert_eq!(descendant, DescendantSlot::Absent);
        assert_eq!(fault, Some(CustodyFault::UnexpectedMember));
        assert_eq!(reader.take_private_evidence(), vec![
            PrivateChildEvidence::RunnerWait(ConsumedWait::GroupExit(GroupExit {
                pid: 3102,
                code: 1,
                status: 0,
            }))
        ]);
        assert!(reader.take_private_evidence().is_empty());
    }

    #[test]
    fn unregistered_waits_remain_private_beside_a_registered_member() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        for exit in [
            GroupExit {
                pid: 3103,
                code: 1,
                status: 41,
            },
            GroupExit {
                pid: 3104,
                code: 2,
                status: 9,
            },
        ] {
            writer.reserve_wait_evidence().unwrap();
            writer.consumed(ConsumedWait::GroupExit(exit));
        }
        assert_eq!(reader.take_private_evidence(), vec![
            PrivateChildEvidence::RunnerWait(ConsumedWait::GroupExit(GroupExit {
                pid: 3103,
                code: 1,
                status: 41,
            })),
            PrivateChildEvidence::RunnerWait(ConsumedWait::GroupExit(GroupExit {
                pid: 3104,
                code: 2,
                status: 9,
            })),
        ]);
        assert!(matches!(reader.snapshot().record, CaptureRecord::Owned {
            descendant: DescendantSlot::Registered(ChildSlot::Pending(3102)),
            fault: Some(CustodyFault::UnexpectedMember),
            ..
        }));
    }

    #[test]
    fn duplicate_consumption_preserves_first_status() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        let first = ConsumedWait::GroupExit(GroupExit {
            pid: 3102,
            code: 1,
            status: 37,
        });
        writer.consumed(first);
        writer.consumed(ConsumedWait::GroupExit(GroupExit {
            pid: 3102,
            code: 2,
            status: 9,
        }));
        let CaptureRecord::Owned {
            descendant, fault, ..
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(
            descendant,
            DescendantSlot::Registered(ChildSlot::Consumed(first))
        );
        assert_eq!(fault, Some(CustodyFault::DuplicateReceipt));
    }

    #[test]
    fn poisoned_retention_latches_fault_and_keeps_consumed_status() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        let first = ConsumedWait::GroupExit(GroupExit {
            pid: 3102,
            code: 1,
            status: 37,
        });
        writer.consumed(first);
        assert!(
            std::panic::catch_unwind(|| {
                let _guard = writer.shared.record.lock().unwrap();
                panic!("poison the inert receipt model");
            })
            .is_err()
        );
        writer.finish(DrainEnd::Echild);
        let CaptureRecord::Owned {
            descendant, fault, ..
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(
            descendant,
            DescendantSlot::Registered(ChildSlot::Consumed(first))
        );
        assert_eq!(fault, Some(CustodyFault::PoisonedRetention));
    }

    #[test]
    fn unwind_keeps_partial_receipts_without_complete_teardown() {
        let (writer, reader) = model();
        writer.begin_descendant_installation().unwrap();
        writer.register_descendant(3102).unwrap();
        assert!(
            std::panic::catch_unwind(move || {
                writer.begin();
                writer.consumed(ConsumedWait::GroupExit(GroupExit {
                    pid: 3102,
                    code: 1,
                    status: 37,
                }));
                panic!("unwind the inert owner model");
            })
            .is_err()
        );
        let CaptureRecord::Owned {
            teardown,
            descendant,
            ..
        } = reader.snapshot().record
        else {
            panic!("owned model")
        };
        assert_eq!(teardown, Teardown::InProgress);
        assert!(matches!(
            descendant,
            DescendantSlot::Registered(ChildSlot::Consumed(_))
        ));
    }
}
