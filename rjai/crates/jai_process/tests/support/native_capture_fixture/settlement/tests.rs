use std::sync::Arc;

use super::super::capture_custody::CustodyFault;
use super::*;

fn helper() -> HelperInfo {
    HelperInfo {
        identity: HelperIdentity {
            process: ProcessIdentity {
                pid: Pid::from_raw(4101).unwrap(),
                pgid: Pid::from_raw(4101).unwrap(),
            },
            mode: HelperMode::WaitWithDescendant,
        },
        owner: RunnerChildOwner::NativeChild,
        metadata: HelperMetadata {
            streams: StreamCapabilities {
                stdin: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
                stdout: StreamCapability::Pipe(NonZeroUsize::new(8192).unwrap()),
                stderr: StreamCapability::Pipe(NonZeroUsize::new(4096).unwrap()),
            },
            stdin_pipe_released: false,
        },
        descendant: Some(ProcessIdentity {
            pid: Pid::from_raw(4102).unwrap(),
            pgid: Pid::from_raw(4101).unwrap(),
        }),
    }
}

fn admission() -> HelperAdmission {
    HelperAdmission::Installed(helper().installed_admission())
}

fn receipt() -> ReceiptSnapshot {
    ReceiptSnapshot {
        run_id: Arc::from("settlement-model"),
        record: CaptureRecord::Owned {
            helper: ChildSlot::Consumed(ConsumedWait::DirectChild {
                pid: 4101,
                status: ExitStatus::from_raw(37 << 8),
            }),
            descendant: DescendantSlot::Registered(ChildSlot::Consumed(ConsumedWait::GroupExit(
                GroupExit {
                    pid: 4102,
                    code: 2,
                    status: 9,
                },
            ))),
            teardown: Teardown::Finished(DrainEnd::Echild),
            fault: None,
        },
    }
}

include!("tests/receipts.rs");

include!("tests/transitions.rs");
