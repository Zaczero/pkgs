use super::*;

const UNIT_PROPERTY_SHAPES: [(&str, &str); 4] = [
    ("InvocationID", "ay"),
    ("LoadState", "s"),
    ("ActiveState", "s"),
    ("SubState", "s"),
];

const SERVICE_PROPERTY_SHAPES: [(&str, &str); 18] = [
    ("ControlGroup", "s"),
    ("Result", "s"),
    ("Type", "s"),
    ("ExecStart", "a(sasbttttuii)"),
    ("WorkingDirectory", "s"),
    ("Environment", "as"),
    ("KillMode", "s"),
    ("SendSIGKILL", "b"),
    ("Restart", "s"),
    ("TimeoutStartUSec", "t"),
    ("TimeoutStopUSec", "t"),
    ("RuntimeMaxUSec", "t"),
    ("MemoryMax", "t"),
    ("MemorySwapMax", "t"),
    ("TasksMax", "t"),
    ("MainPID", "u"),
    ("ExecMainCode", "i"),
    ("ExecMainStatus", "i"),
];

#[path = "tests/admission.rs"]
mod admission;

#[path = "tests/health.rs"]
mod health;

#[path = "tests/helpers.rs"]
mod helpers;
use helpers::*;

#[path = "tests/signals.rs"]
mod signals;
