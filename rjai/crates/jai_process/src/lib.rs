#![cfg_attr(windows, feature(windows_process_extensions_raw_attribute))]

mod command;
pub mod native;
pub use command::{CommandFailure, run_command};
pub use native::*;

#[cfg(windows)]
pub mod windows;
