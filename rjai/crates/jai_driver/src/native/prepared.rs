//! Frontend-independent inputs to certified native emission and linking.

use jai_jir::{CertifiedJirProgram, DebugInlineOrigin};
use jai_semantic_model::{FrozenTarget, LibraryRequirement};

/// The startup provider selected for the exact certified Program root.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DriverNativeStartupPlan {
    /// A hosted body with no launcher. It may be inspected but not linked.
    MissingRuntime,
    /// A direct entry whose exact body is the Program root.
    Direct,
    /// The selected Runtime_Support system-entry body owns C `main`.
    RuntimeSupport,
    /// An authored C `main` export owns startup.
    AuthoredC,
}

/// A certified native graph and the delivery facts selected during its preparation.
///
/// The program owns its frozen semantic image and native inputs. Use the same
/// target, library selections, and source origins that were used to prepare it.
#[derive(Debug)]
pub struct PreparedNativeOutput {
    pub certified: CertifiedJirProgram,
    pub frozen_target: FrozenTarget,
    /// Required for Program roots; absent for Artifact roots.
    pub startup_plan: Option<DriverNativeStartupPlan>,
    pub libraries: Vec<LibraryRequirement>,
    pub debug_origins: Vec<DebugInlineOrigin>,
}
