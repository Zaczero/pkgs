#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum TelemetryMode {
    #[default]
    Disabled,
    Snapshot,
    /// Retain only cumulative phase and subprocess timings.
    Timings,
}

impl TelemetryMode {
    pub fn enabled(self) -> bool {
        self != Self::Disabled
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TelemetryOutputMode {
    Json,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcessState {
    Cold,
    Warm,
    Retained,
    Unknown,
}

impl ProcessState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Warm => "warm",
            Self::Retained => "retained",
            Self::Unknown => "unknown",
        }
    }
}

impl serde::Serialize for ProcessState {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str((*self).as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StorageState {
    Cold,
    Warm,
    ArcWarmStorageCold,
    Unknown,
}

impl StorageState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Cold => "cold",
            Self::Warm => "warm",
            Self::ArcWarmStorageCold => "arc_warm_storage_cold",
            Self::Unknown => "unknown",
        }
    }
}

impl serde::Serialize for StorageState {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str((*self).as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct RunLabels {
    #[serde(rename = "process")]
    pub process_state: ProcessState,
    #[serde(rename = "storage")]
    pub storage_state: StorageState,
}

impl Default for RunLabels {
    fn default() -> Self {
        Self {
            process_state: ProcessState::Unknown,
            storage_state: StorageState::Unknown,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TelemetryConfig {
    pub mode: TelemetryMode,
    pub collect_process_memory: bool,
    pub collect_allocations: bool,
    pub collect_trace: bool,
    pub labels: RunLabels,
}

impl TelemetryConfig {
    pub fn enabled() -> Self {
        Self {
            mode: TelemetryMode::Snapshot,
            ..Self::default()
        }
    }

    pub fn disabled() -> Self {
        Self::default()
    }

    pub fn with_process_memory(mut self, collect: bool) -> Self {
        self.collect_process_memory = collect;
        self
    }

    pub fn with_labels(mut self, labels: RunLabels) -> Self {
        self.labels = labels;
        self
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct TelemetryIdentity {
    pub compiler: String,
    pub artifact: String,
    pub source_set: String,
    pub workspace: String,
    pub backend: String,
}

impl TelemetryIdentity {
    pub fn new(
        compiler: impl Into<String>,
        artifact: impl Into<String>,
        source_set: impl Into<String>,
        workspace: impl Into<String>,
        backend: impl Into<String>,
    ) -> Self {
        Self {
            compiler: compiler.into(),
            artifact: artifact.into(),
            source_set: source_set.into(),
            workspace: workspace.into(),
            backend: backend.into(),
        }
    }
}
