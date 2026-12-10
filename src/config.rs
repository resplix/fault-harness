use std::{path::PathBuf, time::Duration};

use serde::{Deserialize, Serialize};

/// Default time allowed for one worker event or process exit.
pub const DEFAULT_STEP_TIMEOUT: Duration = Duration::from_secs(10);

/// A boundary at which the worker waits for the harness.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CrashPoint {
    BeforeAppend,
    BeforeSync,
    BeforeAck,
    AfterAck,
}

/// Settings for the WAL campaign.
#[derive(Clone, Debug)]
pub struct CampaignOptions {
    /// Executable that implements the WAL worker protocol.
    pub worker: PathBuf,
    /// Time allowed for each worker event or exit.
    pub step_timeout: Duration,
}
