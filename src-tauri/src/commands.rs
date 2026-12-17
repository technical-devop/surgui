use std::collections::HashMap;
use std::ffi::OsStr;
use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
#[cfg(test)]
use std::sync::atomic::{AtomicU8, AtomicUsize};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::path::BaseDirectory;
use tauri::Emitter as _;
use tauri::Manager as _;

use crate::automatic_hash::{self, HashWorkError};
use crate::hash_state::{DownloadHashDto, HashIntent, HashStore};
use crate::managed_server::{ManagedServer, OwnerLifetime, DEFAULT_STARTUP_TIMEOUT};
use crate::open_location::{
    self, LocationError, LocationLaunch, LocationLauncher, SystemLocationLauncher,
};
use crate::progress_stream::ProgressStream;
use crate::surge_client::{
    AddOutcome, BulkControlAction, BulkControlOutcome, CollisionAction, CollisionChallenge,
    CollisionResolution, ConnectError, ControlAction, Download, SurgeClient,
    MAX_CONCURRENT_DOWNLOADS_MAX, MAX_CONCURRENT_DOWNLOADS_MIN, MAX_DOWNLOAD_DIR_LEN,
    MAX_RATE_LIMIT_BPS,
};

/// How often an async lifecycle operation checks the app-shutdown flag.
const LIFECYCLE_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Bound for `shutdown_managed` to wait for detached start/retirement work.
/// A single graceful retirement is itself bounded at roughly eight seconds.
const LIFECYCLE_DRAIN_TIMEOUT: Duration = Duration::from_secs(9);

/// How often a new managed start polls for prior detached retirements.
const RETIREMENT_POLL_INTERVAL: Duration = Duration::from_millis(20);

/// Bound for a new managed start to wait for a prior detached retirement.
const RETIREMENT_WAIT_TIMEOUT: Duration = Duration::from_secs(9);

/// Largest integer exactly representable as a JavaScript `Number`. Byte counts
/// and timestamps from Surge are signed `int64`; values outside this range are
/// clamped so they survive the JSON/JS boundary without precision loss.
const JS_MAX_SAFE_INTEGER: i64 = MAX_RATE_LIMIT_BPS;

/// Upper bound for a download id accepted by the location command.
const MAX_DOWNLOAD_ID_BYTES: usize = 4 * 1024;

/// Sanitized queue row sent to the frontend.
///
/// Only the download id, display filename, normalized status, sanitized
/// lifecycle state, and numeric byte/speed metrics leave the process. The
/// Surge `url` (may carry signed secrets), `dest_path` (private filesystem
/// layout), `error` (server text), and `hook_error` (may contain a shell
/// command or secret) are never projected. Field names cross the IPC boundary
/// as camelCase.
#[derive(Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueItemDto {
    pub id: String,
    pub name: String,
    pub status: String,
    /// Sanitized daemon phase (`queued`, `retrying`, `downloading`,
    /// `verifying`, `finalizing`, or `unknown`); falls back to the normalized
    /// status for older daemons that do not emit `phase`.
    pub phase: String,
    /// A post-download hook is running.
    pub processing: bool,
    /// A post-download hook has finished (successfully or not).
    pub processed: bool,
    /// The hook failed. Only this bit is exposed; its error text is not.
    pub hook_failed: bool,
    pub bytes_done: i64,
    pub bytes_total: i64,
    pub speed_bps: f64,
    pub added_at: i64,
}

impl fmt::Debug for QueueItemDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // id and name can be user-controlled and status/phase are
        // server-controlled, so only booleans and numeric metrics are safe.
        f.debug_struct("QueueItemDto")
            .field("processing", &self.processing)
            .field("processed", &self.processed)
            .field("hook_failed", &self.hook_failed)
            .field("bytes_done", &self.bytes_done)
            .field("bytes_total", &self.bytes_total)
            .field("speed_bps", &self.speed_bps)
            .field("added_at", &self.added_at)
            .finish()
    }
}

/// Authoritative `/list` snapshot plus the stream cursor it corresponds to.
///
/// `stream_seq` is the progress-stream receipt sequence captured immediately
/// before the `/list` request starts. Events received at or before the cursor
/// are reflected by the authoritative snapshot; later events carry a higher
/// receipt sequence and are merged per row (byte-monotonically) so a stale
/// snapshot can never overwrite newer progress and a queued pre-read sample
/// can never overwrite the newer list.
#[derive(Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueSnapshotDto {
    /// Rust connection epoch (`ConnectionState.epoch`) that produced this
    /// snapshot. This is the backend fence, not the frontend progress-stream
    /// `subscription` counter.
    pub epoch: u64,
    pub stream_seq: u64,
    pub items: Vec<QueueItemDto>,
}

impl fmt::Debug for QueueSnapshotDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueSnapshotDto")
            .field("epoch", &self.epoch)
            .field("stream_seq", &self.stream_seq)
            .field("item_count", &self.items.len())
            .finish()
    }
}

#[allow(dead_code)]
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct QueuePauseAckDto {
    acknowledged: bool,
    action: &'static str,
    id: String,
}

impl fmt::Debug for QueuePauseAckDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueuePauseAckDto")
            .field("acknowledged", &self.acknowledged)
            .field("action", &self.action)
            .finish()
    }
}

/// App-wide automatic-hash preference. The first-run value is `false`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AutomaticHashSettingsDto {
    pub default_enabled: bool,
}

/// One UI-supplied hash binding for a positively acknowledged download id.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HashIntentInput {
    pub id: String,
    pub enabled: bool,
}

/// Result of one `POST /download` with the confirmed queued id preserved.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct AddReceiptDto {
    pub status: AddOutcome,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    /// `Some(true)` only when a durable hash intent was confirmed written for
    /// the accepted queued id. `Some(false)` means the daemon accepted the add
    /// but the intent write failed, so the file will not be auto-hashed unless
    /// the UI explicitly rebinds the id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_recorded: Option<bool>,
    /// Present only for a destination collision. `handle` is a local opaque
    /// one-use token; the daemon's decision id never crosses IPC.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub collision: Option<CollisionChallengeDto>,
}

impl fmt::Debug for AddReceiptDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AddReceiptDto")
            .field("status", &self.status)
            .field("has_id", &self.id.is_some())
            .field("has_collision", &self.collision.is_some())
            .finish()
    }
}

/// Display-safe collision challenge. The local handle is opaque and one-use;
/// it is not a daemon credential and cannot be replayed after the app consumes
/// it. The filename is untrusted daemon text shown only after local bounding.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollisionChallengeDto {
    pub handle: String,
    pub filename: String,
}

impl fmt::Debug for CollisionChallengeDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollisionChallengeDto")
            .field("has_handle", &!self.handle.is_empty())
            .field("has_filename", &!self.filename.is_empty())
            .finish()
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum CollisionDecisionStatus {
    Queued,
    Cancelled,
    TargetChanged,
}

impl fmt::Debug for CollisionDecisionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Queued => "Queued",
            Self::Cancelled => "Cancelled",
            Self::TargetChanged => "TargetChanged",
        })
    }
}

/// Authoritative result of one collision decision.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct CollisionDecisionDto {
    pub status: CollisionDecisionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filename: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hash_recorded: Option<bool>,
}

impl fmt::Debug for CollisionDecisionDto {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollisionDecisionDto")
            .field("status", &self.status)
            .field("has_id", &self.id.is_some())
            .finish()
    }
}

/// Bridge failure surfaced to the frontend as a stable, sanitized code.
///
/// No variant carries the endpoint, bearer token, response body, filename, or
/// error text, so `Serialize` and `Debug` are both safe to log or return.
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum BridgeError {
    InvalidEndpoint,
    EmptyToken,
    Unauthorized,
    Network,
    Timeout,
    BodyTooLarge,
    InvalidResponse,
    RateUnconfirmed,
    SettingsConflict,
    SettingsUnconfirmed,
    BulkUnconfirmed,
    NotConnected,
    Superseded,
    State,
    HashUnconfirmed,
    InvalidDownloadId,
    DownloadNotFound,
    DownloadAmbiguous,
    DownloadNotCompleted,
    DownloadMoving,
    DownloadFileMissing,
    ManagedConnectionRequired,
    LocationUnavailable,
    LocationUnsupported,
    LocationLaunchFailed,
    /// The collision decision is unknown to this app (already used, expired, or
    /// from a superseded connection). Nothing was queued or replaced.
    CollisionStale,
    /// Interactive approval and collision protection cannot be combined. The
    /// add was rejected before admission and nothing was queued; it is never
    /// retried as a legacy add because that would drop collision protection.
    CollisionApprovalUnsupported,
    /// The legacy add route cannot present the managed destination collision
    /// prompt. The add was rejected before any request was sent and nothing was
    /// queued; managed add routes that can present a prompt must be used.
    CollisionPromptRequired,
    /// The collision decision may have reached the daemon but could not be
    /// confirmed. The decision was consumed locally and is never retried.
    CollisionUnconfirmed,
}

impl fmt::Debug for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let code = match self {
            Self::InvalidEndpoint => "InvalidEndpoint",
            Self::EmptyToken => "EmptyToken",
            Self::Unauthorized => "Unauthorized",
            Self::Network => "Network",
            Self::Timeout => "Timeout",
            Self::BodyTooLarge => "BodyTooLarge",
            Self::InvalidResponse => "InvalidResponse",
            Self::RateUnconfirmed => "RateUnconfirmed",
            Self::SettingsConflict => "SettingsConflict",
            Self::SettingsUnconfirmed => "SettingsUnconfirmed",
            Self::BulkUnconfirmed => "BulkUnconfirmed",
            Self::NotConnected => "NotConnected",
            Self::Superseded => "Superseded",
            Self::State => "State",
            Self::HashUnconfirmed => "HashUnconfirmed",
            Self::InvalidDownloadId => "InvalidDownloadId",
            Self::DownloadNotFound => "DownloadNotFound",
            Self::DownloadAmbiguous => "DownloadAmbiguous",
            Self::DownloadNotCompleted => "DownloadNotCompleted",
            Self::DownloadMoving => "DownloadMoving",
            Self::DownloadFileMissing => "DownloadFileMissing",
            Self::ManagedConnectionRequired => "ManagedConnectionRequired",
            Self::LocationUnavailable => "LocationUnavailable",
            Self::LocationUnsupported => "LocationUnsupported",
            Self::LocationLaunchFailed => "LocationLaunchFailed",
            Self::CollisionStale => "CollisionStale",
            Self::CollisionApprovalUnsupported => "CollisionApprovalUnsupported",
            Self::CollisionPromptRequired => "CollisionPromptRequired",
            Self::CollisionUnconfirmed => "CollisionUnconfirmed",
        };
        f.write_str(code)
    }
}

impl fmt::Display for BridgeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidEndpoint => "invalid Surge endpoint",
            Self::EmptyToken => "missing bearer token",
            Self::Unauthorized => "unauthorized: invalid bearer token",
            Self::Network => "connection failed",
            Self::Timeout => "connection timed out",
            Self::BodyTooLarge => "response body too large",
            Self::InvalidResponse => "invalid response from server",
            Self::RateUnconfirmed => "rate limit state could not be confirmed",
            Self::SettingsConflict => "settings changed since editing began",
            Self::SettingsUnconfirmed => "settings change could not be confirmed",
            Self::BulkUnconfirmed => "bulk queue action could not be confirmed",
            Self::NotConnected => "not connected to a Surge instance",
            Self::Superseded => "connection attempt was superseded",
            Self::State => "connection state unavailable",
            Self::HashUnconfirmed => "automatic hash state could not be confirmed",
            Self::InvalidDownloadId => "invalid download id",
            Self::DownloadNotFound => "download not found",
            Self::DownloadAmbiguous => "download id is ambiguous",
            Self::DownloadNotCompleted => "download is not completed",
            Self::DownloadMoving => "download file is moving",
            Self::DownloadFileMissing => "download file is missing",
            Self::ManagedConnectionRequired => "managed connection required",
            Self::LocationUnavailable => "download location is unavailable",
            Self::LocationUnsupported => "download location is unsupported",
            Self::LocationLaunchFailed => "download location could not be opened",
            Self::CollisionStale => "collision decision is stale or already used",
            Self::CollisionApprovalUnsupported => {
                "interactive approval and collision protection cannot be combined; nothing was queued"
            }
            Self::CollisionPromptRequired => {
                "the legacy add route cannot show the destination collision prompt; nothing was queued"
            }
            Self::CollisionUnconfirmed => "collision decision could not be confirmed",
        };
        f.write_str(message)
    }
}

impl std::error::Error for BridgeError {}

/// Sanitized failure for the managed-daemon initialization command.
///
/// No variant carries a path, resource name, process id, environment value,
/// certificate, token, OS error text, or underlying library message. The
/// serialized code is the entire payload that may cross the IPC boundary.
#[derive(Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum ManagedError {
    UnsupportedPlatform,
    Resource,
    Paths,
    InvalidInput,
    Identity,
    Process,
    Readiness,
    AlreadyStarted,
    Superseded,
    Retry,
    Startup,
    State,
    ShuttingDown,
}

impl fmt::Debug for ManagedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.code())
    }
}

impl fmt::Display for ManagedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::UnsupportedPlatform => "managed daemon unavailable on this platform",
            Self::Resource => "managed daemon resource unavailable",
            Self::Paths => "managed daemon state path unavailable",
            Self::InvalidInput => "managed daemon invalid input",
            Self::Identity => "managed daemon identity stage failed",
            Self::Process => "managed daemon process stage failed",
            Self::Readiness => "managed daemon readiness stage failed",
            Self::AlreadyStarted => "managed daemon already started",
            Self::Superseded => "managed daemon start was superseded",
            Self::Retry => "managed daemon is retiring; retry the start",
            Self::Startup => "managed daemon startup failed",
            Self::State => "managed daemon state unavailable",
            Self::ShuttingDown => "managed daemon is shutting down",
        };
        f.write_str(message)
    }
}

impl ManagedError {
    fn code(self) -> &'static str {
        match self {
            Self::UnsupportedPlatform => "UnsupportedPlatform",
            Self::Resource => "Resource",
            Self::Paths => "Paths",
            Self::InvalidInput => "InvalidInput",
            Self::Identity => "Identity",
            Self::Process => "Process",
            Self::Readiness => "Readiness",
            Self::AlreadyStarted => "AlreadyStarted",
            Self::Superseded => "Superseded",
            Self::Retry => "Retry",
            Self::Startup => "Startup",
            Self::State => "State",
            Self::ShuttingDown => "ShuttingDown",
        }
    }
}

impl std::error::Error for ManagedError {}

impl From<crate::managed_server::ManagedStartupStage> for ManagedError {
    fn from(stage: crate::managed_server::ManagedStartupStage) -> Self {
        use crate::managed_server::ManagedStartupStage;
        match stage {
            ManagedStartupStage::InvalidInput => Self::InvalidInput,
            ManagedStartupStage::UnsupportedPlatform => Self::UnsupportedPlatform,
            ManagedStartupStage::Paths => Self::Paths,
            ManagedStartupStage::Identity => Self::Identity,
            ManagedStartupStage::Process => Self::Process,
            ManagedStartupStage::Readiness => Self::Readiness,
        }
    }
}

impl From<LocationError> for BridgeError {
    fn from(err: LocationError) -> Self {
        // LocationError never carries path or OS detail; map only the stable
        // class so no private filesystem information can cross IPC or logs.
        match err {
            LocationError::Missing => Self::DownloadFileMissing,
            #[cfg(not(any(target_os = "linux", windows)))]
            LocationError::UnsupportedPlatform => Self::LocationUnsupported,
            LocationError::LaunchFailed => Self::LocationLaunchFailed,
            LocationError::InvalidPath
            | LocationError::NonLocal
            | LocationError::Symlink
            | LocationError::Unavailable => Self::LocationUnavailable,
        }
    }
}

impl From<ConnectError> for BridgeError {
    fn from(err: ConnectError) -> Self {
        // Map known codes only; the `InvalidEndpoint` reason string is dropped
        // so no raw input can ride along with the error.
        match err {
            ConnectError::InvalidEndpoint(_) => Self::InvalidEndpoint,
            ConnectError::EmptyToken => Self::EmptyToken,
            ConnectError::Unauthorized => Self::Unauthorized,
            ConnectError::Network => Self::Network,
            ConnectError::Timeout => Self::Timeout,
            ConnectError::BodyTooLarge => Self::BodyTooLarge,
            ConnectError::InvalidResponse => Self::InvalidResponse,
            ConnectError::RateUnconfirmed => Self::RateUnconfirmed,
            ConnectError::SettingsConflict => Self::SettingsConflict,
            ConnectError::SettingsUnconfirmed => Self::SettingsUnconfirmed,
            ConnectError::BulkUnconfirmed => Self::BulkUnconfirmed,
            ConnectError::CollisionApprovalUnsupported => Self::CollisionApprovalUnsupported,
            ConnectError::CollisionUnconfirmed => Self::CollisionUnconfirmed,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum ActiveConnection {
    #[default]
    None,
    Manual,
    Managed,
}

/// One managed-start claim. The generation fences lifecycle attempts; the
/// epoch is the connection epoch reserved when the claim was made.
#[derive(Clone, Copy, Debug)]
struct ManagedStartTicket {
    generation: u64,
    epoch: u64,
}

/// Tracks detached lifecycle work (start, retirement) so app shutdown can wait
/// for it without holding the connection-state mutex across network or awaits.
#[derive(Default)]
struct ManagedLifecycle {
    state: Mutex<LifecycleState>,
    drained: Condvar,
    cancel: Arc<AtomicBool>,
}

#[derive(Default)]
struct LifecycleState {
    active: usize,
    shutting_down: bool,
}

impl ManagedLifecycle {
    fn lock(&self) -> std::sync::MutexGuard<'_, LifecycleState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn begin_operation(self: &Arc<Self>) -> Option<LifecycleOperation> {
        let mut state = self.lock();
        if state.shutting_down {
            return None;
        }
        state.active = state.active.saturating_add(1);
        Some(LifecycleOperation {
            lifecycle: Arc::clone(self),
        })
    }

    /// Cleanup that must still be drained when app shutdown is already in
    /// progress. Never rejected by the shutdown fence.
    fn begin_cleanup(self: &Arc<Self>) -> LifecycleOperation {
        let mut state = self.lock();
        state.active = state.active.saturating_add(1);
        LifecycleOperation {
            lifecycle: Arc::clone(self),
        }
    }

    fn begin_shutdown(&self) {
        self.cancel.store(true, Ordering::SeqCst);
        let mut state = self.lock();
        state.shutting_down = true;
        self.drained.notify_all();
    }

    fn is_shutting_down(&self) -> bool {
        self.lock().shutting_down
    }

    fn cancel_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancel)
    }

    fn wait_for_drain(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut state = self.lock();
        while state.active > 0 {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let waited = self.drained.wait_timeout(state, deadline - now);
            state = match waited {
                Ok((guard, _)) => guard,
                Err(poisoned) => poisoned.into_inner().0,
            };
        }
        state.active == 0
    }
}

struct LifecycleOperation {
    lifecycle: Arc<ManagedLifecycle>,
}

impl LifecycleOperation {
    fn is_shutting_down(&self) -> bool {
        self.lifecycle.is_shutting_down()
    }
}

impl Drop for LifecycleOperation {
    fn drop(&mut self) {
        let mut state = self.lifecycle.lock();
        state.active = state.active.saturating_sub(1);
        if state.active == 0 {
            self.lifecycle.drained.notify_all();
        }
    }
}

fn finish_retirement_state(state: &Arc<Mutex<ConnectionState>>) {
    let mut state = match state.lock() {
        Ok(state) => state,
        Err(poisoned) => poisoned.into_inner(),
    };
    state.finish_retirement();
}

/// Wait for the real owner thread and only then clear the retirement fence and
/// drain operation. If the owner reports a failed/unconfirmed reap, both stay
/// outstanding. Registration is completion-driven rather than tied to a
/// watcher timeout, so a late confirmed reap still clears the fence and drain.
fn spawn_owner_cleanup(
    state: Arc<Mutex<ConnectionState>>,
    owner: OwnerLifetime,
    operation: LifecycleOperation,
    finish_retirement: bool,
) {
    owner.on_finish(move |reaped| {
        if reaped {
            if finish_retirement {
                finish_retirement_state(&state);
            }
            drop(operation);
        } else {
            // Never claim success for an unconfirmed/failed reap. Keep both
            // the retirement fence and lifecycle operation outstanding.
            std::mem::forget(operation);
        }
    });
}

/// Keeps a detached retirement visible to new managed starts until the owned
/// server's real owner thread has finished reaping the child.
struct RetirementGuard {
    state: Arc<Mutex<ConnectionState>>,
    lifecycle: Arc<ManagedLifecycle>,
    owner: Option<OwnerLifetime>,
    armed: bool,
}

impl Drop for RetirementGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        self.armed = false;
        match self.owner.take() {
            None => finish_retirement_state(&self.state),
            Some(owner) => {
                let operation = self.lifecycle.begin_cleanup();
                spawn_owner_cleanup(Arc::clone(&self.state), owner, operation, true);
            }
        }
    }
}

/// Serializes every global-rate mutation for this app lifetime.
///
/// The async gate is acquired before the HTTP operation starts and moved into
/// a managed background task, so dropping the Tauri command future cannot
/// release it while a write is in flight. `poisoned` is deliberately never
/// cleared by disconnect/reconnect or daemon retirement: an ambiguous write
/// may still land later, so only a process restart (which also retires the
/// daemon) may re-enable writes.
#[derive(Default)]
struct RateWriter {
    gate: Arc<tokio::sync::Mutex<()>>,
    poisoned: AtomicBool,
}

/// Atomically captured managed writer target. The epoch and pid must still
/// match when the operation finishes (success or failure) before any result is
/// allowed to surface as current.
#[derive(Clone)]
struct ManagedRateSnapshot {
    client: Arc<SurgeClient>,
    epoch: u64,
    pid: u32,
}

/// Fail-closed guard for one in-flight rate write.
///
/// Disarmed only for a definitive result (confirmed success or a definitive
/// pre-request/local rejection). Any panic, abort, or ambiguous outcome drops
/// the guard while armed and permanently poisons the writer.
struct RateWritePoison {
    writer: Arc<RateWriter>,
    armed: bool,
}

impl RateWritePoison {
    fn new(writer: Arc<RateWriter>) -> Self {
        Self {
            writer,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn poison_now(&mut self) {
        self.writer.poisoned.store(true, Ordering::SeqCst);
        self.armed = false;
    }
}

impl Drop for RateWritePoison {
    fn drop(&mut self) {
        if self.armed {
            self.writer.poisoned.store(true, Ordering::SeqCst);
        }
    }
}

/// Serializes daemon settings mutations for this app lifetime.
///
/// Kept separate from [`RateWriter`] so an ambiguous rate write never blocks
/// or poisons the concurrency control (and vice versa). `poisoned` is only set
/// by an ambiguous concurrency write and is never cleared by reconnect or
/// retirement; only an app restart starts fresh.
#[derive(Default)]
struct SettingsWriteGate {
    gate: Arc<tokio::sync::Mutex<()>>,
    poisoned: AtomicBool,
}

/// Fail-closed guard for one in-flight settings write. Disarmed only for a
/// definitive result (confirmed success or a definite pre-request/rejection).
struct SettingsWritePoison {
    writer: Arc<SettingsWriteGate>,
    armed: bool,
}

impl SettingsWritePoison {
    fn new(writer: Arc<SettingsWriteGate>) -> Self {
        Self {
            writer,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn poison_now(&mut self) {
        self.writer.poisoned.store(true, Ordering::SeqCst);
        self.armed = false;
    }
}

impl Drop for SettingsWritePoison {
    fn drop(&mut self) {
        if self.armed {
            self.writer.poisoned.store(true, Ordering::SeqCst);
        }
    }
}

/// Serializes synchronous location validation for this manager.
///
/// The permit is acquired before dispatch and moved into the blocking closure,
/// so a cancelled caller cannot release it while the filesystem walk is still
/// running. A busy permit fails immediately rather than dispatching another
/// blocking worker, which bounds worker use when a filesystem call hangs.
#[derive(Default)]
struct LocationValidationGate {
    busy: AtomicBool,
}

struct LocationValidationPermit {
    gate: Arc<LocationValidationGate>,
}

impl LocationValidationGate {
    fn try_acquire(self: &Arc<Self>) -> Option<LocationValidationPermit> {
        self.busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| LocationValidationPermit {
                gate: Arc::clone(self),
            })
    }
}

impl Drop for LocationValidationPermit {
    fn drop(&mut self) {
        self.gate.busy.store(false, Ordering::Release);
    }
}

/// Serializes the actually blocking file-manager launch for this manager.
///
/// The permit is acquired with the final shutdown/ownership reservation and
/// moved into the blocking worker, so a cancelled caller cannot release it
/// while a filesystem or process creation call is still running. A busy permit
/// rejects immediately instead of dispatching another blocking worker.
#[derive(Default)]
struct LocationLaunchGate {
    busy: AtomicBool,
}

struct LocationLaunchPermit {
    gate: Arc<LocationLaunchGate>,
}

struct LocationLaunchReservation {
    _permit: LocationLaunchPermit,
}

impl LocationLaunchGate {
    fn try_acquire(self: &Arc<Self>) -> Option<LocationLaunchPermit> {
        self.busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| LocationLaunchPermit {
                gate: Arc::clone(self),
            })
    }
}

impl Drop for LocationLaunchPermit {
    fn drop(&mut self) {
        self.gate.busy.store(false, Ordering::Release);
    }
}

const AUTOMATIC_HASH_FILE: &str = crate::hash_persistence::HASH_STATE_FILE;

fn new_hash_connection_id() -> String {
    let mut raw = [0u8; 16];
    if getrandom::fill(&mut raw).is_ok() {
        let mut out = String::with_capacity(32);
        for byte in raw {
            out.push_str(&format!("{byte:02x}"));
        }
        return out;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    format!("fallback-{:x}-{:x}", now.as_nanos(), std::process::id())
}

/// Number of random bytes in an opaque collision handle.
const COLLISION_NONCE_LEN: usize = 16;

/// Process-local sequence for collision handles.
///
/// A handle is never reused for the lifetime of the process. The sequence is
/// checked rather than wrapping, so counter exhaustion fails closed instead of
/// eventually repeating an old key. No historical set of issued handles is
/// retained; the monotonic sequence plus the random nonce provides uniqueness.
static NEXT_COLLISION_HANDLE: AtomicU64 = AtomicU64::new(1);

/// Build an opaque collision handle from a checked sequence and random nonce.
///
/// The caller supplies the nonce source so tests can inject deterministic
/// bytes. Production uses [`getrandom`] and fails closed if it is unavailable:
/// there is deliberately no timestamp/PID or other state-derived fallback that
/// could repeat a handle or embed the daemon's one-use decision id.
fn new_collision_handle_with<F>(
    sequence: &AtomicU64,
    nonce_source: F,
) -> Result<String, BridgeError>
where
    F: FnOnce() -> Result<[u8; COLLISION_NONCE_LEN], BridgeError>,
{
    let nonce = nonce_source()?;
    let number = sequence
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .map_err(|_| BridgeError::State)?;
    use std::fmt::Write as _;
    let mut handle = String::with_capacity(16 + COLLISION_NONCE_LEN * 2);
    write!(handle, "{number:016x}").map_err(|_| BridgeError::State)?;
    for byte in nonce {
        write!(handle, "{byte:02x}").map_err(|_| BridgeError::State)?;
    }
    Ok(handle)
}

fn new_collision_handle() -> Result<String, BridgeError> {
    new_collision_handle_with(&NEXT_COLLISION_HANDLE, || {
        let mut nonce = [0u8; COLLISION_NONCE_LEN];
        getrandom::fill(&mut nonce).map_err(|_| BridgeError::State)?;
        Ok(nonce)
    })
}

struct HashSlot {
    path: Option<PathBuf>,
    loaded: bool,
    namespace: Option<String>,
    store: HashStore,
}

impl Default for HashSlot {
    fn default() -> Self {
        Self {
            path: None,
            loaded: false,
            namespace: None,
            store: HashStore::load(None),
        }
    }
}

#[derive(Default)]
struct HashCoordinator {
    slot: Mutex<HashSlot>,
    worker: Mutex<HashWorkerState>,
    /// Serializes lifecycle transitions against hash-write validation and
    /// publication.
    ///
    /// Lock order is lifecycle gate -> connection state -> hash slot. A
    /// transition holds the gate while it advances the epoch and fence. A
    /// write holds it only while validating and while publishing an
    /// already-synced temporary file, never across durable storage sync. That
    /// makes the (epoch, fence) pair change atomically without letting a hung
    /// filesystem block shutdown.
    lifecycle_gate: Mutex<()>,
    /// Serializes hash-state mutations across their off-lock persistence
    /// phase. Lifecycle transitions never take this lock, so a hung filesystem
    /// cannot prevent shutdown from fencing the connection.
    write_gate: Mutex<()>,
    /// Set as soon as app shutdown begins, before the lifecycle gate is
    /// acquired. A ticketed write must not publish even while shutdown is
    /// still waiting for an in-flight transition.
    shutting_down: AtomicBool,
    /// Serializes opening/replacing the isolated persistence owner. It never
    /// spans a lifecycle, state, or slot lock.
    open_gate: Mutex<()>,
    /// Serializes the final domain installation against the shutdown fence.
    /// It is never held across opening the owner.
    install_gate: Mutex<()>,
    /// Set under `install_gate` before shutdown releases it. An initialization
    /// that already passed its final check can never install afterwards.
    installation_closed: AtomicBool,
    /// The single owner for the current managed state directory. Once it is
    /// quarantined, no replacement is started in this process: an unresolved
    /// rename must never be hidden behind a new writer.
    domain: Mutex<Option<Arc<crate::hash_persistence::PersistenceDomain>>>,
    /// Last terminal initialization failure, recorded so managed readers can
    /// surface it without reopening the same unresolved directory.
    initialization_failure: Mutex<Option<BridgeError>>,
    #[cfg(test)]
    persistence_fault: Mutex<Option<crate::hash_persistence::FaultConfig>>,
    #[cfg(test)]
    hash_write_pause: VerifiedPause,
    #[cfg(test)]
    hash_commit_pause: VerifiedPause,
}

/// Atomic connection/hash lifecycle fence for one hash-state mutation.
///
/// Captured under both the connection-state lock and the hash slot lock, then
/// revalidated under the same ordering immediately before the mutation. Every
/// connection transition increments both the epoch and the hash fence before
/// releasing the state lock, so a captured ticket can never authorize a write
/// after a newer lifecycle has taken over.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HashWriteTicket {
    epoch: u64,
    binding: crate::hash_state::DaemonBinding,
    fence: u64,
    namespace: Option<String>,
}

#[derive(Default)]
struct HashWorkerState {
    running: bool,
    dirty: bool,
    token: Option<Arc<AtomicBool>>,
}

impl HashCoordinator {
    fn lock_slot(&self) -> std::sync::MutexGuard<'_, HashSlot> {
        match self.slot.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_worker(&self) -> std::sync::MutexGuard<'_, HashWorkerState> {
        match self.worker.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_lifecycle(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.lifecycle_gate.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_write(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.write_gate.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_open(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.open_gate.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lock_install(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.install_gate.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn domain(&self) -> Option<Arc<crate::hash_persistence::PersistenceDomain>> {
        match self.domain.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        }
    }

    fn persistence_confirmed(&self) -> bool {
        self.domain().is_some_and(|domain| domain.is_confirmed())
    }

    fn initialization_failure(&self) -> Option<BridgeError> {
        match self.initialization_failure.lock() {
            Ok(guard) => *guard,
            Err(poisoned) => *poisoned.into_inner(),
        }
    }

    fn set_initialization_failure(&self, failure: Option<BridgeError>) {
        let mut guard = match self.initialization_failure.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = failure;
    }

    fn abandon_domain(&self) {
        if let Some(domain) = self.domain() {
            domain.abandon_unconfirmed();
        }
    }

    #[cfg(all(test, target_os = "linux"))]
    fn set_persistence_fault(&self, fault: Option<crate::hash_persistence::FaultConfig>) {
        let mut guard = match self.persistence_fault.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *guard = fault;
    }

    fn begin_shutdown(&self) {
        {
            // Publish the shutdown fence under the same lock used to install a
            // newly opened owner. Initialization cannot cross this point and
            // then install afterwards.
            let _install = self.lock_install();
            self.shutting_down.store(true, Ordering::SeqCst);
            self.installation_closed.store(true, Ordering::SeqCst);
        }
        // Bounded owner shutdown: never waits on a filesystem syscall, and an
        // unresolved owner stays locked/quarantined instead of being replaced.
        if let Some(domain) = self.domain() {
            domain.shutdown();
        }
    }

    fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::SeqCst)
    }

    fn ensure_loaded(&self, directory: &Path) -> Result<(), BridgeError> {
        // An unresolved pending marker/quarantined owner can never be
        // confirmed in this process. Keep the recorded failure observable and
        // avoid opening the same directory again on every reader.
        if self.initialization_failure() == Some(BridgeError::HashUnconfirmed) {
            return Err(BridgeError::HashUnconfirmed);
        }
        let result = self.ensure_loaded_inner(directory);
        match result {
            Ok(()) => {
                self.set_initialization_failure(None);
                Ok(())
            }
            Err(error) => {
                if error != BridgeError::Superseded {
                    self.set_initialization_failure(Some(error));
                }
                Err(error)
            }
        }
    }

    fn ensure_loaded_inner(&self, directory: &Path) -> Result<(), BridgeError> {
        let path = directory.join(AUTOMATIC_HASH_FILE);
        let _open = self.lock_open();
        if self.is_shutting_down() {
            return Err(BridgeError::Superseded);
        }
        {
            let slot = self.lock_slot();
            if let Some(loaded_path) = slot.path.as_ref() {
                if loaded_path == &path {
                    return if self.persistence_confirmed() {
                        Ok(())
                    } else {
                        Err(BridgeError::HashUnconfirmed)
                    };
                }
                // A coordinator owns one state directory. Refuse to silently
                // forget the old owner (which may still be unresolved).
                return Err(BridgeError::State);
            }
        }
        if self.domain().is_some() {
            return Err(BridgeError::State);
        }
        #[cfg(test)]
        let fault = match self.persistence_fault.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        #[cfg(not(test))]
        let fault = None;
        let (domain, open) = crate::hash_persistence::PersistenceDomain::open(directory, fault)
            .map_err(|error| match error {
                crate::hash_persistence::PersistenceError::Unresolved => {
                    BridgeError::HashUnconfirmed
                }
                crate::hash_persistence::PersistenceError::Busy
                | crate::hash_persistence::PersistenceError::Malformed
                | crate::hash_persistence::PersistenceError::Unavailable => BridgeError::State,
            })?;
        if self.is_shutting_down() {
            domain.shutdown();
            return Err(BridgeError::Superseded);
        }
        let namespace = open.namespace.clone();
        let mut store = match open.bytes.as_deref() {
            Some(bytes) => match HashStore::from_bytes(None, bytes) {
                Ok(store) => store,
                Err(_) => {
                    domain.shutdown();
                    return Err(BridgeError::State);
                }
            },
            None => HashStore::load(None),
        };
        store.align_revision(open.revision);
        // Records from a different (or missing/malformed) namespace can never
        // be proven to belong to this owned queue, so fail closed before any
        // result can be served or resumed. This mutation is in memory only;
        // the staged bytes are published without any lock held.
        let base = store.revision();
        let _ = store.invalidate_unprovable(namespace.as_deref());
        if store.revision() != base {
            if self.is_shutting_down() {
                domain.shutdown();
                return Err(BridgeError::Superseded);
            }
            let staged = match store.stage_write() {
                Ok(staged) => staged,
                Err(_) => {
                    domain.shutdown();
                    return Err(BridgeError::State);
                }
            };
            let prepared = match domain.prepare(base, staged.bytes().to_vec()) {
                Ok(crate::hash_persistence::PrepareOutcome::Prepared(prepared)) => prepared,
                Ok(crate::hash_persistence::PrepareOutcome::BeforeRename) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::State
                    });
                }
                Ok(crate::hash_persistence::PrepareOutcome::Conflict) => {
                    domain.shutdown();
                    return Err(BridgeError::Superseded);
                }
                Ok(crate::hash_persistence::PrepareOutcome::ExternalChange)
                | Ok(crate::hash_persistence::PrepareOutcome::Unconfirmed)
                | Err(crate::hash_persistence::PersistenceError::Unavailable)
                | Err(crate::hash_persistence::PersistenceError::Unresolved) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::HashUnconfirmed
                    });
                }
                Err(crate::hash_persistence::PersistenceError::Busy)
                | Err(crate::hash_persistence::PersistenceError::Malformed) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::State
                    });
                }
            };
            if self.is_shutting_down() {
                prepared.abort();
                return Err(BridgeError::Superseded);
            }
            match prepared.confirm() {
                Ok(crate::hash_persistence::CommitOutcome::Committed(revision))
                    if !self.is_shutting_down() =>
                {
                    staged.install(&mut store, revision);
                }
                Ok(crate::hash_persistence::CommitOutcome::BeforeRename) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::State
                    });
                }
                Ok(crate::hash_persistence::CommitOutcome::Conflict) => {
                    domain.shutdown();
                    return Err(BridgeError::Superseded);
                }
                Ok(crate::hash_persistence::CommitOutcome::Committed(_))
                | Ok(crate::hash_persistence::CommitOutcome::ExternalChange)
                | Ok(crate::hash_persistence::CommitOutcome::Unconfirmed)
                | Err(crate::hash_persistence::PersistenceError::Unavailable)
                | Err(crate::hash_persistence::PersistenceError::Unresolved) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::HashUnconfirmed
                    });
                }
                Err(crate::hash_persistence::PersistenceError::Busy)
                | Err(crate::hash_persistence::PersistenceError::Malformed) => {
                    domain.shutdown();
                    return Err(if self.is_shutting_down() {
                        BridgeError::Superseded
                    } else {
                        BridgeError::State
                    });
                }
            }
        }
        // Final installation is serialized with `begin_shutdown`, which sets
        // both flags under the same lock. An owner that started opening before
        // shutdown can never cross this point and install afterwards.
        let _install = self.lock_install();
        if self.is_shutting_down() || self.installation_closed.load(Ordering::SeqCst) {
            drop(_install);
            domain.shutdown();
            return Err(BridgeError::Superseded);
        }
        let mut slot = self.lock_slot();
        let fence = slot.store.fence().wrapping_add(1);
        store.set_fence(fence);
        slot.namespace = namespace;
        slot.store = store;
        slot.path = Some(path);
        slot.loaded = true;
        let mut domain_guard = match self.domain.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *domain_guard = Some(domain);
        Ok(())
    }

    fn namespace(&self) -> Option<String> {
        let slot = self.lock_slot();
        slot.namespace.clone()
    }

    fn fence(&self) -> u64 {
        let slot = self.lock_slot();
        slot.store.fence()
    }

    fn default_enabled(&self) -> Result<bool, BridgeError> {
        if !self.persistence_confirmed() {
            return Err(BridgeError::HashUnconfirmed);
        }
        let slot = self.lock_slot();
        if !slot.loaded {
            return Err(BridgeError::State);
        }
        Ok(slot.store.default_enabled())
    }

    fn set_default_enabled(&self, enabled: bool) -> Result<bool, BridgeError> {
        let _write = self.lock_write();
        let (mut fork, base) = {
            let slot = self.lock_slot();
            if !slot.loaded {
                return Err(BridgeError::State);
            }
            (slot.store.fork_for_staging(), slot.store.revision())
        };
        fork.set_default_enabled(enabled)
            .map_err(|_| BridgeError::State)?;
        let staged = fork.stage_write().map_err(|_| BridgeError::State)?;
        let revision = self.commit_staged(base, staged)?;
        let slot = self.lock_slot();
        if slot.store.revision() != revision {
            self.abandon_domain();
            return Err(BridgeError::HashUnconfirmed);
        }
        Ok(slot.store.default_enabled())
    }

    /// Publish an already-serialized in-memory mutation through the isolated
    /// owner and install it only if the owner confirms and no other writer
    /// changed the slot while the commit was in flight.
    fn commit_staged(
        &self,
        base: u64,
        staged: crate::hash_state::StagedHashWrite,
    ) -> Result<u64, BridgeError> {
        let Some(domain) = self.domain() else {
            return Err(BridgeError::State);
        };
        let prepared = match domain.prepare(base, staged.bytes().to_vec()) {
            Ok(crate::hash_persistence::PrepareOutcome::Prepared(prepared)) => prepared,
            Ok(crate::hash_persistence::PrepareOutcome::BeforeRename) => {
                return Err(BridgeError::State);
            }
            Ok(crate::hash_persistence::PrepareOutcome::Conflict) => {
                self.abandon_domain();
                return Err(BridgeError::Superseded);
            }
            Ok(crate::hash_persistence::PrepareOutcome::ExternalChange)
            | Ok(crate::hash_persistence::PrepareOutcome::Unconfirmed)
            | Err(_) => {
                return Err(BridgeError::HashUnconfirmed);
            }
        };
        if self.is_shutting_down() || !domain.is_confirmed() {
            prepared.abort();
            return Err(if self.is_shutting_down() {
                BridgeError::Superseded
            } else {
                BridgeError::HashUnconfirmed
            });
        }
        let revision = match prepared.confirm() {
            Ok(crate::hash_persistence::CommitOutcome::Committed(revision))
                if !self.is_shutting_down() && domain.is_confirmed() =>
            {
                revision
            }
            Ok(crate::hash_persistence::CommitOutcome::Committed(_)) => {
                return Err(if self.is_shutting_down() {
                    BridgeError::Superseded
                } else {
                    BridgeError::HashUnconfirmed
                });
            }
            Ok(_) | Err(_) => {
                return Err(BridgeError::HashUnconfirmed);
            }
        };
        let mut slot = self.lock_slot();
        if slot.store.revision() != base {
            drop(slot);
            self.abandon_domain();
            return Err(BridgeError::Superseded);
        }
        staged.install(&mut slot.store, revision);
        Ok(revision)
    }

    /// Run a non-ticketed in-memory mutation through the isolated owner. Used
    /// for state that is not tied to a managed connection (the app-wide
    /// default) and by test-only completion seeding.
    fn mutate_persisted<R>(
        &self,
        mutate: impl FnOnce(&mut HashStore) -> Result<R, BridgeError>,
    ) -> Result<R, BridgeError> {
        let _write = self.lock_write();
        let (mut fork, base) = {
            let slot = self.lock_slot();
            if !slot.loaded {
                return Err(BridgeError::State);
            }
            (slot.store.fork_for_staging(), slot.store.revision())
        };
        let result = mutate(&mut fork)?;
        if fork.revision() != base {
            let staged = fork.stage_write().map_err(|_| BridgeError::State)?;
            self.commit_staged(base, staged)?;
        }
        Ok(result)
    }

    #[cfg(all(test, target_os = "linux"))]
    fn record_intents(&self, intents: &[HashIntent]) -> Result<(), BridgeError> {
        self.record_intents_with(intents, &[]).map(|_| ())
    }

    #[cfg(all(test, target_os = "linux"))]
    fn record_intents_with(
        &self,
        intents: &[HashIntent],
        provenance: &[(String, crate::hash_state::HashProvenance)],
    ) -> Result<crate::hash_state::ReconcileCohort, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .record_intents_with(intents, provenance)
                .map_err(|_| BridgeError::State)
        })
    }

    fn visible(&self, namespace: Option<&str>) -> Vec<DownloadHashDto> {
        let slot = self.lock_slot();
        namespace
            .map(|value| slot.store.visible(value))
            .unwrap_or_default()
    }

    fn visible_unconfirmed(&self, namespace: Option<&str>) -> Vec<DownloadHashDto> {
        let slot = self.lock_slot();
        slot.store.visible_unconfirmed(namespace)
    }

    fn candidates(&self, namespace: &str) -> Vec<crate::hash_state::HashCandidate> {
        let slot = self.lock_slot();
        slot.store.candidates(namespace)
    }

    fn reconcile_cohort(&self) -> crate::hash_state::ReconcileCohort {
        let slot = self.lock_slot();
        slot.store.reconcile_cohort()
    }

    fn completed_for(&self, namespace: &str) -> Vec<crate::hash_state::CompletedHash> {
        let slot = self.lock_slot();
        slot.store.completed_for(namespace)
    }

    fn visible_verified(
        &self,
        namespace: &str,
        verified: &[crate::hash_state::CompletedHash],
        fence: u64,
    ) -> Option<Vec<DownloadHashDto>> {
        let slot = self.lock_slot();
        slot.store.visible_verified(namespace, verified, fence)
    }

    #[allow(dead_code)]
    fn mark_complete(
        &self,
        id: &str,
        generation: u64,
        fence: u64,
        completed: crate::hash_state::HashCompleted,
    ) -> Result<bool, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .mark_complete(id, generation, fence, completed)
                .map_err(|_| BridgeError::State)
        })
    }

    #[allow(dead_code)]
    fn mark_failed(&self, id: &str, generation: u64, fence: u64) -> Result<bool, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .mark_failed(id, generation, fence)
                .map_err(|_| BridgeError::State)
        })
    }

    #[allow(dead_code)]
    fn mark_unavailable(&self, id: &str, generation: u64, fence: u64) -> Result<bool, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .mark_unavailable(id, generation, fence)
                .map_err(|_| BridgeError::State)
        })
    }

    #[allow(dead_code)]
    fn mark_stale(&self, id: &str, generation: u64, fence: u64) -> Result<bool, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .mark_stale(id, generation, fence)
                .map_err(|_| BridgeError::State)
        })
    }

    fn invalidate_completed(
        &self,
        expected: &crate::hash_state::CompletedHash,
        fence: u64,
    ) -> Result<bool, BridgeError> {
        self.mutate_persisted(|store| {
            store
                .invalidate_completed(expected, fence)
                .map_err(|_| BridgeError::State)
        })
    }

    /// Signal the current worker without changing the lifecycle fence. The
    /// epoch and fence are advanced together by the owning transition under
    /// the lifecycle gate and connection-state lock.
    fn cancel_worker(&self) {
        let worker = self.lock_worker();
        if let Some(token) = worker.token.as_ref() {
            token.store(true, Ordering::SeqCst);
        }
    }

    /// Test-only helper that simulates a lifecycle change without an epoch
    /// transition. Production transitions must use the atomic path instead.
    #[cfg(all(test, target_os = "linux"))]
    fn cancel_current(&self) {
        let _lifecycle = self.lock_lifecycle();
        self.cancel_worker();
        // A lifecycle change must immediately fence results from the previous
        // managed connection, even if the old worker has not observed its
        // cancellation token yet. This fence is intentionally not persisted.
        self.lock_slot().store.fence_in_flight();
    }

    /// Start the single worker or coalesce with the running one. A new token is
    /// created only when no worker owns the slot.
    ///
    /// The lifecycle gate is held while the token is created so a transition
    /// that is cancelling and fencing the old lifecycle cannot race a new
    /// uncancelled worker into the gap between cancellation and the fence.
    fn start_worker(&self) -> Option<Arc<AtomicBool>> {
        let _lifecycle = self.lock_lifecycle();
        if self.is_shutting_down() {
            return None;
        }
        let mut worker = self.lock_worker();
        if worker.running {
            worker.dirty = true;
            return None;
        }
        worker.running = true;
        worker.dirty = false;
        let token = Arc::new(AtomicBool::new(false));
        worker.token = Some(Arc::clone(&token));
        Some(token)
    }

    /// Release the worker slot, replacing a cancelled token with a fresh one
    /// when a trigger raced the exit. This is what lets pending work survive a
    /// connection switch instead of being dropped with the old token.
    fn finish_worker(
        &self,
        token: &Arc<AtomicBool>,
        allow_respawn: bool,
    ) -> Option<Arc<AtomicBool>> {
        // Respawn also takes the lifecycle gate. A worker that exits while a
        // transition is cancelling/fencing therefore waits and can only start
        // against the new epoch, never between the cancel and the fence.
        let _lifecycle = self.lock_lifecycle();
        let mut worker = self.lock_worker();
        worker.running = false;
        if worker
            .token
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, token))
        {
            worker.token = None;
        }
        if !allow_respawn || !worker.dirty || self.is_shutting_down() {
            worker.dirty = false;
            return None;
        }
        worker.dirty = false;
        worker.running = true;
        let next = Arc::new(AtomicBool::new(false));
        worker.token = Some(Arc::clone(&next));
        Some(next)
    }

    /// Consume the dirty flag set by a concurrent trigger.
    fn take_dirty(&self) -> bool {
        let mut worker = self.lock_worker();
        std::mem::take(&mut worker.dirty)
    }
}

/// Revalidate a captured lifecycle ticket and run one hash-state mutation.
///
/// The lifecycle/state/slot locks are held only to snapshot the fork and to
/// install confirmed memory. The durable write is submitted to the isolated
/// persistence owner with no lock held, so a hung `fsync`/`rename` can never
/// block shutdown. If the lifecycle wins the race after the owner published,
/// the result is not installed as current and the domain is quarantined; we do
/// not claim the already-authorized rename could not physically occur.
fn mutate_hash_at_ticket<T>(
    state: &Mutex<ConnectionState>,
    hashes: &HashCoordinator,
    ticket: &HashWriteTicket,
    mutate: impl FnOnce(&mut HashSlot) -> Result<T, BridgeError>,
) -> Result<T, BridgeError> {
    let _write = hashes.lock_write();
    #[cfg(test)]
    hashes.hash_write_pause.wait();

    // Snapshot and validate under the lifecycle gate, but do not mutate or
    // persist while holding it.
    let (mut staged_slot, base_revision) = {
        let _lifecycle = hashes.lock_lifecycle();
        let state = state.lock().map_err(|_| BridgeError::State)?;
        if hashes.is_shutting_down() || state.shutting_down {
            return Err(BridgeError::Superseded);
        }
        if state.epoch != ticket.epoch
            || state.hash_daemon_binding().as_ref() != Some(&ticket.binding)
        {
            return Err(BridgeError::Superseded);
        }
        let slot = hashes.lock_slot();
        if slot.store.fence() != ticket.fence
            || slot.namespace.as_deref() != ticket.namespace.as_deref()
        {
            return Err(BridgeError::Superseded);
        }
        let staged = HashSlot {
            path: slot.path.clone(),
            loaded: slot.loaded,
            namespace: slot.namespace.clone(),
            store: slot.store.fork_for_staging(),
        };
        (staged, slot.store.revision())
    };

    let result = mutate(&mut staged_slot)?;
    if staged_slot.store.revision() == base_revision {
        return Ok(result);
    }
    let staged = staged_slot
        .store
        .stage_write()
        .map_err(|_| BridgeError::State)?;
    #[cfg(test)]
    hashes.hash_commit_pause.wait();
    if hashes.is_shutting_down() {
        return Err(BridgeError::Superseded);
    }

    let Some(domain) = hashes.domain() else {
        return Err(BridgeError::State);
    };
    let prepared = match domain.prepare(base_revision, staged.bytes().to_vec()) {
        Ok(crate::hash_persistence::PrepareOutcome::Prepared(prepared)) => prepared,
        Ok(crate::hash_persistence::PrepareOutcome::BeforeRename) => {
            return Err(BridgeError::State);
        }
        Ok(crate::hash_persistence::PrepareOutcome::Conflict) => {
            hashes.abandon_domain();
            return Err(BridgeError::Superseded);
        }
        Ok(crate::hash_persistence::PrepareOutcome::ExternalChange)
        | Ok(crate::hash_persistence::PrepareOutcome::Unconfirmed)
        | Err(_) => {
            return Err(if hashes.is_shutting_down() {
                BridgeError::Superseded
            } else {
                BridgeError::HashUnconfirmed
            });
        }
    };

    // The state is already durable, but authorization is decided only while
    // the lifecycle gate is held. A stale ticket aborts before the marker can
    // become `acked`, so a successor fails closed instead of accepting an
    // obsolete publication. A transition cannot slip between this validation
    // and the durable acknowledgement.
    let _lifecycle = hashes.lock_lifecycle();
    let state = state.lock().map_err(|_| BridgeError::State)?;
    let mut slot = hashes.lock_slot();
    if hashes.is_shutting_down()
        || state.shutting_down
        || state.epoch != ticket.epoch
        || state.hash_daemon_binding().as_ref() != Some(&ticket.binding)
    {
        drop(slot);
        drop(state);
        drop(_lifecycle);
        prepared.abort();
        hashes.abandon_domain();
        return Err(BridgeError::Superseded);
    }
    if slot.store.fence() != ticket.fence
        || slot.namespace.as_deref() != ticket.namespace.as_deref()
        || slot.store.revision() != base_revision
    {
        drop(slot);
        drop(state);
        drop(_lifecycle);
        prepared.abort();
        hashes.abandon_domain();
        return Err(BridgeError::HashUnconfirmed);
    }
    let committed_revision = match prepared.confirm() {
        Ok(crate::hash_persistence::CommitOutcome::Committed(revision)) => revision,
        Ok(_) | Err(_) => {
            drop(slot);
            drop(state);
            drop(_lifecycle);
            return Err(BridgeError::HashUnconfirmed);
        }
    };
    if hashes.is_shutting_down() || state.shutting_down {
        drop(slot);
        drop(state);
        drop(_lifecycle);
        hashes.abandon_domain();
        return Err(BridgeError::Superseded);
    }
    drop(state);
    staged.install(&mut slot.store, committed_revision);
    Ok(result)
}

fn spawn_hash_worker(
    state: Arc<Mutex<ConnectionState>>,
    lifecycle: Arc<ManagedLifecycle>,
    hashes: Arc<HashCoordinator>,
    token: Arc<AtomicBool>,
) {
    tokio::spawn(async move {
        'worker: loop {
            // Check cancellation before consuming the dirty flag. A trigger
            // that raced cancellation must survive into `finish_worker`, which
            // restarts with a fresh token.
            if token.load(Ordering::SeqCst) || lifecycle.is_shutting_down() {
                break 'worker;
            }
            let _ = hashes.take_dirty();
            // Capture the daemon target and the hash lifecycle ticket under
            // one state lock, then the namespace/fence under the slot lock.
            // This binds the eventual reconcile mutation to the exact
            // connection epoch that produced the `/list` request.
            let (snapshot, ticket) = {
                let state = match state.lock() {
                    Ok(state) => state,
                    Err(poisoned) => poisoned.into_inner(),
                };
                match (state.managed_rate_snapshot(), state.hash_daemon_binding()) {
                    (Ok(snapshot), Some(binding)) => {
                        let slot = hashes.lock_slot();
                        let Some(namespace) = slot.namespace.clone() else {
                            break 'worker;
                        };
                        (
                            snapshot,
                            HashWriteTicket {
                                epoch: state.epoch,
                                binding,
                                fence: slot.store.fence(),
                                namespace: Some(namespace),
                            },
                        )
                    }
                    _ => break 'worker,
                }
            };
            let Some(namespace) = ticket.namespace.clone() else {
                break 'worker;
            };
            // A transition may have cancelled the token after the capture
            // above; do not start a superseded `/list` request.
            if token.load(Ordering::SeqCst) || lifecycle.is_shutting_down() {
                break 'worker;
            }
            // Capture the exact cohort before the snapshot request starts.
            // A record accepted or modified while `/list` is in flight must
            // never be invalidated by that older response.
            let cohort = hashes.reconcile_cohort();
            let candidates = if !cohort.is_empty() {
                // Revalidate only that cohort against the fresh authenticated
                // owned-daemon queue before retaining/resuming it.
                let Ok(downloads) = snapshot.client.refresh().await else {
                    break 'worker;
                };
                if token.load(Ordering::SeqCst) || lifecycle.is_shutting_down() {
                    break 'worker;
                }
                let items: Vec<_> = downloads
                    .iter()
                    .map(crate::hash_state::QueueItemIdentity::from_download)
                    .collect();
                match mutate_hash_at_ticket(&state, &hashes, &ticket, |slot| {
                    if !slot.loaded {
                        return Err(BridgeError::State);
                    }
                    slot.store
                        .reconcile_cohort_and_candidates(&namespace, &items, &cohort)
                        .map_err(|_| BridgeError::State)
                }) {
                    Ok(candidates) => candidates,
                    Err(_) => break 'worker,
                }
            } else {
                hashes.candidates(&namespace)
            };
            if candidates.is_empty() {
                if hashes.take_dirty() {
                    continue 'worker;
                }
                break 'worker;
            }
            for candidate in candidates {
                if token.load(Ordering::SeqCst) || lifecycle.is_shutting_down() {
                    break 'worker;
                }
                let check_state = Arc::clone(&state);
                let check_token = Arc::clone(&token);
                let check_snapshot = snapshot.clone();
                let check_lifecycle = Arc::clone(&lifecycle);
                let current = move || {
                    if check_token.load(Ordering::SeqCst) || check_lifecycle.is_shutting_down() {
                        return false;
                    }
                    match check_state.lock() {
                        Ok(state) => {
                            !state.shutting_down && state.rate_write_is_current(&check_snapshot)
                        }
                        Err(_) => false,
                    }
                };
                match automatic_hash::hash_one(
                    &snapshot.client,
                    &candidate.id,
                    candidate.added_at,
                    &candidate.fingerprint,
                    &token,
                    current,
                )
                .await
                {
                    Ok(automatic_hash::HashOneOutcome::Completed(completed)) => {
                        if mutate_hash_at_ticket(&state, &hashes, &ticket, |slot| {
                            if !slot.loaded {
                                return Err(BridgeError::State);
                            }
                            slot.store
                                .mark_complete(
                                    &candidate.id,
                                    candidate.generation,
                                    candidate.fence,
                                    completed,
                                )
                                .map(|_| ())
                                .map_err(|_| BridgeError::State)
                        })
                        .is_err()
                        {
                            break 'worker;
                        }
                    }
                    Ok(automatic_hash::HashOneOutcome::Pending) => {}
                    Ok(automatic_hash::HashOneOutcome::Failed) => {
                        if mutate_hash_at_ticket(&state, &hashes, &ticket, |slot| {
                            if !slot.loaded {
                                return Err(BridgeError::State);
                            }
                            slot.store
                                .mark_failed(&candidate.id, candidate.generation, candidate.fence)
                                .map(|_| ())
                                .map_err(|_| BridgeError::State)
                        })
                        .is_err()
                        {
                            break 'worker;
                        }
                    }
                    Ok(automatic_hash::HashOneOutcome::Unavailable) => {
                        if mutate_hash_at_ticket(&state, &hashes, &ticket, |slot| {
                            if !slot.loaded {
                                return Err(BridgeError::State);
                            }
                            slot.store
                                .mark_unavailable(
                                    &candidate.id,
                                    candidate.generation,
                                    candidate.fence,
                                )
                                .map(|_| ())
                                .map_err(|_| BridgeError::State)
                        })
                        .is_err()
                        {
                            break 'worker;
                        }
                    }
                    Ok(automatic_hash::HashOneOutcome::Stale) => {
                        if mutate_hash_at_ticket(&state, &hashes, &ticket, |slot| {
                            if !slot.loaded {
                                return Err(BridgeError::State);
                            }
                            slot.store
                                .mark_stale(&candidate.id, candidate.generation, candidate.fence)
                                .map(|_| ())
                                .map_err(|_| BridgeError::State)
                        })
                        .is_err()
                        {
                            break 'worker;
                        }
                    }
                    Ok(automatic_hash::HashOneOutcome::Cancelled)
                    | Err(HashWorkError::Daemon)
                    | Err(HashWorkError::Internal) => break 'worker,
                }
            }
            if hashes.take_dirty() {
                continue 'worker;
            }
            break 'worker;
        }

        if let Some(next) = hashes.finish_worker(&token, !lifecycle.is_shutting_down()) {
            spawn_hash_worker(state, lifecycle, hashes, next);
        }
    });
}

#[cfg(test)]
#[derive(Clone)]
struct TestManagedConnection {
    client: Arc<SurgeClient>,
    pid: u32,
    exited: bool,
}

/// Upper bound on locally retained collision handles for one connection.
///
/// A presented prompt discards its handle when the UI cannot show it, and every
/// connection change clears the map. This cap only protects against a caller
/// that abandons prompts without either path running (for example a crashed
/// frontend), so an unbounded accumulation of one-use decision ids cannot
/// outlive the daemon's own pending-decision expiry.
const MAX_PENDING_COLLISIONS: usize = 128;

/// Binding from an authoritative queue snapshot's backend epoch to the exact
/// active connection that produced it.
///
/// This is only a connection-epoch fence. It does not make download ids stable
/// across connections, and it cannot cancel a request already sent through the
/// captured client. A switch after capture may still send to the old daemon;
/// callers must revalidate the epoch after a successful reply and must preserve
/// ambiguous transport/response failures instead of claiming nothing happened.
/// Passing this binding to an operation does not enforce that the operation
/// uses it; see [`QueueMutationSnapshot`] for the unenforced caller contract.
#[allow(dead_code)]
struct QueueSnapshotBinding {
    mode: ActiveConnection,
    #[allow(dead_code)]
    client: Arc<SurgeClient>,
    epoch: u64,
}

impl fmt::Debug for QueueSnapshotBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mode = match self.mode {
            ActiveConnection::None => "None",
            ActiveConnection::Manual => "Manual",
            ActiveConnection::Managed => "Managed",
        };
        f.debug_struct("QueueSnapshotBinding")
            .field("mode", &mode)
            .field("epoch", &self.epoch)
            .finish()
    }
}

#[derive(Default)]
struct ConnectionState {
    epoch: u64,
    start_generation: u64,
    starting: bool,
    shutting_down: bool,
    retiring: usize,
    manual: Option<Arc<SurgeClient>>,
    managed: Option<ManagedServer>,
    #[cfg(test)]
    test_managed: Option<TestManagedConnection>,
    hash_connection_id: Option<String>,
    active: ActiveConnection,
    /// Opaque local handle -> pending daemon collision decision. Entries are
    /// bound to the exact client and connection epoch that produced them and
    /// are cleared on every connection change. `Debug` is never derived.
    collisions: HashMap<String, PendingCollision>,
    /// Monotonic insertion order for the bounded map above.
    collision_seq: u64,
}

/// One daemon collision decision retained only in process memory.
///
/// The daemon's `decision_id` is a one-use capability, so it is never logged,
/// serialized, or sent to the frontend. The frontend receives only the map key
/// (`handle`). Claims are atomic (`remove`), so a second decision on the same
/// handle can never be sent.
struct PendingCollision {
    client: Arc<SurgeClient>,
    epoch: u64,
    decision_id: String,
    #[allow(dead_code)]
    filename: String,
    hash: bool,
    /// Insertion order, used only to evict the oldest handle at the cap.
    created: u64,
}

impl ConnectionState {
    fn active_snapshot(&self) -> Result<(Arc<SurgeClient>, u64), BridgeError> {
        self.active_mode_snapshot()
            .map(|(_, client, epoch)| (client, epoch))
    }

    /// Capture the active connection mode, client, and epoch together under the
    /// caller's lock. `mode` is always the mode of the returned `client`, so a
    /// caller cannot read a mode that was meant for a different connection.
    fn active_mode_snapshot(
        &self,
    ) -> Result<(ActiveConnection, Arc<SurgeClient>, u64), BridgeError> {
        match self.active {
            ActiveConnection::None => Err(BridgeError::NotConnected),
            ActiveConnection::Manual => {
                let client = self.manual.clone().ok_or(BridgeError::NotConnected)?;
                Ok((ActiveConnection::Manual, client, self.epoch))
            }
            ActiveConnection::Managed => {
                #[cfg(test)]
                if let Some(test) = self.test_managed.as_ref() {
                    if test.exited {
                        return Err(BridgeError::NotConnected);
                    }
                    return Ok((
                        ActiveConnection::Managed,
                        Arc::clone(&test.client),
                        self.epoch,
                    ));
                }
                let server = self.managed.as_ref().ok_or(BridgeError::NotConnected)?;
                if server.has_exited() {
                    return Err(BridgeError::NotConnected);
                }
                Ok((ActiveConnection::Managed, server.client(), self.epoch))
            }
        }
    }

    /// Validate a backend snapshot epoch and capture the exact active
    /// connection (mode plus client) under the caller's state lock.
    ///
    /// The epoch check runs before active-connection lookup so a snapshot from
    /// a superseded connection fails closed as `Superseded` even if the
    /// replacement is disconnected. Manual and managed connections both flow
    /// through `active_mode_snapshot`; no endpoint or token is returned or
    /// logged outside the captured client.
    #[allow(dead_code)]
    fn bind_snapshot_epoch(
        &self,
        snapshot_epoch: u64,
    ) -> Result<QueueSnapshotBinding, BridgeError> {
        if self.epoch != snapshot_epoch {
            return Err(BridgeError::Superseded);
        }
        let (mode, client, epoch) = self.active_mode_snapshot()?;
        Ok(QueueSnapshotBinding {
            mode,
            client,
            epoch,
        })
    }

    fn managed_rate_snapshot(&self) -> Result<ManagedRateSnapshot, BridgeError> {
        if self.active != ActiveConnection::Managed {
            return Err(BridgeError::NotConnected);
        }
        #[cfg(test)]
        if let Some(test) = self.test_managed.as_ref() {
            if test.exited {
                return Err(BridgeError::NotConnected);
            }
            return Ok(ManagedRateSnapshot {
                client: Arc::clone(&test.client),
                epoch: self.epoch,
                pid: test.pid,
            });
        }
        let server = self.managed.as_ref().ok_or(BridgeError::NotConnected)?;
        if server.has_exited() {
            return Err(BridgeError::NotConnected);
        }
        Ok(ManagedRateSnapshot {
            client: server.client(),
            epoch: self.epoch,
            pid: server.pid(),
        })
    }

    fn hash_daemon_binding(&self) -> Option<crate::hash_state::DaemonBinding> {
        if self.active != ActiveConnection::Managed {
            return None;
        }
        let connection_id = self.hash_connection_id.clone()?;
        #[cfg(test)]
        if let Some(test) = self.test_managed.as_ref() {
            if test.exited {
                return None;
            }
            return Some(crate::hash_state::DaemonBinding {
                connection_id,
                daemon_pid: test.pid,
            });
        }
        let server = self.managed.as_ref()?;
        if server.has_exited() {
            return None;
        }
        Some(crate::hash_state::DaemonBinding {
            connection_id,
            daemon_pid: server.pid(),
        })
    }

    fn managed_location_snapshot(&self) -> Result<ManagedRateSnapshot, BridgeError> {
        if self.active == ActiveConnection::Manual {
            return Err(BridgeError::ManagedConnectionRequired);
        }
        self.managed_rate_snapshot()
    }

    /// Same managed-only target as a location read, used for settings writes.
    fn managed_settings_snapshot(&self) -> Result<ManagedRateSnapshot, BridgeError> {
        if self.active == ActiveConnection::Manual {
            return Err(BridgeError::ManagedConnectionRequired);
        }
        self.managed_rate_snapshot()
    }

    fn rate_write_is_current(&self, snapshot: &ManagedRateSnapshot) -> bool {
        if self.epoch != snapshot.epoch || self.active != ActiveConnection::Managed {
            return false;
        }
        #[cfg(test)]
        if let Some(test) = self.test_managed.as_ref() {
            return !test.exited && test.pid == snapshot.pid;
        }
        self.managed
            .as_ref()
            .is_some_and(|server| !server.has_exited() && server.pid() == snapshot.pid)
    }

    fn clear_active(&mut self) {
        self.manual = None;
        self.hash_connection_id = None;
        self.active = ActiveConnection::None;
        // A collision decision is bound to one exact client + epoch. Any
        // connection change invalidates every not-yet-issued retained
        // decision; stale handles must fail closed rather than reach a
        // replacement daemon. An already-issued POST is fenced by
        // `resolve_download_collision` when its reply arrives.
        self.collisions.clear();
        #[cfg(test)]
        {
            self.test_managed = None;
        }
    }

    fn mark_retirement(&mut self) {
        self.retiring = self.retiring.saturating_add(1);
    }

    fn finish_retirement(&mut self) {
        self.retiring = self.retiring.saturating_sub(1);
    }

    fn can_begin_managed_start(&self) -> Result<(), ManagedError> {
        if self.shutting_down {
            return Err(ManagedError::ShuttingDown);
        }
        if self.starting {
            return Err(ManagedError::AlreadyStarted);
        }
        if let Some(server) = self.managed.as_ref() {
            // A live daemon that is still the active managed connection keeps
            // the single-start invariant. Anything else (a crashed child or a
            // daemon that is no longer reachable because another connection
            // superseded it) must not block an explicit restart: retire it
            // outside the lock and free the slot.
            if self.active == ActiveConnection::Managed && !server.has_exited() {
                return Err(ManagedError::AlreadyStarted);
            }
        }
        Ok(())
    }

    fn begin_managed_start(
        &mut self,
    ) -> Result<(ManagedStartTicket, Option<ManagedServer>), ManagedError> {
        self.can_begin_managed_start()?;
        // Remove the old daemon under the lock, but never shut it down while
        // holding the lock: the caller performs the bounded network/process
        // retirement after the guard is released.
        let retired = self.managed.take();
        self.start_generation = self.start_generation.wrapping_add(1);
        self.starting = true;
        self.epoch = self.epoch.wrapping_add(1);
        self.clear_active();
        Ok((
            ManagedStartTicket {
                generation: self.start_generation,
                epoch: self.epoch,
            },
            retired,
        ))
    }

    fn abort_managed_start(&mut self, ticket: ManagedStartTicket) {
        if self.starting && self.start_generation == ticket.generation {
            self.starting = false;
        }
    }

    /// Decide whether a completed startup may become the active connection.
    ///
    /// A `false` result means the startup lost the connection-epoch race. The
    /// caller must drop the newly started server (the reclaimed pid is never
    /// trusted) so a superseded startup cannot leave an unreachable daemon
    /// behind. An error means the claim was invalidated by shutdown and the
    /// server must also drop.
    fn decide_managed_finish(&mut self, ticket: ManagedStartTicket) -> Result<bool, ManagedError> {
        if self.shutting_down {
            return Err(ManagedError::ShuttingDown);
        }
        if self.start_generation != ticket.generation || !self.starting {
            return Err(ManagedError::Superseded);
        }
        self.starting = false;
        Ok(self.epoch == ticket.epoch
            && self.active == ActiveConnection::None
            && self.manual.is_none())
    }
}

/// RAII claim for one managed startup.
///
/// If the command future is cancelled (frontend drop, timeout, runtime
/// shutdown) before disarming, `Drop` releases the claim and replaces it with
/// a retirement fence that remains until the real owner thread exits/reaps the
/// child. The lifecycle operation is handed directly to that cleanup watcher,
/// so app-exit drain cannot observe a zero gap on mere future cancellation.
struct ManagedStartGuard {
    state: Arc<Mutex<ConnectionState>>,
    ticket: ManagedStartTicket,
    owner: OwnerLifetime,
    operation: Option<LifecycleOperation>,
    finished: bool,
}

impl ManagedStartGuard {
    fn new(
        manager: &ConnectionManager,
        ticket: ManagedStartTicket,
        owner: OwnerLifetime,
        operation: LifecycleOperation,
    ) -> Self {
        Self {
            state: Arc::clone(&manager.state),
            ticket,
            owner,
            operation: Some(operation),
            finished: false,
        }
    }

    fn disarm(mut self) {
        self.finished = true;
    }
}

impl Drop for ManagedStartGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        self.finished = true;
        let operation = match self.operation.take() {
            Some(operation) => operation,
            None => return,
        };
        self.owner.finish_if_unstarted();
        {
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.abort_managed_start(self.ticket);
            state.mark_retirement();
        }
        spawn_owner_cleanup(Arc::clone(&self.state), self.owner.clone(), operation, true);
    }
}

#[cfg(test)]
#[derive(Default)]
struct VerifiedPause {
    inner: std::sync::Mutex<Option<VerifiedPauseArmed>>,
}

#[cfg(test)]
struct VerifiedPauseArmed {
    entered: std::sync::mpsc::Sender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
impl VerifiedPause {
    #[cfg(target_os = "linux")]
    fn arm(&self) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = Some(VerifiedPauseArmed {
            entered,
            release: release_rx,
        });
        (entered_rx, release)
    }

    #[cfg(target_os = "linux")]
    fn clear(&self) {
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = None;
    }

    fn wait(&self) {
        let inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        if let Some(pause) = inner.as_ref() {
            let _ = pause.entered.send(());
            let _ = pause
                .release
                .recv_timeout(std::time::Duration::from_secs(5));
        }
    }
}

/// Dedicated ordering seam for the future queue-pause command.
///
/// Unlike [`VerifiedPause`], an automatic release (sender dropped by test
/// cleanup or a wait timeout) is a hard test failure rather than a silent
/// continuation that could make a post/reconnect ordering race look valid.
#[cfg(test)]
#[derive(Default)]
struct QueuePauseSeam {
    inner: std::sync::Mutex<Option<QueuePauseArmed>>,
}

#[cfg(test)]
struct QueuePauseArmed {
    entered: std::sync::mpsc::SyncSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
impl QueuePauseSeam {
    #[cfg(target_os = "linux")]
    fn arm(
        &self,
    ) -> (
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::SyncSender<()>,
    ) {
        let (entered, entered_rx) = std::sync::mpsc::sync_channel(1);
        let (release, release_rx) = std::sync::mpsc::sync_channel(1);
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = Some(QueuePauseArmed {
            entered,
            release: release_rx,
        });
        (entered_rx, release)
    }

    #[cfg(target_os = "linux")]
    fn clear(&self) {
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = None;
    }

    #[allow(dead_code)]
    fn wait(&self) {
        let inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        let Some(pause) = inner.as_ref() else {
            return;
        };
        if pause.entered.try_send(()).is_err() {
            panic!("queue pause send seam reached without an observing test");
        }
        match pause
            .release
            .recv_timeout(std::time::Duration::from_secs(5))
        {
            Ok(()) => {}
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                panic!("queue pause send seam timed out before explicit test release")
            }
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
                panic!("queue pause send seam auto-released before explicit test release")
            }
        }
    }
}

/// Test-only ordering seam on the queue-mutation reservation path.
///
/// Armed after the worker owns the queue gate permit and before it takes the
/// connection-state and lifecycle locks to reserve the snapshot binding. This
/// lets a test deterministically let a reconnect, disconnect, or shutdown win
/// before that reservation. The wait is asynchronous so pausing an admitted
/// worker here does not block a Tokio runtime worker thread, and both waiting
/// and release are bounded. As with [`QueuePauseSeam`], dropping or timing out
/// an armed release is a hard test failure instead of a silent race.
///
/// The worker's poison guard is already armed while it is paused here, before
/// reservation. A panic or abort at this point therefore poisons the gate even
/// though the operation closure was never invoked and nothing was sent.
#[cfg(test)]
#[derive(Default)]
struct QueueMutationReservationSeam {
    inner: std::sync::Mutex<Option<QueueMutationReservationArmed>>,
}

#[cfg(test)]
struct QueueMutationReservationArmed {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
impl QueueMutationReservationSeam {
    #[allow(dead_code)]
    fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered, entered_rx) = tokio::sync::oneshot::channel();
        let (release, release_rx) = tokio::sync::oneshot::channel();
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = Some(QueueMutationReservationArmed {
            entered,
            release: release_rx,
        });
        (entered_rx, release)
    }

    #[allow(dead_code)]
    fn clear(&self) {
        let mut inner = match self.inner.lock() {
            Ok(inner) => inner,
            Err(poisoned) => poisoned.into_inner(),
        };
        *inner = None;
    }

    async fn wait(&self) {
        let pause = {
            let mut inner = match self.inner.lock() {
                Ok(inner) => inner,
                Err(poisoned) => poisoned.into_inner(),
            };
            inner.take()
        };
        let Some(pause) = pause else {
            return;
        };
        if pause.entered.send(()).is_err() {
            panic!("queue mutation reservation seam reached without an observing test");
        }
        match tokio::time::timeout(std::time::Duration::from_secs(5), pause.release).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                panic!("queue mutation reservation seam auto-released before explicit test release")
            }
            Err(_) => {
                panic!("queue mutation reservation seam timed out before explicit test release")
            }
        }
    }
}

/// Opaque manager-generation snapshot for one queue mutation attempt.
///
/// HARD INVARIANT (still unwired): this primitive has not been wired to any
/// queue command, UI, route, or real mutator. The gate reserves the snapshot
/// epoch atomically against lifecycle shutdown and connection state after the
/// queue permit is acquired, and passes the captured
/// [`QueueSnapshotBinding`] (`mode`, exact `Arc<SurgeClient>`, and `epoch`) to
/// the operation closure. Passing that binding is not a compiler- or
/// runtime-enforced no-retarget guarantee: the closure can IGNORE the passed
/// binding and capture the manager (or otherwise re-read a live client), so
/// no-retarget is an UNENFORCED CALLER CONTRACT. Real queue actions remain
/// unwired until a hardened capability prevents manager relookup on the
/// operation path or call-site proof is provided. A reservation that wins may
/// still send to the old captured client after a reconnect; this does not pin
/// the physical daemon/listener or prove server-side effects terminal.
#[allow(dead_code)]
#[derive(Clone, Copy)]
struct QueueMutationSnapshot {
    epoch: u64,
}

/// Production closure result contract for queue mutations.
///
/// Production closures can only return `RequestResult`, which never proves
/// daemon-side queue terminality. The synthetic explicit-terminal variant is
/// compiled only for tests.
#[allow(dead_code)]
enum QueueMutationCompletion<T> {
    RequestResult(Result<T, BridgeError>),
    #[cfg(test)]
    ExplicitProvenTerminal(Result<T, BridgeError>),
}

#[allow(dead_code)]
#[derive(Clone, Copy)]
enum QueueMutationTerminal {
    NotDispatched,
    Ambiguous,
    #[cfg(test)]
    ExplicitProvenTerminal,
}

/// Maximum number of queue mutation workers admitted concurrently per manager:
/// one gate holder plus a small fixed number of already-admitted waiters. A
/// request beyond this bound is rejected before any task or lifecycle ticket
/// is created, so constrained devices and shutdown cannot accumulate unbounded
/// detached waiters.
const QUEUE_MUTATION_ADMISSION_LIMIT: usize = 4;

/// Per-manager queue mutation serialization and permanent poison state.
///
/// The poison is one-way for the lifetime of this manager: no connection
/// transition clears it. This primitive is intentionally not wired to any
/// queue command yet; see [`QueueMutationSnapshot`] for the hard unwired
/// invariant.
#[allow(dead_code)]
struct QueueMutationGate {
    semaphore: Arc<tokio::sync::Semaphore>,
    admission: Arc<tokio::sync::Semaphore>,
    poisoned: AtomicBool,
    #[cfg(test)]
    guard_event_recorder: Mutex<Option<Arc<QueueMutationGuardEventRecorder>>>,
}

impl Default for QueueMutationGate {
    fn default() -> Self {
        Self {
            semaphore: Arc::new(tokio::sync::Semaphore::new(1)),
            admission: Arc::new(tokio::sync::Semaphore::new(QUEUE_MUTATION_ADMISSION_LIMIT)),
            poisoned: AtomicBool::new(false),
            #[cfg(test)]
            guard_event_recorder: Mutex::new(None),
        }
    }
}

impl QueueMutationGate {
    fn try_admit(&self) -> Option<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&self.admission).try_acquire_owned().ok()
    }

    #[cfg(test)]
    fn guard_event_recorder(&self) -> Option<Arc<QueueMutationGuardEventRecorder>> {
        let slot = match self.guard_event_recorder.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        slot.clone()
    }
}

#[allow(dead_code)]
struct QueueMutationGuard {
    gate: Arc<QueueMutationGate>,
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    armed: bool,
    #[cfg(test)]
    worker_id: u64,
    #[cfg(test)]
    event_recorder: Option<Arc<QueueMutationGuardEventRecorder>>,
}

#[allow(dead_code)]
impl QueueMutationGuard {
    fn new(
        gate: Arc<QueueMutationGate>,
        permit: tokio::sync::OwnedSemaphorePermit,
        worker_id: u64,
    ) -> Self {
        #[cfg(not(test))]
        let _ = worker_id;
        #[cfg(test)]
        let event_recorder = gate.guard_event_recorder();
        Self {
            gate,
            permit: Some(permit),
            armed: true,
            #[cfg(test)]
            worker_id,
            #[cfg(test)]
            event_recorder,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }

    fn commit_poison(&mut self) {
        if !self.armed {
            return;
        }
        self.gate.poisoned.store(true, Ordering::SeqCst);
        self.armed = false;
        #[cfg(test)]
        self.record(QueueMutationGuardEvent::PoisonCommitted {
            worker_id: self.worker_id,
        });
    }

    #[cfg(test)]
    fn record(&self, event: QueueMutationGuardEvent) {
        if let Some(recorder) = self.event_recorder.as_ref() {
            recorder.record(event);
        }
    }
}

impl Drop for QueueMutationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.gate.poisoned.store(true, Ordering::SeqCst);
            self.armed = false;
            #[cfg(test)]
            self.record(QueueMutationGuardEvent::PoisonCommitted {
                worker_id: self.worker_id,
            });
        }
        #[cfg(test)]
        self.record(QueueMutationGuardEvent::BeforePermitDrop {
            worker_id: self.worker_id,
        });
        let permit = self.permit.take();
        drop(permit);
        #[cfg(test)]
        self.record(QueueMutationGuardEvent::AfterPermitDrop {
            worker_id: self.worker_id,
        });
    }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum QueueMutationGuardEvent {
    PoisonCommitted { worker_id: u64 },
    BeforePermitDrop { worker_id: u64 },
    AfterPermitDrop { worker_id: u64 },
}

#[cfg(test)]
const QUEUE_MUTATION_GUARD_EVENT_CAPACITY: usize = 1024;

#[cfg(test)]
const QUEUE_MUTATION_GUARD_EVENT_NONE: u8 = 0;
#[cfg(test)]
const QUEUE_MUTATION_GUARD_EVENT_POISON_COMMITTED: u8 = 1;
#[cfg(test)]
const QUEUE_MUTATION_GUARD_EVENT_BEFORE_PERMIT_DROP: u8 = 2;
#[cfg(test)]
const QUEUE_MUTATION_GUARD_EVENT_AFTER_PERMIT_DROP: u8 = 3;

/// Synchronous, lock-free, fixed-capacity guard-event recorder.
///
/// `record` only performs atomic slot reservations/stores; it never waits on a
/// lock, blocks, panics, allocates, or spawns, including while a guard is
/// unwinding on panic or being dropped during abort cancellation. Overflow is
/// recorded in a sticky flag and makes `snapshot` fail deterministically; a
/// concurrent/unseen slot also fails `snapshot` deterministically rather than
/// returning partial events.
#[cfg(test)]
struct QueueMutationGuardEventRecorder {
    kinds: [AtomicU8; QUEUE_MUTATION_GUARD_EVENT_CAPACITY],
    worker_ids: [AtomicU64; QUEUE_MUTATION_GUARD_EVENT_CAPACITY],
    len: AtomicUsize,
    overflowed: AtomicBool,
}

#[cfg(test)]
impl QueueMutationGuardEventRecorder {
    fn new() -> Self {
        Self {
            kinds: std::array::from_fn(|_| AtomicU8::new(QUEUE_MUTATION_GUARD_EVENT_NONE)),
            worker_ids: std::array::from_fn(|_| AtomicU64::new(0)),
            len: AtomicUsize::new(0),
            overflowed: AtomicBool::new(false),
        }
    }

    fn record(&self, event: QueueMutationGuardEvent) {
        let (kind, worker_id) = match event {
            QueueMutationGuardEvent::PoisonCommitted { worker_id } => {
                (QUEUE_MUTATION_GUARD_EVENT_POISON_COMMITTED, worker_id)
            }
            QueueMutationGuardEvent::BeforePermitDrop { worker_id } => {
                (QUEUE_MUTATION_GUARD_EVENT_BEFORE_PERMIT_DROP, worker_id)
            }
            QueueMutationGuardEvent::AfterPermitDrop { worker_id } => {
                (QUEUE_MUTATION_GUARD_EVENT_AFTER_PERMIT_DROP, worker_id)
            }
        };
        let index = self.len.fetch_add(1, Ordering::AcqRel);
        if index >= QUEUE_MUTATION_GUARD_EVENT_CAPACITY {
            self.overflowed.store(true, Ordering::Release);
            return;
        }
        self.worker_ids[index].store(worker_id, Ordering::Relaxed);
        self.kinds[index].store(kind, Ordering::Release);
    }

    fn snapshot(&self) -> Vec<QueueMutationGuardEvent> {
        assert!(
            !self.overflowed.load(Ordering::Acquire),
            "queue mutation guard event recorder overflowed its fixed capacity"
        );
        let recorded = self.len.load(Ordering::Acquire);
        assert!(
            recorded <= QUEUE_MUTATION_GUARD_EVENT_CAPACITY,
            "queue mutation guard event recorder exceeded its fixed capacity"
        );
        let mut events = Vec::with_capacity(recorded);
        for index in 0..recorded {
            let kind = self.kinds[index].load(Ordering::Acquire);
            let worker_id = self.worker_ids[index].load(Ordering::Relaxed);
            let event = match kind {
                QUEUE_MUTATION_GUARD_EVENT_POISON_COMMITTED => {
                    QueueMutationGuardEvent::PoisonCommitted { worker_id }
                }
                QUEUE_MUTATION_GUARD_EVENT_BEFORE_PERMIT_DROP => {
                    QueueMutationGuardEvent::BeforePermitDrop { worker_id }
                }
                QUEUE_MUTATION_GUARD_EVENT_AFTER_PERMIT_DROP => {
                    QueueMutationGuardEvent::AfterPermitDrop { worker_id }
                }
                _ => panic!(
                    "queue mutation guard event recorder observed an incomplete slot; snapshot only after joining workers"
                ),
            };
            events.push(event);
        }
        events
    }
}

#[cfg(test)]
struct QueueMutationBeforeUnlockBarrier {
    armed: Mutex<bool>,
    reached: tokio::sync::watch::Sender<bool>,
    release: tokio::sync::watch::Sender<bool>,
}

#[cfg(test)]
impl QueueMutationBeforeUnlockBarrier {
    fn new() -> (
        Arc<Self>,
        tokio::sync::watch::Receiver<bool>,
        tokio::sync::watch::Receiver<bool>,
    ) {
        let (reached, reached_rx) = tokio::sync::watch::channel(false);
        let (release, release_rx) = tokio::sync::watch::channel(false);
        (
            Arc::new(Self {
                armed: Mutex::new(false),
                reached,
                release,
            }),
            reached_rx,
            release_rx,
        )
    }

    fn arm(&self) {
        let mut armed = match self.armed.lock() {
            Ok(armed) => armed,
            Err(poisoned) => poisoned.into_inner(),
        };
        *armed = true;
    }

    fn release(&self) {
        let _ = self.release.send_replace(true);
    }

    async fn reach_and_wait(&self, release_rx: &mut tokio::sync::watch::Receiver<bool>) {
        let armed = {
            let armed = match self.armed.lock() {
                Ok(armed) => armed,
                Err(poisoned) => poisoned.into_inner(),
            };
            *armed
        };
        if !armed {
            return;
        }
        let _ = self.reached.send_replace(true);
        if release_rx.wait_for(|released| *released).await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

#[cfg(test)]
struct ObservedQueueGateAcquire<F> {
    inner: std::pin::Pin<Box<F>>,
    waiting_tx: tokio::sync::watch::Sender<bool>,
    signalled: bool,
}

#[cfg(test)]
impl<F> Unpin for ObservedQueueGateAcquire<F> {}

#[cfg(test)]
impl<F: Future> Future for ObservedQueueGateAcquire<F> {
    type Output = F::Output;

    fn poll(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        let this = self.get_mut();
        let output = this.inner.as_mut().poll(cx);
        if output.is_pending() && !this.signalled {
            this.signalled = true;
            let _ = this.waiting_tx.send_replace(true);
        }
        output
    }
}

#[cfg(test)]
#[allow(dead_code)]
async fn acquire_queue_gate(
    gate: &QueueMutationGate,
    waiting_tx: tokio::sync::watch::Sender<bool>,
) -> Option<tokio::sync::OwnedSemaphorePermit> {
    let acquire = Arc::clone(&gate.semaphore).acquire_owned();
    let observed = ObservedQueueGateAcquire {
        inner: Box::pin(acquire),
        waiting_tx,
        signalled: false,
    };
    observed.await.ok()
}

#[cfg(not(test))]
#[allow(dead_code)]
async fn acquire_queue_gate(gate: &QueueMutationGate) -> Option<tokio::sync::OwnedSemaphorePermit> {
    Arc::clone(&gate.semaphore).acquire_owned().await.ok()
}

/// Atomically reserve one queue mutation against lifecycle shutdown and the
/// current connection state after the queue gate permit has been acquired.
///
/// Preserves the existing state -> lifecycle lock order used by location-launch
/// reservation: shutdown publishes its lifecycle fence under the lifecycle
/// lock and releases it before taking the connection state. A shutdown that
/// wins first is observed here and rejects before dispatch as `Superseded`
/// without poisoning on this ordinary rejected-dispatch path. Because the
/// worker's guard is already armed before this reservation, a panic or abort
/// before reservation still poisons even though nothing was sent; do not read
/// the no-poison rejection path as covering panic/abort. Otherwise
/// [`ConnectionState::bind_snapshot_epoch`] captures the exact active client
/// Arc, mode, and epoch under the same state lock, so a later reconnect cannot
/// substitute a replacement client. Both locks are released before the caller
/// invokes the operation closure or performs network work.
#[allow(dead_code)]
fn reserve_queue_mutation_binding(
    state: &Arc<Mutex<ConnectionState>>,
    lifecycle: &Arc<ManagedLifecycle>,
    gate: &QueueMutationGate,
    snapshot_epoch: u64,
) -> Result<QueueSnapshotBinding, BridgeError> {
    let state = state.lock().map_err(|_| BridgeError::State)?;
    let lifecycle_state = lifecycle.lock();
    if state.shutting_down || lifecycle_state.shutting_down {
        return Err(BridgeError::Superseded);
    }
    if state.epoch != snapshot_epoch || state.active == ActiveConnection::None {
        return Err(BridgeError::Superseded);
    }
    if gate.poisoned.load(Ordering::SeqCst) {
        return Err(BridgeError::BulkUnconfirmed);
    }
    state
        .bind_snapshot_epoch(snapshot_epoch)
        .map_err(|error| match error {
            BridgeError::NotConnected => BridgeError::Superseded,
            other => other,
        })
}

#[allow(dead_code)]
struct QueueMutationCaller<T> {
    result_rx: tokio::sync::oneshot::Receiver<Result<T, BridgeError>>,
}

#[allow(dead_code)]
impl<T: Send + 'static> QueueMutationCaller<T> {
    async fn wait(self) -> Result<T, BridgeError> {
        match self.result_rx.await {
            Ok(result) => result,
            Err(_) => Err(BridgeError::State),
        }
    }
}

#[allow(dead_code)]
struct QueueMutationWorker {
    join: Option<tokio::task::JoinHandle<()>>,
    #[cfg(test)]
    worker_id: u64,
    #[cfg(test)]
    waiting_rx: tokio::sync::watch::Receiver<bool>,
    #[cfg(test)]
    before_unlock_barrier: Arc<QueueMutationBeforeUnlockBarrier>,
    #[cfg(test)]
    before_unlock_reached_rx: tokio::sync::watch::Receiver<bool>,
}

#[allow(dead_code)]
impl QueueMutationWorker {
    async fn join(&mut self) -> Result<(), tokio::task::JoinError> {
        match self.join.as_mut() {
            Some(join) => join.await,
            None => Ok(()),
        }
    }

    #[cfg(test)]
    fn abort(&self) {
        if let Some(join) = self.join.as_ref() {
            join.abort();
        }
    }

    #[cfg(test)]
    fn worker_id(&self) -> u64 {
        self.worker_id
    }

    #[cfg(test)]
    fn has_worker_task(&self) -> bool {
        self.join.is_some()
    }

    #[cfg(test)]
    fn without_worker_task() -> Self {
        let (_, waiting_rx) = tokio::sync::watch::channel(false);
        let (before_unlock_barrier, before_unlock_reached_rx, _release_rx) =
            QueueMutationBeforeUnlockBarrier::new();
        Self {
            join: None,
            worker_id: 0,
            waiting_rx,
            before_unlock_barrier,
            before_unlock_reached_rx,
        }
    }

    #[cfg(test)]
    async fn wait_until_waiting_at_gate(&self) {
        let mut rx = self.waiting_rx.clone();
        if rx.wait_for(|observed| *observed).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    #[cfg(test)]
    async fn wait_until_at_before_unlock_barrier(&self) {
        let mut rx = self.before_unlock_reached_rx.clone();
        if rx.wait_for(|reached| *reached).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    #[cfg(test)]
    fn arm_before_unlock_barrier(&self) {
        self.before_unlock_barrier.arm();
    }

    #[cfg(test)]
    fn release_before_unlock_barrier(&self) {
        self.before_unlock_barrier.release();
    }
}

static NEXT_QUEUE_MUTATION_WORKER_ID: AtomicU64 = AtomicU64::new(1);

#[allow(dead_code)]
fn classify_queue_mutation<T>(
    completion: QueueMutationCompletion<T>,
) -> (Result<T, BridgeError>, QueueMutationTerminal) {
    match completion {
        QueueMutationCompletion::RequestResult(Ok(_))
        | QueueMutationCompletion::RequestResult(Err(BridgeError::Superseded)) => (
            Err(BridgeError::BulkUnconfirmed),
            QueueMutationTerminal::Ambiguous,
        ),
        QueueMutationCompletion::RequestResult(Err(error)) => {
            (Err(error), QueueMutationTerminal::Ambiguous)
        }
        #[cfg(test)]
        QueueMutationCompletion::ExplicitProvenTerminal(Ok(value)) => {
            (Ok(value), QueueMutationTerminal::ExplicitProvenTerminal)
        }
        #[cfg(test)]
        QueueMutationCompletion::ExplicitProvenTerminal(Err(error)) => {
            (Err(error), QueueMutationTerminal::Ambiguous)
        }
    }
}

/// Owns the single active Surge connection and, once started, the single
/// owned managed daemon.
///
/// `epoch` is a monotonic fence: every `connect`/`disconnect`/managed start
/// bumps it, and a completed network call is discarded unless its epoch is
/// still current. That stops a slow earlier operation from overwriting a
/// newer connection (or a `disconnect`). The mutex is never held across an
/// `await`; managed calls clone the server's `Arc<SurgeClient>` and leave the
/// owned server in place, so cancellation cannot drop the child or strand a
/// lease. Concurrent polling and control calls share the same pinned client.
#[derive(Default)]
pub struct ConnectionManager {
    state: Arc<Mutex<ConnectionState>>,
    lifecycle: Arc<ManagedLifecycle>,
    progress: Arc<ProgressStream>,
    rate_writer: Arc<RateWriter>,
    settings_writer: Arc<SettingsWriteGate>,
    queue_mutation_gate: Arc<QueueMutationGate>,
    location_validation: Arc<LocationValidationGate>,
    location_launch: Arc<LocationLaunchGate>,
    hashes: Arc<HashCoordinator>,
    #[cfg(test)]
    verified_pause: VerifiedPause,
    #[cfg(test)]
    verified_list_pause: VerifiedPause,
    #[cfg(test)]
    record_intents_pause: VerifiedPause,
    #[cfg(all(test, target_os = "linux"))]
    add_mode_pause: VerifiedPause,
    #[cfg(test)]
    lifecycle_fence_pause: VerifiedPause,
    /// Test-only ordering seam for the future `pause_from_queue_snapshot`
    /// implementation (after capture/bind and before the POST). No production
    /// pause command exists yet, so production must not call this seam now.
    #[cfg(test)]
    #[allow(dead_code)]
    queue_pause_send_pause: QueuePauseSeam,
    /// Test-only ordering seam inside the queue-mutation reservation path.
    #[cfg(test)]
    #[allow(dead_code)]
    queue_mutation_reservation_seam: Arc<QueueMutationReservationSeam>,
    /// Deterministic collision handles for tests. A runner that needs exact
    /// handles installs a queue here; normal tests still exercise the real
    /// sequence+nonce generator.
    #[cfg(test)]
    collision_handle_override: Mutex<Option<std::collections::VecDeque<String>>>,
}

impl fmt::Debug for ConnectionManager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let connected = match self.state.lock() {
            Ok(state) => state.active != ActiveConnection::None,
            Err(poisoned) => poisoned.into_inner().active != ActiveConnection::None,
        };
        f.debug_struct("ConnectionManager")
            .field("connected", &connected)
            .finish()
    }
}

impl ConnectionManager {
    /// Authenticate against the Surge instance and store the connection.
    ///
    /// Any owned managed daemon is detached under the lock and retired outside
    /// it before the manual network round-trip, so a manual switch never leaves
    /// the superseded daemon alive but unreachable. A failed or superseded
    /// manual attempt cannot orphan it either: the retired server is consumed
    /// by the bounded shutdown below on every path (cancellation falls back to
    /// `ManagedServer::drop`). The manual listener is never sent `/shutdown`;
    /// only the retired server's own pinned managed client is used for that.
    pub async fn connect(
        &self,
        endpoint: &str,
        token: &str,
    ) -> Result<Vec<QueueItemDto>, BridgeError> {
        // A replacement connection must never leave the previous stream or
        // hash worker reading from the superseded daemon.
        self.progress.stop();
        // Hold the lifecycle operation only across taking and retiring the old
        // daemon. If app shutdown has already started, the shutdown path owns
        // any remaining server and this attempt must not cancel/fence it.
        let lifecycle = match self.lifecycle.begin_operation() {
            Some(guard) => guard,
            None => return Err(BridgeError::Superseded),
        };
        let (epoch, retired, retirement_registered) = {
            // Cancel and fence under one gate so a trigger cannot start a new
            // uncancelled worker between the two operations.
            let _lifecycle = self.hashes.lock_lifecycle();
            self.hashes.cancel_worker();
            #[cfg(test)]
            self.lifecycle_fence_pause.wait();
            let mut state = self.state.lock().map_err(|_| BridgeError::State)?;
            let mut slot = self.hashes.lock_slot();
            slot.store.fence_in_flight();
            state.epoch = state.epoch.wrapping_add(1);
            state.clear_active();
            let retired = state.managed.take();
            let registered = if retired.is_some() {
                state.mark_retirement();
                true
            } else {
                false
            };
            (state.epoch, retired, registered)
        };

        // Keep the retirement visible until the owned child has actually been
        // retired, so a new managed start cannot bind the fixed port while the
        // old daemon is still draining. No lock is held across the await.
        let retirement = if retirement_registered {
            let owner = retired
                .as_ref()
                .map(|server| server.owner_lifetime())
                .expect("registered retirement must own a server");
            Some(self.retirement_guard_for(owner))
        } else {
            None
        };
        // Retire the old owned daemon outside the lock. No lock is held while
        // the authenticated /shutdown request or the child-exit wait runs.
        if let Some(server) = retired {
            let _ = server.shutdown().await;
        }
        drop(retirement);
        drop(lifecycle);

        // Network runs without the lock held.
        let client = SurgeClient::connect(endpoint, token).await?;
        let items = project(client.list_downloads());

        {
            let mut state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.epoch != epoch {
                return Err(BridgeError::Superseded);
            }
            state.manual = Some(Arc::new(client));
            state.active = ActiveConnection::Manual;
        }

        Ok(items)
    }

    /// Claim the single managed-start slot and reserve a connection epoch.
    ///
    /// Returns any superseded/crashed server that was removed from state. The
    /// caller must retire it outside the state lock (bounded graceful
    /// shutdown), so network work never runs while the lock is held.
    fn begin_managed_start(
        &self,
    ) -> Result<(ManagedStartTicket, Option<ManagedServer>), ManagedError> {
        let _lifecycle = self.hashes.lock_lifecycle();
        // Reject an invalid start before touching the progress stream, worker,
        // or fence. A concurrent valid claim or shutdown must not disturb the
        // work that already belongs to the current lifecycle.
        {
            let state = self.state.lock().map_err(|_| ManagedError::State)?;
            state.can_begin_managed_start()?;
        }
        self.progress.stop();
        self.hashes.cancel_worker();
        #[cfg(test)]
        self.lifecycle_fence_pause.wait();
        let mut state = self.state.lock().map_err(|_| ManagedError::State)?;
        let mut slot = self.hashes.lock_slot();
        slot.store.fence_in_flight();
        state.begin_managed_start()
    }

    fn register_retirement(&self) {
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.mark_retirement();
    }

    #[cfg(test)]
    fn retirement_guard(&self) -> RetirementGuard {
        self.retirement_guard_owner(None)
    }

    fn retirement_guard_for(&self, owner: OwnerLifetime) -> RetirementGuard {
        self.retirement_guard_owner(Some(owner))
    }

    fn retirement_guard_owner(&self, owner: Option<OwnerLifetime>) -> RetirementGuard {
        RetirementGuard {
            state: Arc::clone(&self.state),
            lifecycle: Arc::clone(&self.lifecycle),
            owner,
            armed: true,
        }
    }

    /// Wait, within a fixed bound, for retirements that were detached before
    /// this start claimed the slot. `own` counts the retirement registered by
    /// this start itself, which has not begun yet.
    async fn wait_for_prior_retirements(
        &self,
        own: usize,
        timeout: Duration,
    ) -> Result<(), ManagedError> {
        let deadline = Instant::now() + timeout;
        loop {
            if self.lifecycle.is_shutting_down() {
                return Err(ManagedError::ShuttingDown);
            }
            {
                let state = self.state.lock().map_err(|_| ManagedError::State)?;
                if state.retiring <= own {
                    return Ok(());
                }
            }
            if Instant::now() >= deadline {
                return Err(ManagedError::Retry);
            }
            tokio::time::sleep(RETIREMENT_POLL_INTERVAL).await;
        }
    }

    /// Release a failed managed-start claim without touching a newer start.
    #[cfg(test)]
    fn abort_managed_start(&self, ticket: ManagedStartTicket) {
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.abort_managed_start(ticket);
    }

    /// Install a successfully started owned server.
    ///
    /// The server is retained only when it is still the current epoch's active
    /// managed connection. If a `connect`/`disconnect`/newer start won the
    /// race, the just-started server is retired here with the same bounded
    /// graceful shutdown used everywhere else, instead of being left alive but
    /// unreachable and blocking the next explicit restart. `Superseded` is
    /// returned without exposing any detail.
    fn finish_managed_start(
        &self,
        ticket: ManagedStartTicket,
        server: ManagedServer,
    ) -> Result<Vec<QueueItemDto>, ManagedError> {
        let cached = project(server.client().list_downloads());
        let mut state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => {
                let mut state = poisoned.into_inner();
                state.mark_retirement();
                drop(state);
                let owner = server.owner_lifetime();
                let _retirement = self.retirement_guard_for(owner);
                let _ = server.shutdown_blocking();
                return Err(ManagedError::State);
            }
        };
        let activate = match state.decide_managed_finish(ticket) {
            Ok(activate) => activate,
            Err(error) => {
                // This just-started daemon was never installed. Keep its
                // retirement visible to any concurrent/new start until the
                // bounded shutdown below has actually reaped it.
                state.mark_retirement();
                drop(state);
                let owner = server.owner_lifetime();
                let _retirement = self.retirement_guard_for(owner);
                let _ = server.shutdown_blocking();
                return Err(error);
            }
        };
        if !activate {
            state.mark_retirement();
            drop(state);
            let owner = server.owner_lifetime();
            let _retirement = self.retirement_guard_for(owner);
            let _ = server.shutdown_blocking();
            return Err(ManagedError::Superseded);
        }
        state.managed = Some(server);
        state.manual = None;
        #[cfg(test)]
        {
            state.test_managed = None;
        }
        state.hash_connection_id = Some(new_hash_connection_id());
        state.active = ActiveConnection::Managed;
        drop(state);
        Ok(cached)
    }

    /// Stop and reap the owned managed daemon at app shutdown.
    ///
    /// In-flight operations hold only an `Arc<SurgeClient>` clone, so taking
    /// the owned server out here is safe and never strands a lease. Detached
    /// starts and retirements are cancelled through the lifecycle flag and
    /// waited for within a fixed bound before this returns. A location launch
    /// that already reserved before the fence is accepted and may finish after
    /// shutdown begins; shutdown waits for it only up to the same bound and
    /// does not promise that an accepted launch cannot physically spawn a
    /// process after shutdown starts.
    pub fn shutdown_managed(&self) -> bool {
        // Fence new lifecycle work first, then invalidate the connection state.
        // This ordering means an operation that already claimed a slot either
        // sees `shutting_down` before finishing or gets cancelled below.
        self.lifecycle.begin_shutdown();
        self.hashes.begin_shutdown();
        self.progress.stop();
        let server = {
            let _lifecycle = self.hashes.lock_lifecycle();
            self.hashes.cancel_worker();
            #[cfg(test)]
            self.lifecycle_fence_pause.wait();
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            let mut slot = self.hashes.lock_slot();
            slot.store.fence_in_flight();
            state.shutting_down = true;
            state.starting = false;
            state.start_generation = state.start_generation.wrapping_add(1);
            state.epoch = state.epoch.wrapping_add(1);
            state.clear_active();
            state.managed.take()
        };
        if let Some(server) = server {
            let owner = server.owner_lifetime();
            // Count the active server shutdown itself so app drain cannot
            // complete before its owner is confirmed reaped.
            let operation = self.lifecycle.begin_cleanup();
            if server.shutdown_blocking() && owner.is_finished() && owner.was_reaped() {
                drop(operation);
            } else {
                spawn_owner_cleanup(Arc::clone(&self.state), owner, operation, false);
            }
        }
        // Wait for detached starts/retirements and registered owner cleanup
        // completion to observe the flag and finish reaping. All paths are
        // bounded; a timeout returns false instead of claiming the drain was
        // complete.
        self.lifecycle.wait_for_drain(LIFECYCLE_DRAIN_TIMEOUT)
    }

    /// Clone the active client without holding the state lock across awaits.
    ///
    /// Managed mode clones the pinned client out of the still-owned server;
    /// the server itself never leaves the state, so cancellation of the caller
    /// cannot kill the child or leave a "leased" gap that rejects concurrent
    /// polling/control calls with `NotConnected`.
    fn acquire_active(&self) -> Result<(Arc<SurgeClient>, u64), BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        state.active_snapshot()
    }

    /// Capture the active mode, client, and epoch atomically under one lock.
    ///
    /// Callers that must choose a request shape by connection mode (for
    /// example, the managed-only collision prompt) use this so a reconnect
    /// between reading the client and reading the mode can never pair a mode
    /// with the wrong connection.
    fn acquire_active_with_mode(
        &self,
    ) -> Result<(ActiveConnection, Arc<SurgeClient>, u64), BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        state.active_mode_snapshot()
    }

    /// Validate a queue snapshot's backend epoch and atomically capture the
    /// matching active client under the connection-state lock.
    ///
    /// `snapshot_epoch` must be [`QueueSnapshotDto::epoch`] (the Rust
    /// connection epoch), never the frontend progress-stream subscription
    /// counter. The returned binding contains no endpoint or token text; it
    /// only fences the snapshot to the connection epoch that produced it and
    /// does not promise stable record identity or cancellation after capture.
    #[allow(dead_code)]
    fn bind_queue_snapshot(
        &self,
        snapshot_epoch: u64,
    ) -> Result<QueueSnapshotBinding, BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        state.bind_snapshot_epoch(snapshot_epoch)
    }

    #[allow(dead_code)]
    async fn pause_from_queue_snapshot(
        &self,
        snapshot_epoch: u64,
        id: &str,
    ) -> Result<QueuePauseAckDto, BridgeError> {
        let binding = self.bind_queue_snapshot(snapshot_epoch)?;
        #[cfg(test)]
        self.queue_pause_send_pause.wait();
        binding
            .client
            .control_download(ControlAction::Pause, id)
            .await?;
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != binding.epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        Ok(QueuePauseAckDto {
            acknowledged: true,
            action: "pause",
            id: id.to_owned(),
        })
    }

    /// Re-query `/list` on the active connection.
    ///
    /// The client handle is cloned under the lock; the network round trip and
    /// any cancellation run with no state lock held and without taking the
    /// owned managed server out of the state.
    pub async fn refresh(&self) -> Result<Vec<QueueItemDto>, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let downloads = client.refresh().await?;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        Ok(project(&downloads))
    }

    /// Fresh queue listing; each call performs an authenticated `GET /list`.
    ///
    /// Delegates to [`Self::refresh`] so the existing epoch fence applies and
    /// no lock is held across the await.
    pub async fn list_downloads(&self) -> Result<Vec<QueueItemDto>, BridgeError> {
        self.refresh().await
    }

    /// Authoritative queue snapshot with the progress-stream cursor captured
    /// before the `/list` request. Events received during the read therefore
    /// carry a newer receipt sequence and can be merged over the snapshot,
    /// while queued pre-read samples remain at or below the cursor.
    pub async fn list_downloads_snapshot(&self) -> Result<QueueSnapshotDto, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let stream_seq = self.progress.seq();
        let downloads = client.refresh().await?;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        Ok(QueueSnapshotDto {
            epoch,
            stream_seq,
            items: project(&downloads),
        })
    }

    /// Start the single progress stream for the current connection.
    ///
    /// `subscription` is the frontend's monotonic connection epoch. The stream
    /// task is additionally bound to the Rust connection epoch and to a live
    /// managed/manual connection, so it exits after any replacement,
    /// disconnect, disposal or shutdown even if this start raced a stop.
    pub fn start_progress_stream(
        &self,
        subscription: u64,
        app: tauri::AppHandle,
    ) -> Result<(), BridgeError> {
        if subscription == 0 {
            return Err(BridgeError::InvalidResponse);
        }
        let (client, epoch) = self.acquire_active()?;
        let state = Arc::clone(&self.state);
        let is_current = move || match state.lock() {
            Ok(state) => state.epoch == epoch && state.active != ActiveConnection::None,
            Err(poisoned) => {
                let state = poisoned.into_inner();
                state.epoch == epoch && state.active != ActiveConnection::None
            }
        };
        let emit: Arc<dyn Fn(&'static str, serde_json::Value) + Send + Sync> =
            Arc::new(move |event, payload| {
                let _ = app.emit(event, payload);
            });
        self.progress
            .start(subscription, epoch, client, emit, is_current);
        Ok(())
    }

    /// Stop and abort the progress stream (best-effort, non-blocking).
    pub fn stop_progress_stream(&self) {
        self.progress.stop();
    }

    /// Open the containing folder of a completed download on the owned managed
    /// daemon.
    ///
    /// The IPC caller supplies only an id. This captures the owned daemon's
    /// client, epoch and pid, performs a fresh authenticated `/list`, requires
    /// exactly one matching completed item that is neither moving nor already
    /// reported missing, validates the server-provided destination and its
    /// actual file, then rechecks the same epoch/pid/active-managed state
    /// immediately before launching the platform file manager. Manual/remote
    /// connections, stale daemons, duplicate ids and invalid locations fail
    /// closed. The destination path is never returned, logged or forwarded.
    pub async fn open_download_location(&self, id: &str) -> Result<(), BridgeError> {
        self.open_download_location_with(id, Arc::new(SystemLocationLauncher))
            .await
    }

    async fn open_download_location_with<L>(
        &self,
        id: &str,
        launcher: Arc<L>,
    ) -> Result<(), BridgeError>
    where
        L: LocationLauncher + 'static,
    {
        if id.is_empty() || id.len() > MAX_DOWNLOAD_ID_BYTES || id.chars().any(char::is_control) {
            return Err(BridgeError::InvalidDownloadId);
        }

        let snapshot = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            state.managed_location_snapshot()?
        };

        // Keep app shutdown from draining while the refresh, validation and
        // launch are still running; the final state check below also observes
        // a shutdown that began in the meantime.
        let operation = self
            .lifecycle
            .begin_operation()
            .ok_or(BridgeError::Superseded)?;
        if operation.is_shutting_down() {
            return Err(BridgeError::Superseded);
        }

        let downloads = snapshot.client.refresh().await.map_err(BridgeError::from)?;
        let mut matches = downloads.iter().filter(|download| download.id == id);
        let download = match (matches.next(), matches.next()) {
            (Some(download), None) => download,
            (None, _) => return Err(BridgeError::DownloadNotFound),
            (Some(_), Some(_)) => return Err(BridgeError::DownloadAmbiguous),
        };
        if download.status != "completed" {
            return Err(BridgeError::DownloadNotCompleted);
        }
        if download.moving {
            return Err(BridgeError::DownloadMoving);
        }
        if download.file_missing {
            return Err(BridgeError::DownloadFileMissing);
        }
        let destination = download
            .dest_path
            .as_deref()
            .filter(|path| !path.is_empty())
            .ok_or(BridgeError::LocationUnavailable)?;
        let destination = destination.to_owned();
        let directory = self
            .validate_location_blocking(move || {
                open_location::containing_directory_for_completed_file(&destination)
            })
            .await?;

        if operation.is_shutting_down() {
            return Err(BridgeError::Superseded);
        }
        let (launch, operation) = self
            .launch_location_if_current(operation, &snapshot, launcher, directory)
            .await?;
        // Confirm bounded immediate status off the async worker; the lifecycle
        // ticket retained by the accepted reservation keeps shutdown waiting
        // for this bounded step too.
        tokio::task::spawn_blocking(move || {
            let _operation = operation;
            launch.wait_bounded(open_location::LAUNCH_STATUS_TIMEOUT)
        })
        .await
        .map_err(|_| BridgeError::LocationLaunchFailed)??;
        Ok(())
    }

    /// Run the synchronous filesystem validation on the blocking pool under a
    /// single manager-wide permit. The permit is acquired before dispatch and
    /// moved into the closure, so it remains held until validation finishes
    /// even if this future is cancelled. A busy permit returns a fixed
    /// sanitized failure without dispatching more blocking work, so a hung
    /// filesystem cannot accumulate blocked workers.
    async fn validate_location_blocking<F>(&self, validate: F) -> Result<PathBuf, BridgeError>
    where
        F: FnOnce() -> Result<PathBuf, LocationError> + Send + 'static,
    {
        let permit = self
            .location_validation
            .try_acquire()
            .ok_or(BridgeError::LocationUnavailable)?;
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            validate()
        })
        .await
        .map_err(|_| BridgeError::LocationUnavailable)?
        .map_err(BridgeError::from)
    }

    /// Atomically reserve a launch before shutdown and then run it off the
    /// async worker.
    ///
    /// The state and lifecycle locks are held only for the final ownership
    /// check and the explicit reservation. A click that reserves before the
    /// shutdown fence is accepted: it owns the reservation and may finish after
    /// shutdown begins. The reservation's lifecycle ticket is moved into the
    /// single-permit `spawn_blocking` worker and retained until that worker
    /// exits, even if the caller is cancelled. After the fence no new
    /// reservation is made. Shutdown therefore stays bounded even if the
    /// blocking launch stalls; this does not promise that an already accepted
    /// launch cannot physically create a process after shutdown starts.
    async fn launch_location_if_current<L>(
        &self,
        operation: LifecycleOperation,
        snapshot: &ManagedRateSnapshot,
        launcher: Arc<L>,
        directory: PathBuf,
    ) -> Result<(LocationLaunch, LifecycleOperation), BridgeError>
    where
        L: LocationLauncher + 'static,
    {
        let reservation = self.reserve_launch_if_current(snapshot)?;
        // Resolve and spawn only after both locks are released. The reservation
        // and lifecycle ticket stay with the worker until it exits.
        tokio::task::spawn_blocking(move || {
            let _reservation = reservation;
            let result = launcher.launch_directory(&directory);
            (result, operation)
        })
        .await
        .map_err(|_| BridgeError::LocationLaunchFailed)
        .and_then(|(result, operation)| {
            result
                .map(|launch| (launch, operation))
                .map_err(BridgeError::from)
        })
    }

    /// Final atomic check and reservation. Locks are released before the
    /// potentially blocking launch work starts.
    fn reserve_launch_if_current(
        &self,
        snapshot: &ManagedRateSnapshot,
    ) -> Result<LocationLaunchReservation, BridgeError> {
        // Preserve the state -> lifecycle lock order. `begin_shutdown` sets the
        // fence under the lifecycle lock and releases it before taking state.
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        let lifecycle = self.lifecycle.lock();
        if state.shutting_down || lifecycle.shutting_down || !state.rate_write_is_current(snapshot)
        {
            return Err(BridgeError::Superseded);
        }
        let permit = self
            .location_launch
            .try_acquire()
            .ok_or(BridgeError::LocationLaunchFailed)?;
        Ok(LocationLaunchReservation { _permit: permit })
    }

    /// Apply a released control action to the active connection.
    ///
    /// Mirrors [`Self::refresh`]: the client and epoch are cloned/taken under
    /// the lock, the network round trip runs without it, and the epoch is
    /// re-checked after a successful POST so a superseding
    /// `connect`/`disconnect` cannot let a stale acknowledgment surface as
    /// success. The cached queue snapshot is never mutated here; this only
    /// forwards the action and reports that Surge acknowledged it.
    pub async fn control_download(
        &self,
        action: ControlAction,
        id: &str,
    ) -> Result<(), BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        client.control_download(action, id).await?;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        Ok(())
    }

    /// Apply a released bulk queue action to every download on the daemon.
    ///
    /// The client and epoch are cloned under the lock and the network round
    /// trip runs without it. The epoch is re-checked after both success and
    /// failure, so a superseding `connect`/`disconnect` can never attribute a
    /// prior daemon's bulk result or error to the replacement connection.
    /// Partial and unconfirmed outcomes are still surfaced (as
    /// [`BridgeError::BulkUnconfirmed`]) so the frontend can reconcile; nothing
    /// is retried here and no queue snapshot is cached or mutated.
    pub async fn bulk_control(
        &self,
        action: BulkControlAction,
    ) -> Result<BulkControlOutcome, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let result = client.bulk_control(action).await;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        result.map_err(BridgeError::from)
    }

    /// Enqueue a download on the active connection through the legacy route.
    ///
    /// This route cannot surface the managed daemon's destination collision
    /// prompt, so it is only valid for an explicitly manual connection. The
    /// mode, client, and epoch are captured together under one lock; a managed
    /// (or disconnected) snapshot fails closed before any request is sent
    /// instead of silently falling back to the legacy, overwrite-prone managed
    /// add. Manual external clients retain the previous legacy behavior.
    ///
    /// Mirrors [`Self::control_download`]: the network round trip runs without
    /// the lock, and the epoch is re-checked after a successful POST so a
    /// superseding `connect`/`disconnect` cannot let a stale acknowledgment
    /// surface as success. The cached queue snapshot is never mutated here.
    pub async fn add_download(&self, url: &str) -> Result<AddOutcome, BridgeError> {
        let (mode, client, epoch) = self.acquire_active_with_mode()?;
        #[cfg(all(test, target_os = "linux"))]
        self.add_mode_pause.wait();
        match mode {
            // The legacy IPC contract has no way to present the collision
            // prompt, so a managed add must fail closed rather than overwrite.
            ActiveConnection::Managed => return Err(BridgeError::CollisionPromptRequired),
            ActiveConnection::Manual => {}
            ActiveConnection::None => return Err(BridgeError::NotConnected),
        }
        let outcome = client.add_download(url).await?;

        if !self.connection_mode_epoch_is_current(mode, epoch) {
            return Err(BridgeError::Superseded);
        }
        Ok(outcome)
    }

    /// Load the persistent automatic-hash state from the app-private managed
    /// state directory. Missing state starts with the default disabled.
    fn ensure_hash_state(&self, app: &tauri::AppHandle) -> Result<(), BridgeError> {
        let directory = resolve_managed_state_dir(app).map_err(|_| BridgeError::State)?;
        self.hashes.ensure_loaded(&directory)
    }

    /// Start or coalesce the single bounded hashing worker.
    fn trigger_hashing(&self) {
        let hashes = Arc::clone(&self.hashes);
        let Some(token) = hashes.start_worker() else {
            return;
        };
        spawn_hash_worker(
            Arc::clone(&self.state),
            Arc::clone(&self.lifecycle),
            hashes,
            token,
        );
    }

    fn current_hash_namespace(&self) -> Option<String> {
        let state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        if state.active != ActiveConnection::Managed {
            return None;
        }
        self.hashes.namespace()
    }

    fn is_active_managed(&self) -> bool {
        let state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        state.active == ActiveConnection::Managed
    }

    /// Capture the connection mode and epoch together so a hash command can
    /// attribute an initialization failure to the connection it actually
    /// observed, then fence its result against a later transition.
    fn connection_mode_epoch(&self) -> Result<(ActiveConnection, u64), BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        Ok((state.active, state.epoch))
    }

    fn connection_mode_epoch_is_current(&self, mode: ActiveConnection, epoch: u64) -> bool {
        match self.state.lock() {
            Ok(state) => state.active == mode && state.epoch == epoch,
            Err(poisoned) => {
                let state = poisoned.into_inner();
                state.active == mode && state.epoch == epoch
            }
        }
    }

    /// Owned managed readers must fail closed when the persistence owner is
    /// unresolved or quarantined. Manual and disconnected states keep their
    /// existing empty-row behavior because they never own automatic hashes.
    fn require_managed_hash_confirmed(&self) -> Result<(), BridgeError> {
        if !self.is_active_managed() || self.hashes.persistence_confirmed() {
            return Ok(());
        }
        Err(self
            .hashes
            .initialization_failure()
            .filter(|error| *error != BridgeError::Superseded)
            .unwrap_or(BridgeError::HashUnconfirmed))
    }

    /// Command body for `get_download_hashes` after managed initialization.
    ///
    /// The mode/epoch observed before the asynchronous verification is fenced
    /// again afterwards. A transition during the snapshot must surface as
    /// `Superseded`, never as a stale empty success (manual/offline) or a stale
    /// error from the previous connection. Manual and offline connections keep
    /// their existing empty-row behavior as long as no transition intervened.
    pub async fn get_download_hashes_checked(&self) -> Result<Vec<DownloadHashDto>, BridgeError> {
        let (mode, epoch) = self.connection_mode_epoch()?;
        self.require_managed_hash_confirmed()?;
        let result = self.verified_download_hashes().await;
        let fence_current = self.connection_mode_epoch_is_current(mode, epoch);
        let confirmed = self.require_managed_hash_confirmed();
        if !fence_current {
            return Err(BridgeError::Superseded);
        }
        confirmed?;
        result
    }

    /// Get with an initialization step whose failure is attributed to the
    /// connection mode/epoch observed before it ran.
    ///
    /// The mode/epoch is captured before `ensure`, then fenced again after the
    /// synchronous initialization and after the asynchronous verified snapshot.
    /// A transition during either phase surfaces as `Superseded`; a managed
    /// failure from the captured connection is never leaked as a replacement
    /// connection's error. Manual connections keep their existing empty-row
    /// behavior and skip the managed initialization.
    pub(crate) async fn get_download_hashes_fenced<F>(
        &self,
        ensure: F,
    ) -> Result<Vec<DownloadHashDto>, BridgeError>
    where
        F: FnOnce() -> Result<(), BridgeError>,
    {
        let (mode, epoch) = self.connection_mode_epoch()?;
        let managed = mode == ActiveConnection::Managed;
        let init = if managed { ensure() } else { Ok(()) };
        let fence_current = self.connection_mode_epoch_is_current(mode, epoch);
        match init {
            Ok(()) => {
                if !fence_current {
                    return Err(BridgeError::Superseded);
                }
                let result = self.get_download_hashes_checked().await;
                if !self.connection_mode_epoch_is_current(mode, epoch) {
                    return Err(BridgeError::Superseded);
                }
                result
            }
            Err(error) => {
                if managed && !fence_current {
                    Err(BridgeError::Superseded)
                } else if managed || self.is_active_managed() {
                    Err(error)
                } else if !fence_current {
                    Err(BridgeError::Superseded)
                } else {
                    Ok(Vec::new())
                }
            }
        }
    }

    /// Command body for `refresh_download_hashes` after managed initialization.
    pub async fn refresh_download_hashes_checked(
        &self,
    ) -> Result<Vec<DownloadHashDto>, BridgeError> {
        let (mode, epoch) = self.connection_mode_epoch()?;
        self.require_managed_hash_confirmed()?;
        self.trigger_hashing();
        let result = self.verified_download_hashes().await;
        let fence_current = self.connection_mode_epoch_is_current(mode, epoch);
        let confirmed = self.require_managed_hash_confirmed();
        if !fence_current {
            return Err(BridgeError::Superseded);
        }
        confirmed?;
        result
    }

    /// Refresh with an initialization step whose failure is attributed to the
    /// connection mode/epoch observed before it ran. A stale manual snapshot
    /// can never swallow a managed initialization failure into an empty
    /// success, and the result of the asynchronous verification is only
    /// returned while its fence is still current. A transition that happens
    /// while the snapshot is in flight must surface as `Superseded`, never as
    /// a stale empty success or a stale error from the previous connection.
    pub(crate) async fn refresh_download_hashes_fenced<F>(
        &self,
        ensure: F,
    ) -> Result<Vec<DownloadHashDto>, BridgeError>
    where
        F: FnOnce() -> Result<(), BridgeError>,
    {
        let (mode, epoch) = self.connection_mode_epoch()?;
        let managed = mode == ActiveConnection::Managed;
        let init = ensure();
        let fence_current = self.connection_mode_epoch_is_current(mode, epoch);
        match init {
            Ok(()) => {
                if !fence_current {
                    return Err(BridgeError::Superseded);
                }
                let result = self.refresh_download_hashes_checked().await;
                if !self.connection_mode_epoch_is_current(mode, epoch) {
                    return Err(BridgeError::Superseded);
                }
                result
            }
            Err(error) => {
                // Manual connections keep their best-effort empty rows, but
                // only while neither the captured nor the current connection
                // is managed. A managed failure is always surfaced.
                if self.is_active_managed() || (managed && fence_current) {
                    Err(error)
                } else if !fence_current {
                    Err(BridgeError::Superseded)
                } else {
                    Ok(Vec::new())
                }
            }
        }
    }

    /// Capture the lifecycle fence for the connection currently held by
    /// `state`. The caller must already hold the connection-state lock; the
    /// hash slot is nested inside it to preserve the state -> slot lock order.
    fn hash_write_ticket_locked(
        &self,
        state: &ConnectionState,
    ) -> Result<HashWriteTicket, BridgeError> {
        let binding = state
            .hash_daemon_binding()
            .ok_or(BridgeError::NotConnected)?;
        let slot = self.hashes.lock_slot();
        Ok(HashWriteTicket {
            epoch: state.epoch,
            binding,
            fence: slot.store.fence(),
            namespace: slot.namespace.clone(),
        })
    }

    /// Capture a ticket for an operation already pinned to `epoch`. A manual
    /// or missing daemon binding yields `None`, so the caller leaves automatic
    /// hashing disabled rather than writing an unbound record.
    fn capture_hash_write_ticket(
        &self,
        epoch: u64,
    ) -> Result<Option<HashWriteTicket>, BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        match self.hash_write_ticket_locked(&state) {
            Ok(ticket) => Ok(Some(ticket)),
            Err(BridgeError::NotConnected) => Ok(None),
            Err(error) => Err(error),
        }
    }

    /// Bind an accepted queued id to a durable hash intent using the
    /// authoritative queue provenance read back from the same client/epoch.
    /// Fails closed (returns `false`, records nothing) if the connection moved,
    /// the id cannot be proven, or persistence is unavailable.
    async fn bind_accepted_hash(&self, client: &SurgeClient, epoch: u64, id: &str) -> bool {
        let ticket = match self.capture_hash_write_ticket(epoch) {
            Ok(Some(ticket)) => ticket,
            _ => return false,
        };
        let download = match client.get_download(id).await {
            Ok(download) => download,
            Err(_) => return false,
        };
        let Some(namespace) = ticket.namespace.clone() else {
            return false;
        };
        let provenance = crate::hash_state::HashProvenance {
            namespace,
            added_at: download.added_at,
            fingerprint: crate::hash_state::queue_fingerprint(
                &download.id,
                download.added_at,
                &download.url,
            ),
        };
        mutate_hash_at_ticket(&self.state, &self.hashes, &ticket, |slot| {
            if !slot.loaded {
                return Err(BridgeError::State);
            }
            slot.store
                .record_intents_with(
                    &[HashIntent {
                        id: id.to_owned(),
                        enabled: true,
                    }],
                    &[(id.to_owned(), provenance)],
                )
                .map(|_| ())
                .map_err(|_| BridgeError::State)
        })
        .is_ok()
    }

    /// Retain a daemon collision decision and return the opaque local handle.
    ///
    /// The handle is bound to the exact `Arc<SurgeClient>` and connection epoch
    /// that produced it. A superseding reconnect/disconnect bumps the epoch and
    /// clears the registry, so a not-yet-issued handle can never reach a
    /// replacement daemon. A decision POST already in flight cannot be
    /// recalled; its reply is fenced separately in
    /// [`Self::resolve_download_collision`].
    fn store_collision(
        &self,
        client: &Arc<SurgeClient>,
        epoch: u64,
        challenge: &CollisionChallenge,
        hash: bool,
    ) -> Result<String, BridgeError> {
        let mut state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        let (active, _) = state.active_snapshot()?;
        if !Arc::ptr_eq(&active, client) {
            return Err(BridgeError::Superseded);
        }
        let handle = self.next_collision_handle()?;
        // Never replace an existing entry, even if a future generator change or
        // an injected test handle repeats one. A stale discard carries only the
        // handle string, so overwriting it would let that discard remove the
        // newer prompt under the same key. Failing closed here leaves the newer
        // entry untouched.
        if state.collisions.contains_key(&handle) {
            return Err(BridgeError::State);
        }
        // Validate the next insertion order before mutating the registry. The
        // single state lock is held across this check and the insert below, so
        // an exhausted sequence fails closed without evicting the oldest entry.
        let created = state
            .collision_seq
            .checked_add(1)
            .ok_or(BridgeError::State)?;
        if state.collisions.len() >= MAX_PENDING_COLLISIONS {
            let oldest = state
                .collisions
                .iter()
                .min_by_key(|(_, pending)| pending.created)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                state.collisions.remove(&oldest);
            }
        }
        state.collision_seq = created;
        state.collisions.insert(
            handle.clone(),
            PendingCollision {
                client: Arc::clone(client),
                epoch,
                decision_id: challenge.decision_id.clone(),
                filename: challenge.filename.clone(),
                hash,
                created,
            },
        );
        Ok(handle)
    }

    /// Return the next opaque local collision handle.
    ///
    /// Tests can inject an exact queue to make handle values deterministic; all
    /// other paths use the process-local checked sequence plus a fresh random
    /// nonce and fail closed if either is unavailable.
    fn next_collision_handle(&self) -> Result<String, BridgeError> {
        #[cfg(test)]
        {
            let mut injected = self
                .collision_handle_override
                .lock()
                .map_err(|_| BridgeError::State)?;
            if let Some(handles) = injected.as_mut() {
                return handles.pop_front().ok_or(BridgeError::State);
            }
        }
        new_collision_handle()
    }

    /// Apply one collision decision to the exact client/epoch that created it.
    ///
    /// The handle is claimed atomically before any network work, so it is
    /// one-use even under concurrent calls. The daemon also consumes its own
    /// decision id on receipt, so an ambiguous POST is never retried. A stale
    /// handle (expired, already used, or superseded connection) fails closed
    /// with [`BridgeError::CollisionStale`].
    ///
    /// A POST that has already been sent cannot be cancelled if the connection
    /// changes. If the epoch moves while its reply is in flight, the outcome is
    /// reported as [`BridgeError::CollisionUnconfirmed`] (ambiguous, not
    /// success and not retried) so a prior daemon's result never crosses the
    /// epoch boundary into the replacement connection.
    pub async fn resolve_download_collision(
        &self,
        handle: &str,
        action: CollisionAction,
    ) -> Result<CollisionDecisionDto, BridgeError> {
        if handle.is_empty() || handle.len() > 512 || handle.chars().any(char::is_control) {
            return Err(BridgeError::CollisionStale);
        }
        let pending = {
            let mut state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            let Some(pending) = state.collisions.remove(handle) else {
                return Err(BridgeError::CollisionStale);
            };
            let current = state.active_snapshot().ok();
            let current_ok = match current {
                Some((client, epoch)) => {
                    epoch == pending.epoch && Arc::ptr_eq(&client, &pending.client)
                }
                None => false,
            };
            if !current_ok {
                return Err(BridgeError::CollisionStale);
            }
            pending
        };

        let result = pending
            .client
            .post_collision_decision(&pending.decision_id, action)
            .await;

        // The decision POST may already have been applied by the daemon and
        // cannot be recalled. If the connection moved while the reply was in
        // flight, the outcome is ambiguous: report it as unconfirmed so the UI
        // shows the notice and never retries, and never attribute the old
        // daemon's result to the replacement connection.
        let still_current = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            state.active_snapshot().ok().is_some_and(|(client, epoch)| {
                epoch == pending.epoch && Arc::ptr_eq(&client, &pending.client)
            })
        };
        if !still_current {
            return Err(BridgeError::CollisionUnconfirmed);
        }

        match result {
            Ok(CollisionResolution::Cancelled) => Ok(CollisionDecisionDto {
                status: CollisionDecisionStatus::Cancelled,
                id: None,
                filename: None,
                hash_recorded: None,
            }),
            Ok(CollisionResolution::TargetChanged) => Ok(CollisionDecisionDto {
                status: CollisionDecisionStatus::TargetChanged,
                id: None,
                filename: None,
                hash_recorded: None,
            }),
            Ok(CollisionResolution::Queued { id, filename }) => {
                let mut hash_recorded = None;
                if pending.hash {
                    let recorded = match id.as_deref() {
                        Some(id) => {
                            self.bind_accepted_hash(&pending.client, pending.epoch, id)
                                .await
                        }
                        None => false,
                    };
                    hash_recorded = Some(recorded);
                }
                self.trigger_hashing();
                Ok(CollisionDecisionDto {
                    status: CollisionDecisionStatus::Queued,
                    id,
                    filename,
                    hash_recorded,
                })
            }
            Ok(CollisionResolution::Stale) => Err(BridgeError::CollisionStale),
            Err(ConnectError::Unauthorized) => Err(BridgeError::Unauthorized),
            Err(ConnectError::InvalidResponse) => Err(BridgeError::InvalidResponse),
            Err(_) => Err(BridgeError::CollisionUnconfirmed),
        }
    }

    /// Forget one local collision handle without contacting the daemon.
    ///
    /// The UI calls this when it cannot safely present a prompt (for example a
    /// fallback modal without a usable `inert`). Discarding only consumes the
    /// local one-use handle: no decision POST is sent and nothing is queued or
    /// replaced, so the daemon's own pending decision continues to expire on
    /// its normal schedule. The operation is idempotent; an already consumed,
    /// expired, or superseded handle is a no-op.
    ///
    /// The handle is removed only while it still matches the exact client and
    /// epoch that created it. A stale discard for an old prompt therefore can
    /// never remove a newer handle from the same (or a replacement) connection.
    pub fn discard_download_collision(&self, handle: &str) -> Result<(), BridgeError> {
        if handle.is_empty() || handle.len() > 512 || handle.chars().any(char::is_control) {
            return Err(BridgeError::CollisionStale);
        }
        let mut state = self.state.lock().map_err(|_| BridgeError::State)?;
        let Some(pending) = state.collisions.get(handle) else {
            return Ok(());
        };
        let current_ok = state.active_snapshot().ok().is_some_and(|(client, epoch)| {
            epoch == pending.epoch && Arc::ptr_eq(&client, &pending.client)
        });
        if !current_ok {
            return Err(BridgeError::CollisionStale);
        }
        state.collisions.remove(handle);
        Ok(())
    }

    /// Short alias for [`Self::discard_download_collision`].
    pub fn discard_collision(&self, handle: &str) -> Result<(), BridgeError> {
        self.discard_download_collision(handle)
    }

    /// Enqueue a download and, only for a confirmed accepted id, persist the
    /// per-download hash intent before triggering the worker.
    ///
    /// The add opts into the patched daemon's destination collision prompt. A
    /// collision returns a local opaque handle bound to this exact client and
    /// epoch; no download has been queued yet and no hash intent is written
    /// until the user's decision resolves to a queued id.
    pub async fn add_download_with_options(
        &self,
        url: &str,
        hash: bool,
    ) -> Result<AddReceiptDto, BridgeError> {
        // Capture the mode, client, and epoch under one lock. Reading the mode
        // again after the snapshot would let a reconnect in between pair a
        // manual/legacy request with the previous managed client, bypassing the
        // destination collision prompt.
        let (mode, client, epoch) = self.acquire_active_with_mode()?;
        #[cfg(all(test, target_os = "linux"))]
        self.add_mode_pause.wait();
        // Collision prompting is a capability of the bundled patched daemon.
        // It is requested only for the mode captured with this exact client, so
        // an older or unpatched manual daemon never receives an unsupported
        // field and a managed client never silently falls back to a legacy add.
        let receipt = match mode {
            ActiveConnection::Managed => client.add_download_collision_receipt(url).await?,
            ActiveConnection::Manual => client.add_download_receipt(url).await?,
            ActiveConnection::None => return Err(BridgeError::NotConnected),
        };

        if let Some(challenge) = receipt.collision {
            let handle = self.store_collision(&client, epoch, &challenge, hash)?;
            return Ok(AddReceiptDto {
                status: AddOutcome::Collision,
                id: None,
                hash_recorded: None,
                collision: Some(CollisionChallengeDto {
                    handle,
                    filename: challenge.filename,
                }),
            });
        }

        // A request that was already on the wire when the connection changed is
        // ambiguous. Never retry it and never report the old connection's
        // acknowledgement as a success on the replacement connection.
        if !self.connection_mode_epoch_is_current(mode, epoch) {
            return Err(BridgeError::Superseded);
        }

        // Bind the eventual intent write to the exact daemon lifecycle that
        // acknowledged the add. The ticket is captured before the status read
        // and revalidated atomically with the mutation, so a reconnect during
        // that read can never install an old intent into the new lifecycle.
        let mut hash_recorded = None;
        if hash {
            let Some(id) = receipt.id.as_deref() else {
                self.trigger_hashing();
                return Ok(AddReceiptDto {
                    status: receipt.outcome,
                    id: receipt.id,
                    hash_recorded,
                    collision: None,
                });
            };
            hash_recorded = Some(self.bind_accepted_hash(&client, epoch, id).await);
        }
        self.trigger_hashing();
        Ok(AddReceiptDto {
            status: receipt.outcome,
            id: receipt.id,
            hash_recorded,
            collision: None,
        })
    }

    pub fn automatic_hash_default(&self) -> Result<bool, BridgeError> {
        self.hashes.default_enabled()
    }

    pub fn set_automatic_hash_default(&self, enabled: bool) -> Result<bool, BridgeError> {
        self.hashes.set_default_enabled(enabled)
    }

    /// Bind UI toggles to the current daemon and the authoritative queue
    /// records. Enabled ids that cannot be matched uniquely are retained only
    /// as fail-closed rows (the worker reconciles them to stale), never guessed.
    pub(crate) async fn record_hash_intents(
        &self,
        intents: &[HashIntent],
    ) -> Result<Vec<DownloadHashDto>, BridgeError> {
        // Capture the lifecycle ticket before any cohort or network read so
        // the whole transaction is bound to one connection. Only records that
        // existed before this snapshot request may be reconciled by its
        // response. Intents recorded by this call are added to the cohort
        // explicitly below so they can still fail closed.
        let (snapshot, ticket) = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            let snapshot = state.managed_rate_snapshot()?;
            let ticket = self.hash_write_ticket_locked(&state)?;
            (snapshot, ticket)
        };
        let preexisting = self.hashes.reconcile_cohort();
        let downloads = snapshot.client.refresh().await?;
        let namespace = ticket.namespace.clone();
        let written = mutate_hash_at_ticket(&self.state, &self.hashes, &ticket, |slot| {
            if !slot.loaded {
                return Err(BridgeError::State);
            }
            let mut provenance = Vec::new();
            if let Some(namespace) = namespace.as_deref() {
                for intent in intents.iter().filter(|intent| intent.enabled) {
                    let mut matches = downloads.iter().filter(|download| download.id == intent.id);
                    let Some(download) = matches.next() else {
                        continue;
                    };
                    if matches.next().is_some() {
                        continue;
                    }
                    provenance.push((
                        intent.id.clone(),
                        crate::hash_state::HashProvenance {
                            namespace: namespace.to_owned(),
                            added_at: download.added_at,
                            fingerprint: crate::hash_state::queue_fingerprint(
                                &download.id,
                                download.added_at,
                                &download.url,
                            ),
                        },
                    ));
                }
            }
            slot.store
                .record_intents_with(intents, &provenance)
                .map_err(|_| BridgeError::State)
        })?;
        #[cfg(test)]
        self.record_intents_pause.wait();
        // Unprovable enabled intents must not remain pending forever, while a
        // concurrent record must not be staled by this older snapshot. The
        // write returned its exact identities+generations, so a replacement
        // recorded after the write is never included in this cohort. The
        // reconcile is fenced by the same lifecycle ticket: if a reconnect
        // happened while the snapshot was in flight, it is discarded instead
        // of mutating the replacement connection's records.
        if let Some(namespace) = namespace {
            let mut cohort = preexisting;
            cohort.extend(written);
            let items: Vec<_> = downloads
                .iter()
                .map(crate::hash_state::QueueItemIdentity::from_download)
                .collect();
            let _ = mutate_hash_at_ticket(&self.state, &self.hashes, &ticket, |slot| {
                if !slot.loaded {
                    return Err(BridgeError::State);
                }
                slot.store
                    .reconcile_cohort_and_candidates(&namespace, &items, &cohort)
                    .map(|_| ())
                    .map_err(|_| BridgeError::State)
            });
        }
        self.trigger_hashing();
        // Never return persisted complete digests without the verified serve
        // path; this also covers existing rows the caller did not mention.
        self.verified_download_hashes().await
    }

    pub fn download_hashes(&self) -> Vec<DownloadHashDto> {
        let namespace = self.current_hash_namespace();
        if !self.hashes.persistence_confirmed() {
            return self.hashes.visible_unconfirmed(namespace.as_deref());
        }
        self.hashes.visible(namespace.as_deref())
    }

    /// Serve only digests whose authoritative queue record and exact file
    /// identity still match. Any missing, replaced, modified or ambiguous
    /// record is invalidated before the rows are returned. If the daemon
    /// cannot be queried, the previous digests are withheld and a sanitized
    /// error is returned instead of a misleading empty success. A transition
    /// that races the verification surfaces as `Superseded` for both success
    /// and failure paths. Manual/offline connections keep their positive
    /// empty-row behavior because they never own automatic hashes.
    pub async fn verified_download_hashes(&self) -> Result<Vec<DownloadHashDto>, BridgeError> {
        let early_namespace = self.current_hash_namespace();
        if !self.hashes.persistence_confirmed() {
            return Ok(self.hashes.visible_unconfirmed(early_namespace.as_deref()));
        }
        let (mode, epoch) = self.connection_mode_epoch()?;
        let snapshot = {
            let state = match self.state.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.managed_rate_snapshot()
        };
        let snapshot = match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                if !self.connection_mode_epoch_is_current(mode, epoch) {
                    return Err(BridgeError::Superseded);
                }
                // Manual and disconnected readers retain the existing
                // best-effort empty rows; only an owned managed reader must
                // surface the failed verification.
                if mode == ActiveConnection::Managed {
                    return Err(error);
                }
                return Ok(Vec::new());
            }
        };
        // Capture the exact completed cohort and fence before the network
        // request. A completion persisted while the older `/list` is still in
        // flight must not be reconciled against (or invalidated by) it.
        let Some(namespace) = self.hashes.namespace() else {
            return Ok(Vec::new());
        };
        let fence = self.hashes.fence();
        let completed = self.hashes.completed_for(&namespace);

        let downloads = match snapshot.client.refresh().await {
            Ok(downloads) => downloads,
            Err(error) => {
                if !self.connection_mode_epoch_is_current(mode, epoch) {
                    return Err(BridgeError::Superseded);
                }
                return Err(BridgeError::from(error));
            }
        };
        #[cfg(test)]
        self.verified_list_pause.wait();
        let current = {
            let state = match self.state.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.rate_write_is_current(&snapshot)
        };
        if !current {
            if !self.connection_mode_epoch_is_current(mode, epoch) {
                return Err(BridgeError::Superseded);
            }
            // The mode/epoch is still the one this read observed, so the
            // owned managed process exited (or its snapshot is no longer
            // valid) after the successful `/list`. An empty success here
            // would falsely assert that no hash intent exists.
            return Err(BridgeError::NotConnected);
        }
        let mut invalid = Vec::new();
        let mut verified = Vec::new();
        for record in completed {
            let mut matches = downloads.iter().filter(|download| download.id == record.id);
            let Some(download) = matches.next() else {
                invalid.push(record);
                continue;
            };
            if matches.next().is_some() {
                invalid.push(record);
                continue;
            }
            let fingerprint = crate::hash_state::queue_fingerprint(
                &download.id,
                download.added_at,
                &download.url,
            );
            let record_is_current =
                download.added_at == record.added_at && fingerprint == record.fingerprint;
            if !record_is_current {
                invalid.push(record);
                continue;
            }
            let decision = match automatic_hash::completion_state(&snapshot.client, download).await
            {
                Ok(decision) => decision,
                Err(_) => {
                    if !self.connection_mode_epoch_is_current(mode, epoch) {
                        return Err(BridgeError::Superseded);
                    }
                    return Err(BridgeError::InvalidResponse);
                }
            };
            match decision {
                automatic_hash::CompletionDecision::Ready => {}
                automatic_hash::CompletionDecision::Pending => continue,
                automatic_hash::CompletionDecision::Failed
                | automatic_hash::CompletionDecision::Unavailable => {
                    invalid.push(record);
                    continue;
                }
            }
            let Some(path) = download.dest_path.clone().filter(|path| !path.is_empty()) else {
                invalid.push(record);
                continue;
            };
            let expected = crate::file_hash::FileIdentity {
                dev: record.file_dev,
                ino: record.file_ino,
                size: record.size,
                mtime_sec: record.mtime_sec,
                mtime_nsec: record.mtime_nsec,
                ctime_sec: record.ctime_sec,
                ctime_nsec: record.ctime_nsec,
            };
            let verified_file = tokio::task::spawn_blocking(move || {
                crate::file_hash::verify_file_identity(&path, &expected)
            })
            .await;
            if matches!(verified_file, Ok(Ok(()))) {
                verified.push(record);
            } else {
                invalid.push(record);
            }
        }
        for record in invalid {
            match self.hashes.invalidate_completed(&record, fence) {
                Ok(true) => {}
                Ok(false) => {
                    // `false` is not proof that there was no hash intent.
                    // Either the lifecycle fence moved while this response
                    // was in flight, or the exact record changed/was already
                    // invalidated. A moved lifecycle is superseded; anything
                    // else is revalidated by the final exact-set projection,
                    // so a stale digest still cannot be served.
                    if self.hashes.fence() != fence
                        || !self.connection_mode_epoch_is_current(mode, epoch)
                    {
                        return Err(BridgeError::Superseded);
                    }
                }
                Err(error) => {
                    if self.hashes.fence() != fence
                        || !self.connection_mode_epoch_is_current(mode, epoch)
                    {
                        return Err(BridgeError::Superseded);
                    }
                    return Err(error);
                }
            }
        }
        #[cfg(test)]
        self.verified_pause.wait();
        // Publish under the connection-state lock so the epoch cannot change
        // between the final check and the exact verified-set projection.
        let state = match self.state.lock() {
            Ok(state) => state,
            Err(poisoned) => poisoned.into_inner(),
        };
        if state.shutting_down {
            return Err(BridgeError::Superseded);
        }
        if !state.rate_write_is_current(&snapshot) {
            if state.epoch != epoch || state.active != mode {
                return Err(BridgeError::Superseded);
            }
            // The connection is still this read's lifecycle, but its owned
            // process exited before publication. Never publish an empty
            // success for an unverifiable managed snapshot.
            return Err(BridgeError::NotConnected);
        }
        let rows = self.hashes.visible_verified(&namespace, &verified, fence);
        drop(state);
        rows.ok_or(BridgeError::Superseded)
    }

    pub fn refresh_download_hashes(&self) -> Vec<DownloadHashDto> {
        self.trigger_hashing();
        self.download_hashes()
    }

    /// Read the active connection's global download limit in bytes/sec.
    ///
    /// Read-only access is allowed for both owned-managed and manual
    /// connections. The pinned client and epoch are cloned under the lock, the
    /// network round trip runs without it, and the epoch is re-checked after
    /// both success and failure so an old connection's error can never surface
    /// as the replacement connection's state.
    pub async fn get_global_rate_limit(&self) -> Result<i64, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let result = client.get_global_rate_limit().await;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        result.map_err(BridgeError::from)
    }

    /// Apply and confirm an owned managed daemon's global download limit.
    ///
    /// Only a currently owned managed daemon may be written. A manually
    /// connected server cannot be fenced against a delayed request, so writes
    /// to it are refused with [`BridgeError::NotConnected`] (reads still work).
    ///
    /// Every setter shares one manager-level async gate, acquired before the
    /// request starts. The intended managed client and epoch are captured
    /// before waiting on that gate, so a queued caller can never retarget a
    /// replacement daemon that becomes active while it waits. After acquiring
    /// the gate, the same epoch, managed identity, and shutdown state are
    /// revalidated immediately before dispatch.
    ///
    /// A lifecycle operation ticket is registered before the gate wait and
    /// moved into the background task, so app shutdown cannot finish draining
    /// while a rate write (or its queued predecessor) is still outstanding.
    /// The task keeps the gate and ticket until the HTTP request, epoch
    /// recheck, and poison decision all finish.
    ///
    /// Invalid input is rejected locally (definitively pre-request). Any
    /// ambiguous write outcome returns [`BridgeError::RateUnconfirmed`] and
    /// permanently poisons this manager's writer for the rest of the process
    /// lifetime; later writes (including after disconnect/reconnect) return
    /// `RateUnconfirmed` without sending anything. Only an app restart, which
    /// also retires the owned daemon, starts fresh.
    pub async fn set_global_rate_limit(&self, rate: i64) -> Result<i64, BridgeError> {
        if !(0..=MAX_RATE_LIMIT_BPS).contains(&rate) {
            return Err(BridgeError::InvalidResponse);
        }

        if self.rate_writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::RateUnconfirmed);
        }

        // Capture the intended target before waiting on the writer gate. A
        // queued caller must keep operating on the daemon it observed, not on
        // a replacement that becomes active while it is queued.
        let snapshot = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            state.managed_rate_snapshot()?
        };

        // Register before any async work so app shutdown cannot finish
        // draining while this write is still queued or in flight.
        let lifecycle = self
            .lifecycle
            .begin_operation()
            .ok_or(BridgeError::Superseded)?;

        let writer = Arc::clone(&self.rate_writer);
        let gate = Arc::clone(&writer.gate).lock_owned().await;
        if writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::RateUnconfirmed);
        }

        let state = Arc::clone(&self.state);
        let client = Arc::clone(&snapshot.client);
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();

        // The background task owns the gate, lifecycle ticket, and a
        // fail-closed poison guard. Caller cancellation only drops
        // `result_rx`; the revalidation, HTTP request, epoch recheck, and
        // poison decision still finish, and shutdown keeps waiting for the
        // lifecycle ticket.
        tokio::spawn(async move {
            let _gate = gate;
            let operation_lifecycle = lifecycle;
            let mut poison = RateWritePoison::new(Arc::clone(&writer));

            // Revalidate immediately before dispatch. The target may have
            // been retired, replaced, or the app may have begun shutting down
            // while this caller waited for the gate; in that case this write
            // must never be sent.
            let dispatch = if operation_lifecycle.is_shutting_down() {
                Err(BridgeError::Superseded)
            } else {
                match state.lock() {
                    Ok(state) if !state.shutting_down && state.rate_write_is_current(&snapshot) => {
                        Ok(())
                    }
                    Ok(_) => Err(BridgeError::Superseded),
                    Err(_) => Err(BridgeError::State),
                }
            };
            if let Err(error) = dispatch {
                poison.disarm();
                let _ = result_tx.send(Err(error));
                return;
            }

            let operation = client.set_global_rate_limit(rate).await;
            if matches!(&operation, Err(ConnectError::RateUnconfirmed)) {
                poison.poison_now();
            } else {
                poison.disarm();
            }

            let result = {
                let state = match state.lock() {
                    Ok(state) => state,
                    Err(_) => {
                        let result = if matches!(&operation, Err(ConnectError::RateUnconfirmed)) {
                            Err(BridgeError::RateUnconfirmed)
                        } else {
                            Err(BridgeError::State)
                        };
                        let _ = result_tx.send(result);
                        return;
                    }
                };
                // Recheck after both Ok and Err. A stale operation must not
                // leak its old success or old error as the new connection's
                // state, but its poison decision above still stands. A stale
                // ambiguous outcome is global current state (the writer is
                // already poisoned), not a stale connection error, so it
                // surfaces as RateUnconfirmed without any server detail.
                if !state.rate_write_is_current(&snapshot) {
                    if matches!(&operation, Err(ConnectError::RateUnconfirmed)) {
                        Err(BridgeError::RateUnconfirmed)
                    } else {
                        Err(BridgeError::Superseded)
                    }
                } else {
                    operation.map_err(BridgeError::from)
                }
            };
            let _ = result_tx.send(result);
        });

        match result_rx.await {
            Ok(result) => result,
            Err(_) => {
                if self.rate_writer.poisoned.load(Ordering::SeqCst) {
                    Err(BridgeError::RateUnconfirmed)
                } else {
                    Err(BridgeError::State)
                }
            }
        }
    }

    /// Read the daemon's saved max-concurrent-downloads value. Reads are
    /// allowed on manual and managed connections; writes are managed-only.
    pub async fn get_max_concurrent_downloads(&self) -> Result<i64, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let result = client.get_max_concurrent_downloads().await;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        result.map_err(BridgeError::from)
    }

    /// Save the daemon's `network.max_concurrent_downloads` on the owned
    /// bundled daemon only.
    ///
    /// `before` is the value the UI loaded; the daemon rejects a stale edit
    /// with 409 instead of overwriting a concurrent change. Even a same-value
    /// write is sent so an externally changed daemon value surfaces as a
    /// conflict. The app never restarts the daemon. Only a confirmed
    /// 200/readback is success; an
    /// ambiguous outcome returns [`BridgeError::SettingsUnconfirmed`] and
    /// poisons this settings writer until the app restarts, so no later write
    /// is sent and nothing is retried silently. This gate is independent of
    /// the global-rate writer.
    pub async fn set_max_concurrent_downloads(
        &self,
        before: i64,
        value: i64,
    ) -> Result<i64, BridgeError> {
        let range = MAX_CONCURRENT_DOWNLOADS_MIN..=MAX_CONCURRENT_DOWNLOADS_MAX;
        if !range.contains(&before) || !range.contains(&value) {
            return Err(BridgeError::InvalidResponse);
        }
        if self.settings_writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::SettingsUnconfirmed);
        }

        let snapshot = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            state.managed_settings_snapshot()?
        };

        let lifecycle = self
            .lifecycle
            .begin_operation()
            .ok_or(BridgeError::Superseded)?;

        let writer = Arc::clone(&self.settings_writer);
        let gate = Arc::clone(&writer.gate).lock_owned().await;
        if writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::SettingsUnconfirmed);
        }

        let state = Arc::clone(&self.state);
        let client = Arc::clone(&snapshot.client);
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let _gate = gate;
            let operation_lifecycle = lifecycle;
            let mut poison = SettingsWritePoison::new(Arc::clone(&writer));

            let dispatch = if operation_lifecycle.is_shutting_down() {
                Err(BridgeError::Superseded)
            } else {
                match state.lock() {
                    Ok(state) if !state.shutting_down && state.rate_write_is_current(&snapshot) => {
                        Ok(())
                    }
                    Ok(_) => Err(BridgeError::Superseded),
                    Err(_) => Err(BridgeError::State),
                }
            };
            if let Err(error) = dispatch {
                poison.disarm();
                let _ = result_tx.send(Err(error));
                return;
            }

            let operation = client.set_max_concurrent_downloads(before, value).await;
            if matches!(&operation, Err(ConnectError::SettingsUnconfirmed)) {
                poison.poison_now();
            } else {
                poison.disarm();
            }

            let result = {
                let state = match state.lock() {
                    Ok(state) => state,
                    Err(_) => {
                        let result = if matches!(&operation, Err(ConnectError::SettingsUnconfirmed))
                        {
                            Err(BridgeError::SettingsUnconfirmed)
                        } else {
                            Err(BridgeError::State)
                        };
                        let _ = result_tx.send(result);
                        return;
                    }
                };
                if !state.rate_write_is_current(&snapshot) {
                    if matches!(&operation, Err(ConnectError::SettingsUnconfirmed)) {
                        Err(BridgeError::SettingsUnconfirmed)
                    } else {
                        Err(BridgeError::Superseded)
                    }
                } else {
                    operation.map_err(BridgeError::from)
                }
            };
            let _ = result_tx.send(result);
        });

        match result_rx.await {
            Ok(result) => result,
            Err(_) => {
                if self.settings_writer.poisoned.load(Ordering::SeqCst) {
                    Err(BridgeError::SettingsUnconfirmed)
                } else {
                    Err(BridgeError::State)
                }
            }
        }
    }

    fn validate_download_dir_arg(value: &str) -> Result<(), BridgeError> {
        if value.len() > MAX_DOWNLOAD_DIR_LEN || value.contains('\0') {
            return Err(BridgeError::InvalidResponse);
        }
        Ok(())
    }

    /// Read the daemon's saved `general.default_download_dir`. Reads are
    /// allowed on manual and managed connections; the value is daemon-side
    /// state and never implies the path exists on this machine for a remote.
    pub async fn get_default_download_dir(&self) -> Result<String, BridgeError> {
        let (client, epoch) = self.acquire_active()?;
        let result = client.get_default_download_dir().await;

        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.epoch != epoch {
            return Err(BridgeError::Superseded);
        }
        drop(state);
        result.map_err(BridgeError::from)
    }

    /// Save `general.default_download_dir` on the owned bundled daemon only.
    ///
    /// `before` is the exact value the UI loaded; the daemon rejects a stale
    /// edit with 409 instead of overwriting a concurrent change. Empty means
    /// the daemon's current directory. The daemon validates existence on its
    /// own filesystem and needs no restart; already-queued downloads keep the
    /// destination resolved at add time and are never touched. An ambiguous
    /// outcome returns [`BridgeError::SettingsUnconfirmed`] and poisons the
    /// shared settings writer until the app restarts, so no later settings
    /// write is sent and nothing is retried silently. This gate is shared
    /// with the max-concurrent writer.
    pub async fn set_default_download_dir(
        &self,
        before: String,
        value: String,
    ) -> Result<String, BridgeError> {
        Self::validate_download_dir_arg(&before)?;
        Self::validate_download_dir_arg(&value)?;
        if self.settings_writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::SettingsUnconfirmed);
        }

        let snapshot = {
            let state = self.state.lock().map_err(|_| BridgeError::State)?;
            if state.shutting_down {
                return Err(BridgeError::Superseded);
            }
            state.managed_settings_snapshot()?
        };

        let lifecycle = self
            .lifecycle
            .begin_operation()
            .ok_or(BridgeError::Superseded)?;

        let writer = Arc::clone(&self.settings_writer);
        let gate = Arc::clone(&writer.gate).lock_owned().await;
        if writer.poisoned.load(Ordering::SeqCst) {
            return Err(BridgeError::SettingsUnconfirmed);
        }

        let state = Arc::clone(&self.state);
        let client = Arc::clone(&snapshot.client);
        let (result_tx, result_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let _gate = gate;
            let operation_lifecycle = lifecycle;
            let mut poison = SettingsWritePoison::new(Arc::clone(&writer));

            let dispatch = if operation_lifecycle.is_shutting_down() {
                Err(BridgeError::Superseded)
            } else {
                match state.lock() {
                    Ok(state) if !state.shutting_down && state.rate_write_is_current(&snapshot) => {
                        Ok(())
                    }
                    Ok(_) => Err(BridgeError::Superseded),
                    Err(_) => Err(BridgeError::State),
                }
            };
            if let Err(error) = dispatch {
                poison.disarm();
                let _ = result_tx.send(Err(error));
                return;
            }

            let operation = client.set_default_download_dir(&before, &value).await;
            if matches!(&operation, Err(ConnectError::SettingsUnconfirmed)) {
                poison.poison_now();
            } else {
                poison.disarm();
            }

            let result = {
                let state = match state.lock() {
                    Ok(state) => state,
                    Err(_) => {
                        let result = if matches!(&operation, Err(ConnectError::SettingsUnconfirmed))
                        {
                            Err(BridgeError::SettingsUnconfirmed)
                        } else {
                            Err(BridgeError::State)
                        };
                        let _ = result_tx.send(result);
                        return;
                    }
                };
                if !state.rate_write_is_current(&snapshot) {
                    if matches!(&operation, Err(ConnectError::SettingsUnconfirmed)) {
                        Err(BridgeError::SettingsUnconfirmed)
                    } else {
                        Err(BridgeError::Superseded)
                    }
                } else {
                    operation.map_err(BridgeError::from)
                }
            };
            let _ = result_tx.send(result);
        });

        match result_rx.await {
            Ok(result) => result,
            Err(_) => {
                if self.settings_writer.poisoned.load(Ordering::SeqCst) {
                    Err(BridgeError::SettingsUnconfirmed)
                } else {
                    Err(BridgeError::State)
                }
            }
        }
    }

    #[allow(dead_code)]
    fn queue_mutation_snapshot(&self) -> Result<QueueMutationSnapshot, BridgeError> {
        let state = self.state.lock().map_err(|_| BridgeError::State)?;
        if state.shutting_down {
            return Err(BridgeError::Superseded);
        }
        if state.active == ActiveConnection::None {
            return Err(BridgeError::NotConnected);
        }
        Ok(QueueMutationSnapshot { epoch: state.epoch })
    }

    #[allow(dead_code)]
    fn queue_mutation_poisoned(&self) -> bool {
        self.queue_mutation_gate.poisoned.load(Ordering::SeqCst)
    }

    #[cfg(test)]
    fn set_queue_mutation_guard_event_recorder(
        &self,
        recorder: Arc<QueueMutationGuardEventRecorder>,
    ) {
        let mut slot = match self.queue_mutation_gate.guard_event_recorder.lock() {
            Ok(slot) => slot,
            Err(poisoned) => poisoned.into_inner(),
        };
        *slot = Some(recorder);
    }

    /// Spawns a detached queue mutation worker only after nonblocking bounded
    /// admission succeeds.
    ///
    /// Excess requests fail closed with the stable sanitized existing
    /// `BridgeError::BulkUnconfirmed` error before any lifecycle ticket,
    /// worker task, gate permit, or closure dispatch is created; the returned
    /// worker has no task handle and joins immediately. An admitted worker owns
    /// its admission permit and lifecycle ticket across completion, panic, and
    /// abort, releasing them on every exit path.
    ///
    /// HARD INVARIANT: still unwired. After acquiring the queue permit the
    /// admitted worker atomically reserves the snapshot epoch against lifecycle
    /// shutdown and connection state, then invokes the operation with the
    /// captured [`QueueSnapshotBinding`]. That pass is not enforcement: the
    /// closure can IGNORE the passed binding and capture the manager or
    /// otherwise re-read a live client, so no-retarget is an UNENFORCED CALLER
    /// CONTRACT. Real queue actions remain unwired until a hardened capability
    /// prevents manager relookup on the operation path or call-site proof is
    /// provided. Reconnects and shutdowns that win before reservation reject
    /// on the ordinary rejected-dispatch path as `NotDispatched` without
    /// poisoning; separately, the guard is armed as soon as the permit is
    /// owned, before the seam/reservation, so a panic or abort after that
    /// point poisons even if reservation never ran, the closure was never
    /// invoked, and nothing was sent. Do not claim all unsent paths avoid
    /// poison. A reservation that wins may still run against its old captured
    /// client even after reconnect. This does not pin the physical
    /// daemon/listener or prove server effects terminal, and every production
    /// result remains `Ambiguous` and permanently poisons the gate.
    #[allow(dead_code)]
    fn spawn_detached_queue_mutation<T, F, Fut>(
        self: &Arc<Self>,
        snapshot: QueueMutationSnapshot,
        operation: F,
    ) -> (QueueMutationCaller<T>, QueueMutationWorker)
    where
        T: Send + 'static,
        F: FnOnce(QueueSnapshotBinding) -> Fut + Send + 'static,
        Fut: Future<Output = QueueMutationCompletion<T>> + Send + 'static,
    {
        let gate = Arc::clone(&self.queue_mutation_gate);
        let Some(admission_permit) = gate.try_admit() else {
            let (result_tx, result_rx) = tokio::sync::oneshot::channel::<Result<T, BridgeError>>();
            let _ = result_tx.send(Err(BridgeError::BulkUnconfirmed));
            let caller = QueueMutationCaller { result_rx };
            #[cfg(test)]
            let worker = QueueMutationWorker::without_worker_task();
            #[cfg(not(test))]
            let worker = QueueMutationWorker { join: None };
            return (caller, worker);
        };

        let worker_id = NEXT_QUEUE_MUTATION_WORKER_ID.fetch_add(1, Ordering::Relaxed);
        let state = Arc::clone(&self.state);
        let reservation_lifecycle = Arc::clone(&self.lifecycle);
        let lifecycle = self.lifecycle.begin_operation();

        #[cfg(test)]
        let reservation_pause = Arc::clone(&self.queue_mutation_reservation_seam);
        #[cfg(test)]
        let (waiting_tx, waiting_rx) = tokio::sync::watch::channel(false);
        #[cfg(test)]
        let (before_unlock_barrier, before_unlock_reached_rx, mut before_unlock_release_rx) =
            QueueMutationBeforeUnlockBarrier::new();
        #[cfg(test)]
        let task_before_unlock_barrier = Arc::clone(&before_unlock_barrier);

        let (result_tx, result_rx) = tokio::sync::oneshot::channel();

        let join = tokio::spawn(async move {
            let _admission_permit = admission_permit;
            let operation_lifecycle = match lifecycle {
                Some(lifecycle) => lifecycle,
                None => {
                    let _ = result_tx.send(Err(BridgeError::Superseded));
                    return;
                }
            };

            #[cfg(test)]
            let permit = acquire_queue_gate(&gate, waiting_tx).await;
            #[cfg(not(test))]
            let permit = acquire_queue_gate(&gate).await;
            let Some(permit) = permit else {
                let _ = result_tx.send(Err(BridgeError::State));
                return;
            };

            let mut guard = QueueMutationGuard::new(Arc::clone(&gate), permit, worker_id);

            #[cfg(test)]
            reservation_pause.wait().await;

            let dispatch = reserve_queue_mutation_binding(
                &state,
                &reservation_lifecycle,
                &gate,
                snapshot.epoch,
            );

            let (result, terminal) = match dispatch {
                Err(error) => (Err(error), QueueMutationTerminal::NotDispatched),
                Ok(binding) => classify_queue_mutation(operation(binding).await),
            };
            let ambiguous = matches!(terminal, QueueMutationTerminal::Ambiguous);
            if ambiguous {
                guard.commit_poison();
            }

            #[cfg(test)]
            task_before_unlock_barrier
                .reach_and_wait(&mut before_unlock_release_rx)
                .await;

            if !ambiguous {
                guard.disarm();
            }
            drop(guard);
            let _ = result_tx.send(result);
            drop(operation_lifecycle);
        });

        let caller = QueueMutationCaller { result_rx };
        #[cfg(test)]
        let worker = QueueMutationWorker {
            join: Some(join),
            worker_id,
            waiting_rx,
            before_unlock_barrier,
            before_unlock_reached_rx,
        };
        #[cfg(not(test))]
        let worker = QueueMutationWorker { join: Some(join) };
        (caller, worker)
    }

    #[cfg(test)]
    fn install_test_managed(&self, client: Arc<SurgeClient>, pid: u32) -> u64 {
        let _lifecycle = self.hashes.lock_lifecycle();
        self.hashes.cancel_worker();
        let mut state = self.state.lock().expect("test state lock");
        let mut slot = self.hashes.lock_slot();
        slot.store.fence_in_flight();
        state.epoch = state.epoch.wrapping_add(1);
        state.manual = None;
        state.collisions.clear();
        state.test_managed = Some(TestManagedConnection {
            client,
            pid,
            exited: false,
        });
        state.hash_connection_id = Some(new_hash_connection_id());
        state.active = ActiveConnection::Managed;
        state.epoch
    }

    /// Simulate the owned managed child exiting without a connection
    /// transition. The epoch and hash fence deliberately stay unchanged, so
    /// readers must not mistake the loss for a lifecycle supersession.
    #[cfg(all(test, target_os = "linux"))]
    fn mark_test_managed_exited(&self) {
        let mut state = self.state.lock().expect("test state lock");
        if let Some(test) = state.test_managed.as_mut() {
            test.exited = true;
        }
    }

    /// Drop the active connection and fence off any in-flight `connect`.
    ///
    /// Any owned managed daemon is retired as well, outside the lock, with the
    /// bounded graceful shutdown. Keeping it alive but unreachable would leak a
    /// live child and block every later explicit restart. In-flight operations
    /// only hold an `Arc<SurgeClient>` clone, so they observe the new epoch (or
    /// a network error) without stranding state.
    pub fn disconnect(&self) {
        // Abort the stream before any state change so no read survives the
        // disconnect. Hash worker cancellation happens atomically with the
        // fence below.
        self.progress.stop();
        // The shutdown path owns lifecycle fencing once it starts; it also
        // takes any remaining managed server itself. Registering here keeps a
        // concurrent new start from binding the fixed port mid-retirement.
        let lifecycle = match self.lifecycle.begin_operation() {
            Some(guard) => guard,
            None => return,
        };
        // Recover from a poisoned lock: the only mutation is a full reset, so a
        // half-written prior state is safely overwritten.
        let (server, registered) = {
            let _lifecycle = self.hashes.lock_lifecycle();
            self.hashes.cancel_worker();
            #[cfg(test)]
            self.lifecycle_fence_pause.wait();
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            let mut slot = self.hashes.lock_slot();
            slot.store.fence_in_flight();
            state.epoch = state.epoch.wrapping_add(1);
            state.clear_active();
            let server = state.managed.take();
            let registered = if server.is_some() {
                state.mark_retirement();
                true
            } else {
                false
            };
            (server, registered)
        };
        let retirement = if registered {
            let owner = server
                .as_ref()
                .map(|server| server.owner_lifetime())
                .expect("registered retirement must own a server");
            Some(self.retirement_guard_for(owner))
        } else {
            None
        };
        if let Some(server) = server {
            let _ = server.shutdown_blocking();
        }
        drop(retirement);
        drop(lifecycle);
    }
}

fn project(downloads: &[Download]) -> Vec<QueueItemDto> {
    downloads.iter().map(project_item).collect()
}

fn project_item(download: &Download) -> QueueItemDto {
    let bytes_total = clamp_index(download.total_size);
    let mut bytes_done = clamp_index(download.downloaded);
    if bytes_total > 0 && bytes_done > bytes_total {
        bytes_done = bytes_total;
    }
    QueueItemDto {
        id: download.id.clone(),
        name: download.filename.clone(),
        status: map_status(&download.status).to_string(),
        phase: map_phase(download.phase.as_deref(), &download.status),
        processing: download.processing,
        processed: download.processed,
        hook_failed: download
            .hook_error
            .as_deref()
            .is_some_and(|error| !error.trim().is_empty()),
        bytes_done,
        bytes_total,
        speed_bps: sanitize_speed(download.speed),
        added_at: clamp_index(download.added_at),
    }
}

/// Squeeze a signed `int64` metric into `[0, JS_MAX_SAFE_INTEGER]`.
fn clamp_index(value: i64) -> i64 {
    value.clamp(0, JS_MAX_SAFE_INTEGER)
}

/// Non-finite rates collapse to zero; finite rates are clamped into
/// `[0, JS_MAX_SAFE_INTEGER]`.
fn sanitize_speed(speed: f64) -> f64 {
    if speed.is_finite() {
        speed.clamp(0.0, JS_MAX_SAFE_INTEGER as f64)
    } else {
        0.0
    }
}

/// Explicit Surge status projection; anything unrecognized becomes `unknown`.
fn map_status(status: &str) -> &'static str {
    match status {
        "downloading" | "verifying" => "active",
        "queued" => "queued",
        "paused" => "paused",
        "completed" => "completed",
        "error" => "failed",
        "pausing" => "pausing",
        _ => "unknown",
    }
}

/// Sanitize the v0.13.0 `phase` field. Older daemons omit it, so fall back to
/// the already-normalized status (matching the released CLI). Unknown values
/// become `unknown` rather than crossing IPC verbatim.
fn map_phase(phase: Option<&str>, status: &str) -> String {
    match phase.map(str::trim).filter(|phase| !phase.is_empty()) {
        Some("queued") => "queued".to_string(),
        Some("retrying") => "retrying".to_string(),
        Some("downloading") => "downloading".to_string(),
        Some("verifying") => "verifying".to_string(),
        Some("finalizing") => "finalizing".to_string(),
        Some(_) => "unknown".to_string(),
        None => map_status(status).to_string(),
    }
}

/// Bundled daemon resource name for this exact target.
///
/// Only the platform-specific binary is ever selected. Unknown target
/// platforms and architectures fail closed before any resolver, spawn, or
/// filesystem activity.
fn managed_resource_file_name() -> Result<&'static str, ManagedError> {
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        return Ok("surge-x86_64-unknown-linux-gnu");
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        return Ok("surge-aarch64-unknown-linux-gnu");
    }
    #[cfg(all(windows, target_arch = "x86_64"))]
    {
        return Ok("surge-x86_64-pc-windows-msvc.exe");
    }
    #[cfg(all(windows, target_arch = "aarch64"))]
    {
        return Ok("surge-aarch64-pc-windows-msvc.exe");
    }
    #[allow(unreachable_code)]
    Err(ManagedError::UnsupportedPlatform)
}

/// Resolve only the platform-specific bundled daemon through Tauri's resource
/// resolver and validate its identity before it is ever spawned.
fn resolve_managed_binary(app: &tauri::AppHandle) -> Result<PathBuf, ManagedError> {
    let name = managed_resource_file_name()?;
    let relative = format!("resources/{name}");
    let root = app
        .path()
        .resource_dir()
        .map_err(|_| ManagedError::Resource)?;
    let resolved = app
        .path()
        .resolve(&relative, BaseDirectory::Resource)
        .map_err(|_| ManagedError::Resource)?;
    validate_managed_binary(&resolved, &root, name)
}

fn validate_managed_binary(
    resolved: &Path,
    resource_root: &Path,
    expected_name: &str,
) -> Result<PathBuf, ManagedError> {
    if !resolved.is_absolute() || !resource_root.is_absolute() {
        return Err(ManagedError::Resource);
    }
    if resolved.file_name() != Some(OsStr::new(expected_name)) {
        return Err(ManagedError::Resource);
    }

    let metadata = std::fs::symlink_metadata(resolved).map_err(|_| ManagedError::Resource)?;
    if metadata.file_type().is_symlink() || !metadata.file_type().is_file() {
        return Err(ManagedError::Resource);
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if metadata.permissions().mode() & 0o111 == 0 {
            return Err(ManagedError::Resource);
        }
    }

    // The resource must stay inside the resolver's resource root even after
    // symlink resolution (the final component itself was already rejected as
    // a symlink above).
    let canonical_root = resource_root
        .canonicalize()
        .map_err(|_| ManagedError::Resource)?;
    let canonical_binary = resolved
        .canonicalize()
        .map_err(|_| ManagedError::Resource)?;
    if !canonical_binary.starts_with(&canonical_root) {
        return Err(ManagedError::Resource);
    }

    Ok(resolved.to_path_buf())
}

/// Derive the app-owned persistent state directory from Tauri app paths.
fn resolve_managed_state_dir(app: &tauri::AppHandle) -> Result<PathBuf, ManagedError> {
    let local_data = app
        .path()
        .app_local_data_dir()
        .map_err(|_| ManagedError::Paths)?;
    if !local_data.is_absolute() {
        return Err(ManagedError::Paths);
    }
    ensure_app_data_dir(&local_data)?;
    let state_dir = local_data.join("managed-surge");
    if !state_dir.is_absolute() {
        return Err(ManagedError::Paths);
    }
    Ok(state_dir)
}

/// Ensure the Tauri app-local-data directory exists without recursively
/// creating unverified ancestors. The final daemon state child is created and
/// verified by `ManagedStateDir::prepare`.
fn ensure_app_data_dir(dir: &Path) -> Result<(), ManagedError> {
    match std::fs::symlink_metadata(dir) {
        Ok(metadata) => {
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(ManagedError::Paths);
            }
            Ok(())
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            std::fs::create_dir(dir).map_err(|_| ManagedError::Paths)?;
            let metadata = std::fs::symlink_metadata(dir).map_err(|_| ManagedError::Paths)?;
            if metadata.file_type().is_symlink() || !metadata.is_dir() {
                return Err(ManagedError::Paths);
            }
            Ok(())
        }
        Err(_) => Err(ManagedError::Paths),
    }
}

/// Poll an async lifecycle step while remaining responsive to app shutdown.
/// Dropping the returned future (on `None`) is what releases its owned child.
async fn await_lifecycle<F>(lifecycle: &ManagedLifecycle, future: F) -> Option<F::Output>
where
    F: Future,
{
    let mut future = Box::pin(future);
    loop {
        if lifecycle.is_shutting_down() {
            return None;
        }
        if let Ok(output) = tokio::time::timeout(LIFECYCLE_POLL_INTERVAL, &mut future).await {
            return Some(output);
        }
    }
}

/// Claim the single managed-start slot, start the owned daemon, and install
/// it only if the reserved connection epoch is still current.
async fn start_managed_at(
    manager: &ConnectionManager,
    binary: &Path,
    state_dir: &Path,
    home_dir: &Path,
) -> Result<Vec<QueueItemDto>, ManagedError> {
    start_managed_at_with_owner(
        manager,
        binary,
        state_dir,
        home_dir,
        DEFAULT_STARTUP_TIMEOUT,
        None,
    )
    .await
}

async fn start_managed_at_with_owner(
    manager: &ConnectionManager,
    binary: &Path,
    state_dir: &Path,
    home_dir: &Path,
    timeout: Duration,
    cleanup_gate: Option<crate::managed_server::OwnerCleanupGate>,
) -> Result<Vec<QueueItemDto>, ManagedError> {
    // Holds app-shutdown fencing for the whole start/retire window so
    // `shutdown_managed` can wait for this detached operation. This same
    // operation is handed to the owner-cleanup watcher if the start future is
    // cancelled, so app drain never observes a gap on mere cancellation.
    let lifecycle = match manager.lifecycle.begin_operation() {
        Some(guard) => guard,
        None => return Err(ManagedError::ShuttingDown),
    };
    let (ticket, retired) = manager.begin_managed_start()?;
    let owner = OwnerLifetime::new();
    #[cfg(test)]
    if let Some(gate) = cleanup_gate.clone() {
        owner.set_cleanup_gate(gate);
    }
    #[cfg(not(test))]
    let _ = cleanup_gate;
    // The guard replaces the claim with a retirement fence that remains until
    // the real owner thread exits/reaps the child. Install it before retiring
    // any old daemon so cancellation cannot leave `starting` stuck or clear
    // lifecycle accounting early.
    let claim = ManagedStartGuard::new(manager, ticket, owner.clone(), lifecycle);
    let own_retirement = if retired.is_some() {
        manager.register_retirement();
        1
    } else {
        0
    };
    let retirement_owner = retired.as_ref().map(|server| server.owner_lifetime());
    let retirement = match retirement_owner {
        Some(owner) if own_retirement > 0 => Some(manager.retirement_guard_for(owner)),
        _ => None,
    };
    let old = retired;
    // A prior detached retirement (connect/disconnect/newer start) may still
    // own the fixed port. Wait within a fixed bound, or return an explicit
    // retry, before spawning a competing child.
    manager
        .wait_for_prior_retirements(own_retirement, RETIREMENT_WAIT_TIMEOUT)
        .await?;
    if let Some(old) = old {
        // Retire the superseded/crashed daemon outside the lock before a new
        // child can race for the same fixed port.
        let retired = await_lifecycle(&manager.lifecycle, old.shutdown()).await;
        if manager.lifecycle.is_shutting_down() || retired.is_none() {
            return Err(ManagedError::ShuttingDown);
        }
        if retired == Some(false) {
            // Bounded shutdown did not confirm the old child was reaped. Do
            // not spawn a competing child; the still-armed retirement guard
            // keeps the fence and app-drain accounting visible.
            return Err(ManagedError::Retry);
        }
    }
    drop(retirement);
    // The started server owns its child, so dropping it (on cancellation or
    // supersession) retires exactly that child and never a bare/unpinned pid.
    let started = await_lifecycle(
        &manager.lifecycle,
        ManagedServer::start_cancellable_tracked(
            binary,
            state_dir,
            home_dir,
            timeout,
            manager.lifecycle.cancel_flag(),
            owner.clone(),
        ),
    )
    .await;
    // Prefer the explicit shutdown result even if the child failed
    // concurrently because the owner observed the cancellation flag.
    if manager.lifecycle.is_shutting_down() {
        return Err(ManagedError::ShuttingDown);
    }
    let server = match started {
        Some(Ok(server)) => server,
        Some(Err(error)) => return Err(ManagedError::from(error.stage())),
        None => return Err(ManagedError::ShuttingDown),
    };
    let result = manager.finish_managed_start(ticket, server);
    claim.disarm();
    result
}

/// Start the single bundled managed Surge daemon and bind the existing
/// `ConnectionManager` to its pinned client.
///
/// The frontend supplies no endpoint, token, certificate, path, or process
/// id. Resource and state paths are derived exclusively from Tauri's resource
/// resolver, app-local-data directory, and real user home. The returned queue
/// rows are the same sanitized DTO as the manual connect command; credentials
/// never cross IPC.
#[tauri::command]
pub async fn start_managed_surge(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<QueueItemDto>, ManagedError> {
    let binary = resolve_managed_binary(&app)?;
    let home_dir = app.path().home_dir().map_err(|_| ManagedError::Paths)?;
    if !home_dir.is_absolute() || !home_dir.is_dir() {
        return Err(ManagedError::Paths);
    }
    let state_dir = resolve_managed_state_dir(&app)?;
    let result = start_managed_at(&state, &binary, &state_dir, &home_dir).await;
    if result.is_ok() && state.ensure_hash_state(&app).is_ok() {
        state.trigger_hashing();
    }
    result
}

#[tauri::command]
pub async fn connect_surge(
    endpoint: String,
    token: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<QueueItemDto>, BridgeError> {
    state.connect(&endpoint, &token).await
}

#[tauri::command]
pub async fn list_downloads(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<QueueItemDto>, BridgeError> {
    let result = state.list_downloads().await;
    if result.is_ok() && state.ensure_hash_state(&app).is_ok() {
        state.trigger_hashing();
    }
    result
}

/// Authoritative `/list` snapshot plus the stream cursor for merge fencing.
#[tauri::command]
pub async fn list_downloads_snapshot(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<QueueSnapshotDto, BridgeError> {
    let result = state.list_downloads_snapshot().await;
    if result.is_ok() && state.ensure_hash_state(&app).is_ok() {
        state.trigger_hashing();
    }
    result
}

/// Start the authenticated `/events` progress stream for the current
/// connection. `subscription` is the frontend's monotonic epoch; stale starts
/// are ignored by the stream manager.
#[tauri::command]
pub async fn start_progress_stream(
    subscription: u64,
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<(), BridgeError> {
    state.start_progress_stream(subscription, app)
}

/// Open the containing folder of a completed download on the owned managed
/// daemon. Accepts only the server-owned download id; no path crosses IPC.
#[tauri::command]
pub async fn open_download_location(
    id: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<(), BridgeError> {
    state.open_download_location(&id).await
}

/// Read the active global download limit in integer bytes/sec.
#[tauri::command]
pub async fn get_global_rate_limit(
    state: tauri::State<'_, ConnectionManager>,
) -> Result<i64, BridgeError> {
    state.get_global_rate_limit().await
}

/// Apply a nonnegative global download limit in integer bytes/sec and return
/// the confirmed readback. `0` means unlimited. Invalid or unsafe-sized input
/// is rejected as [`BridgeError::InvalidResponse`]; an unreadable/unparseable
/// readback is [`BridgeError::RateUnconfirmed`].
#[tauri::command]
pub async fn set_global_rate_limit(
    rate: i64,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<i64, BridgeError> {
    state.set_global_rate_limit(rate).await
}

/// Read the daemon's saved max-concurrent-downloads value (1–10).
#[tauri::command]
pub async fn get_max_concurrent_downloads(
    state: tauri::State<'_, ConnectionManager>,
) -> Result<i64, BridgeError> {
    state.get_max_concurrent_downloads().await
}

/// Save the daemon's max-concurrent-downloads setting on the owned bundled
/// daemon. `before` is the loaded value for the daemon's conflict check. The
/// daemon is not restarted; the frontend must present the change as pending a
/// restart. An unconfirmed write is never retried automatically.
#[tauri::command]
pub async fn set_max_concurrent_downloads(
    before: i64,
    value: i64,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<i64, BridgeError> {
    state.set_max_concurrent_downloads(before, value).await
}

/// Read the daemon's saved default download folder. Empty means the daemon's
/// current directory. The value is daemon-side state; for a remote daemon it
/// is not a path on this machine.
#[tauri::command]
pub async fn get_default_download_dir(
    state: tauri::State<'_, ConnectionManager>,
) -> Result<String, BridgeError> {
    state.get_default_download_dir().await
}

/// Save the daemon's default download folder on the owned bundled daemon
/// only. `before` is the exact loaded value for the daemon's conflict check.
/// Empty means the daemon's current directory. The daemon validates existence
/// on its own filesystem, needs no restart, and leaves already-queued
/// downloads untouched. An unconfirmed write is never retried automatically.
#[tauri::command]
pub async fn set_default_download_dir(
    before: String,
    value: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<String, BridgeError> {
    state.set_default_download_dir(before, value).await
}

#[tauri::command]
pub fn disconnect_surge(state: tauri::State<'_, ConnectionManager>) {
    state.disconnect();
}

/// Forward a queue control action over the active connection.
///
/// `action` is matched against a strict, case-sensitive allowlist; anything
/// unrecognized becomes a sanitized [`BridgeError::InvalidResponse`]. There is
/// no mapping to Surge's `/purge` route, so this command never explicitly
/// purges completed final files (released `/delete` cancels active transfers
/// and may clean partial bytes). Returns only an acknowledgment — the
/// frontend owns any queue refresh.
#[tauri::command]
pub async fn control_download(
    action: String,
    id: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<(), BridgeError> {
    let action = match action.as_str() {
        "pause" => ControlAction::Pause,
        "resume" => ControlAction::Resume,
        "removeRecord" => ControlAction::RemoveRecord,
        _ => return Err(BridgeError::InvalidResponse),
    };
    state.control_download(action, &id).await
}

/// Apply Pause all or Resume all to the daemon's entire queue.
///
/// `action` is matched against a strict, case-sensitive allowlist (`pauseAll`
/// or `resumeAll`); anything else becomes a sanitized
/// [`BridgeError::InvalidResponse`] without a request. The applied set is the
/// daemon's whole queue, not the rows currently filtered in the UI. Returns
/// only the validated count and per-item results — the frontend owns the fresh
/// queue reconciliation and never retries automatically.
#[tauri::command]
pub async fn bulk_control(
    action: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<BulkControlOutcome, BridgeError> {
    let action = match action.as_str() {
        "pauseAll" => BulkControlAction::PauseAll,
        "resumeAll" => BulkControlAction::ResumeAll,
        _ => return Err(BridgeError::InvalidResponse),
    };
    state.bulk_control(action).await
}

/// Enqueue a download on the active connection through the legacy route.
///
/// The URL is validated locally by the client before any network request; only
/// the sanitized [`AddOutcome`] crosses back to the frontend, and no response
/// field (`id`, `filename`, `status`, `message`) is projected. A stale
/// connection epoch surfaces as [`BridgeError::Superseded`] rather than a
/// stale success.
///
/// This route cannot present the managed destination collision prompt, so it
/// fails closed with [`BridgeError::CollisionPromptRequired`] on a managed
/// connection instead of silently using the legacy managed add. Manual
/// connections keep the legacy behavior deliberately.
#[tauri::command]
pub async fn add_download(
    url: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<AddOutcome, BridgeError> {
    state.add_download(&url).await
}

/// App-wide automatic-hash preference. Defaults to false on first run and is
/// persisted atomically in the app-private managed state directory.
#[tauri::command]
pub fn get_automatic_hash_settings(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<AutomaticHashSettingsDto, BridgeError> {
    state.ensure_hash_state(&app)?;
    Ok(AutomaticHashSettingsDto {
        default_enabled: state.automatic_hash_default()?,
    })
}

/// Persist the app-wide automatic-hash default. It affects the initial state
/// of the next batch checkbox; it does not retroactively hash existing rows.
#[tauri::command]
pub fn set_automatic_hash_default(
    enabled: bool,
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<AutomaticHashSettingsDto, BridgeError> {
    state.ensure_hash_state(&app)?;
    Ok(AutomaticHashSettingsDto {
        default_enabled: state.set_automatic_hash_default(enabled)?,
    })
}

/// Bind automatic hashing to positively acknowledged download ids.
///
/// The IPC payload contains only daemon ids and booleans, never a filesystem
/// path. Duplicate ids in one call keep the last value, invalid ids fail
/// without changing state, and the list is bounded.
#[tauri::command]
pub async fn set_download_hash_intents(
    intents: Vec<HashIntentInput>,
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<DownloadHashDto>, BridgeError> {
    state.ensure_hash_state(&app)?;
    if intents.len() > crate::hash_state::MAX_HASH_INTENTS_PER_CALL {
        return Err(BridgeError::InvalidResponse);
    }
    let intents: Vec<HashIntent> = intents
        .into_iter()
        .map(|intent| HashIntent {
            id: intent.id,
            enabled: intent.enabled,
        })
        .collect();
    state.record_hash_intents(&intents).await
}

/// Current sanitized automatic-hash rows for the owned managed connection.
/// Results associated with another daemon process are never returned, and a
/// completed digest is only served after its authoritative queue record and
/// exact file identity are re-verified. An owned managed connection with
/// unresolved/quarantined hash persistence reports `HashUnconfirmed` instead
/// of an empty success. Manual connections never initialize or own this state.
#[tauri::command]
pub async fn get_download_hashes(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<DownloadHashDto>, BridgeError> {
    state
        .get_download_hashes_fenced(|| state.ensure_hash_state(&app))
        .await
}

/// Ask the single bounded worker to make another pass, then return the
/// re-verified sanitized rows. Hashing itself continues in the background and
/// never blocks this command. An owned managed connection with unresolved or
/// quarantined persistence reports `HashUnconfirmed`; a manual connection keeps
/// the existing best-effort empty-row behavior.
#[tauri::command]
pub async fn refresh_download_hashes(
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<Vec<DownloadHashDto>, BridgeError> {
    state
        .refresh_download_hashes_fenced(|| state.ensure_hash_state(&app))
        .await
}

/// Enqueue a download with the batch checkbox value.
///
/// The id is returned only for a positively acknowledged queued add and is the
/// same id used for the durable hash intent. Pending/duplicate/ambiguous adds
/// carry no id and are never retried automatically.
#[tauri::command]
pub async fn add_download_with_options(
    url: String,
    hash: bool,
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<AddReceiptDto, BridgeError> {
    state.ensure_hash_state(&app)?;
    state.add_download_with_options(&url, hash).await
}

/// Apply one user decision to a pending destination collision.
///
/// `handle` is the opaque local one-use token returned by
/// [`add_download_with_options`]. `action` is a strict allowlist. The daemon's
/// own decision id never crosses IPC and is never logged. A stale, expired, or
/// superseded handle fails with `CollisionStale`; an ambiguous POST fails with
/// `CollisionUnconfirmed` and is never retried.
#[tauri::command]
pub async fn resolve_download_collision(
    handle: String,
    action: String,
    app: tauri::AppHandle,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<CollisionDecisionDto, BridgeError> {
    let action = match action.as_str() {
        "replace" => CollisionAction::Replace,
        "download_anyway" => CollisionAction::DownloadAnyway,
        "cancel" => CollisionAction::Cancel,
        _ => return Err(BridgeError::InvalidResponse),
    };
    // Best-effort: a queued decision that requested hashing needs the hash
    // store loaded. Failure here never blocks the already-queued download; the
    // decision result reports `hash_recorded: false` instead.
    let _ = state.ensure_hash_state(&app);
    state.resolve_download_collision(&handle, action).await
}

/// Forget a pending destination collision handle locally.
///
/// Used when the UI cannot safely present the prompt. No decision POST is sent
/// and nothing is queued or replaced. The call is idempotent and epoch-fenced:
/// a stale handle is either already gone (success) or does not match the
/// current client/epoch (`CollisionStale`), and is never allowed to remove a
/// newer handle.
#[tauri::command]
pub fn discard_download_collision(
    handle: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<(), BridgeError> {
    state.discard_download_collision(&handle)
}

/// Short alias for [`discard_download_collision`].
#[tauri::command]
pub fn discard_collision(
    handle: String,
    state: tauri::State<'_, ConnectionManager>,
) -> Result<(), BridgeError> {
    state.discard_download_collision(&handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(target_os = "linux")]
    use std::sync::atomic::{AtomicU64, Ordering};

    #[cfg(target_os = "linux")]
    static COUNTER: AtomicU64 = AtomicU64::new(0);

    #[cfg(target_os = "linux")]
    fn sandbox_base() -> PathBuf {
        std::env::temp_dir().join(format!(
            "surge-managed-integration-tests-{}",
            std::process::id()
        ))
    }

    #[cfg(target_os = "linux")]
    fn fresh_dir(tag: &str) -> PathBuf {
        std::fs::create_dir_all(sandbox_base()).expect("create sandbox base");
        let id = COUNTER.fetch_add(1, Ordering::SeqCst);
        let dir = sandbox_base().join(format!("{tag}-{}-{id}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("create sandbox child");
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))
                .expect("private sandbox child");
        }
        dir
    }

    #[cfg(target_os = "linux")]
    fn remove_all_best_effort(path: &Path) {
        if path.symlink_metadata().is_ok() {
            if path.is_dir() && !path.is_symlink() {
                let _ = std::fs::remove_dir_all(path);
            } else {
                let _ = std::fs::remove_file(path);
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn port_lock() -> &'static tokio::sync::Mutex<()> {
        crate::managed_server::test_port_lock()
    }

    #[cfg(target_os = "linux")]
    fn real_daemon_binary() -> Option<PathBuf> {
        match std::env::var_os("SURGUI_TEST_DAEMON") {
            None => None,
            Some(value) => {
                let path = PathBuf::from(value);
                assert!(
                    path.is_absolute(),
                    "SURGUI_TEST_DAEMON must be an absolute path"
                );
                assert!(
                    path.is_file(),
                    "SURGUI_TEST_DAEMON must point to an existing file"
                );
                Some(path)
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn pid_alive(pid: u32) -> bool {
        extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        // SAFETY: integer-only existence probe on a pid observed from our child.
        unsafe { kill(pid as i32, 0) == 0 }
    }

    #[cfg(target_os = "linux")]
    fn kill_managed_child_for_test(manager: &ConnectionManager) -> bool {
        let state = manager.state.lock().unwrap();
        state
            .managed
            .as_ref()
            .map(|server| server.kill_owned_child_for_test())
            .unwrap_or(false)
    }

    #[cfg(target_os = "linux")]
    async fn wait_pid_dead(pid: u32, timeout: std::time::Duration) -> bool {
        let start = std::time::Instant::now();
        while start.elapsed() < timeout {
            if !pid_alive(pid) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }
        !pid_alive(pid)
    }

    #[cfg(target_os = "linux")]
    fn write_sleeping_fixture(dir: &Path, pidfile: &Path) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let script = dir.join("sleeping-managed-fixture.sh");
        let escaped = pidfile.to_string_lossy().replace('\'', "'\\''");
        let body = format!("#!/bin/sh\necho $$ > '{escaped}'\nexec /bin/sleep 300\n");
        std::fs::write(&script, body).expect("write fixture");
        std::fs::set_permissions(&script, std::fs::Permissions::from_mode(0o700))
            .expect("chmod fixture");
        script
    }

    #[cfg(target_os = "linux")]
    fn managed_pid(manager: &ConnectionManager) -> Option<u32> {
        manager
            .state
            .lock()
            .ok()
            .and_then(|state| state.managed.as_ref().map(|server| server.pid()))
    }

    #[cfg(target_os = "linux")]
    fn read_pidfile(pidfile: &Path) -> Option<u32> {
        std::fs::read_to_string(pidfile)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok())
    }

    fn claim(manager: &ConnectionManager) -> ManagedStartTicket {
        let (ticket, retired) = manager.begin_managed_start().expect("managed start claim");
        assert!(
            retired.is_none(),
            "a fresh manager must not retire a server"
        );
        ticket
    }

    #[cfg(unix)]
    const HOSTILE_INPUT_MARKERS: &[&str] = &[
        "sk_live_",
        "Bearer ",
        "BEGIN PRIVATE KEY",
        "BEGIN CERTIFICATE",
        "alice@example.com",
        "alice",
        "SURGUI_AUTH_TOKEN",
        "SURGUI_TLS_KEY_PEM",
        "--token",
        "surgui-managed-server",
        "Permission denied",
        "os error",
    ];

    #[cfg(unix)]
    fn assert_managed_stage_code(
        error: &ManagedError,
        expected_debug: &str,
        expected_json: &str,
        extra_forbidden: &[&str],
    ) {
        let display = format!("{error}");
        let debug = format!("{error:?}");
        let json = serde_json::to_string(error).expect("serialize managed error");
        assert_eq!(
            debug, expected_debug,
            "stage code must be fixed and specific"
        );
        assert_eq!(
            json,
            format!("\"{expected_json}\""),
            "serialized code must stay fixed"
        );
        for marker in extra_forbidden.iter().chain(HOSTILE_INPUT_MARKERS.iter()) {
            let marker = *marker;
            assert!(
                !display.contains(marker),
                "Display leaked {marker:?}: {display}"
            );
            assert!(!debug.contains(marker), "Debug leaked {marker:?}: {debug}");
            assert!(
                !json.contains(marker),
                "serialized code leaked {marker:?}: {json}"
            );
        }
        for text in [&display, &debug, &json] {
            assert!(!text.contains('/'), "error text leaked a path: {text}");
            assert!(!text.contains('\\'), "error text leaked a path: {text}");
        }
    }

    #[cfg(target_os = "linux")]
    fn assert_managed_failure_closed(manager: &ConnectionManager) {
        let state = manager.state.lock().unwrap();
        assert!(!state.starting, "failed start must release the claim");
        assert!(
            state.managed.is_none(),
            "failed start must not install a server"
        );
    }

    #[test]
    fn managed_error_codes_are_sanitized() {
        let error = ManagedError::Startup;
        assert_eq!(format!("{error}"), "managed daemon startup failed");
        assert_eq!(format!("{error:?}"), "Startup");
        assert!(!format!("{error:?}").contains("/"));
        assert_eq!(
            serde_json::to_string(&ManagedError::AlreadyStarted).unwrap(),
            "\"alreadyStarted\""
        );
    }

    #[test]
    fn managed_resource_name_is_target_specific() {
        #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
        assert_eq!(
            managed_resource_file_name().unwrap(),
            "surge-x86_64-unknown-linux-gnu"
        );
        #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
        assert_eq!(
            managed_resource_file_name().unwrap(),
            "surge-aarch64-unknown-linux-gnu"
        );
        #[cfg(all(windows, target_arch = "x86_64"))]
        assert_eq!(
            managed_resource_file_name().unwrap(),
            "surge-x86_64-pc-windows-msvc.exe"
        );
        #[cfg(all(windows, target_arch = "aarch64"))]
        assert_eq!(
            managed_resource_file_name().unwrap(),
            "surge-aarch64-pc-windows-msvc.exe"
        );
        #[cfg(not(any(
            all(target_os = "linux", target_arch = "x86_64"),
            all(target_os = "linux", target_arch = "aarch64"),
            all(windows, target_arch = "x86_64"),
            all(windows, target_arch = "aarch64"),
        )))]
        assert_eq!(
            managed_resource_file_name().unwrap_err(),
            ManagedError::UnsupportedPlatform
        );
    }

    #[cfg(unix)]
    #[test]
    fn managed_binary_validation_rejects_unsafe_paths() {
        use std::os::unix::fs::PermissionsExt;

        let root = fresh_dir("resource-root");
        let name = "surge-test-fixture";
        let binary = root.join(name);
        std::fs::write(&binary, b"fixture").expect("write fixture");
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o700))
            .expect("chmod fixture");

        assert_eq!(
            validate_managed_binary(&binary, &root, name).unwrap(),
            binary
        );

        let link = root.join("surge-link");
        std::os::unix::fs::symlink(&binary, &link).expect("create symlink");
        assert_eq!(
            validate_managed_binary(&link, &root, "surge-link").unwrap_err(),
            ManagedError::Resource
        );

        let noexec = root.join("surge-noexec");
        std::fs::write(&noexec, b"fixture").expect("write noexec");
        std::fs::set_permissions(&noexec, std::fs::Permissions::from_mode(0o600))
            .expect("chmod noexec");
        assert_eq!(
            validate_managed_binary(&noexec, &root, "surge-noexec").unwrap_err(),
            ManagedError::Resource
        );

        let directory = root.join("surge-dir");
        std::fs::create_dir(&directory).expect("create directory");
        assert_eq!(
            validate_managed_binary(&directory, &root, "surge-dir").unwrap_err(),
            ManagedError::Resource
        );

        let outside = sandbox_base().join("surge-outside");
        std::fs::write(&outside, b"fixture").expect("write outside fixture");
        std::fs::set_permissions(&outside, std::fs::Permissions::from_mode(0o700))
            .expect("chmod outside fixture");
        assert_eq!(
            validate_managed_binary(&outside, &root, "surge-outside").unwrap_err(),
            ManagedError::Resource
        );

        assert_eq!(
            validate_managed_binary(&root.join("missing"), &root, "missing").unwrap_err(),
            ManagedError::Resource
        );

        let _ = std::fs::remove_file(&outside);
        remove_all_best_effort(&root);
    }

    #[cfg(unix)]
    #[test]
    fn managed_stage_resource_resolution_is_sanitized_and_fixed() {
        use std::os::unix::fs::PermissionsExt;

        let root = fresh_dir("resource-resolution-secret");
        let hostile = "sk_live_TOKEN_alice@example.com-Bearer BEGIN PRIVATE KEY";
        let target = root.join(hostile);
        std::fs::write(&target, b"fixture").expect("write hostile fixture");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o700))
            .expect("chmod hostile fixture");
        let link = root.join("surge-link");
        std::os::unix::fs::symlink(&target, &link).expect("create symlink");
        let root_text = root.to_string_lossy().into_owned();
        let target_text = target.to_string_lossy().into_owned();

        let error = validate_managed_binary(&link, &root, "surge-link").unwrap_err();
        assert_managed_stage_code(&error, "Resource", "resource", &[&root_text, &target_text]);

        remove_all_best_effort(&root);
    }

    #[cfg(unix)]
    #[test]
    fn app_data_dir_creation_is_non_recursive_and_rejects_symlinks() {
        let root = fresh_dir("app-data");
        let child = root.join("child");
        ensure_app_data_dir(&child).expect("create final component");
        assert!(child.is_dir());
        assert_eq!(
            ensure_app_data_dir(&root.join("missing-parent/child")).unwrap_err(),
            ManagedError::Paths
        );

        let target = root.join("target");
        std::fs::create_dir(&target).expect("create target");
        let link = root.join("link");
        std::os::unix::fs::symlink(&target, &link).expect("create symlink");
        assert_eq!(ensure_app_data_dir(&link).unwrap_err(), ManagedError::Paths);

        remove_all_best_effort(&root);
    }

    #[test]
    fn managed_start_claim_is_not_reentrant_and_abort_allows_retry() {
        let manager = ConnectionManager::default();
        let first = claim(&manager);
        assert_eq!(
            manager.begin_managed_start().unwrap_err(),
            ManagedError::AlreadyStarted
        );

        manager.abort_managed_start(first);
        let second = claim(&manager);
        manager.abort_managed_start(second);

        let state = manager.state.lock().unwrap();
        assert!(!state.starting);
        assert!(state.managed.is_none());
    }

    #[test]
    fn disconnect_during_start_prevents_activation_and_allows_retry() {
        let manager = ConnectionManager::default();
        let ticket = claim(&manager);

        manager.disconnect();

        let (activate, starting) = {
            let mut state = manager.state.lock().unwrap();
            let activate = state
                .decide_managed_finish(ticket)
                .expect("finish decision");
            (activate, state.starting)
        };
        assert!(!activate, "a newer epoch must not be overwritten");
        assert!(!starting);

        let retry = claim(&manager);
        manager.abort_managed_start(retry);
    }

    #[test]
    fn stale_claim_cannot_finish_a_newer_start() {
        let manager = ConnectionManager::default();
        let stale = claim(&manager);
        manager.abort_managed_start(stale);
        let current = claim(&manager);

        let mut state = manager.state.lock().unwrap();
        assert_eq!(
            state.decide_managed_finish(stale).unwrap_err(),
            ManagedError::Superseded
        );
        assert!(
            state.starting,
            "stale finish must not clear the newer claim"
        );
        drop(state);

        manager.abort_managed_start(current);
    }

    #[test]
    fn shutdown_invalidates_start_and_fences_new_claims() {
        let manager = ConnectionManager::default();
        let ticket = claim(&manager);
        manager.shutdown_managed();

        let mut state = manager.state.lock().unwrap();
        assert_eq!(
            state.decide_managed_finish(ticket).unwrap_err(),
            ManagedError::ShuttingDown
        );
        drop(state);

        assert_eq!(
            manager.begin_managed_start().unwrap_err(),
            ManagedError::ShuttingDown
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_stage_process_launch_failure_is_sanitized_and_fails_closed() {
        let root = fresh_dir("process-launch-failure");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let binary = root.join("missing-managed-daemon-sk_live_TOKEN_alice@example.com");
        let state_dir = root.join("state");
        let binary_text = binary.to_string_lossy().into_owned();
        let root_text = root.to_string_lossy().into_owned();

        let manager = ConnectionManager::default();
        let error = start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .unwrap_err();
        assert_managed_stage_code(&error, "Process", "process", &[&binary_text, &root_text]);

        let retry = claim(&manager);
        manager.abort_managed_start(retry);
        assert_managed_failure_closed(&manager);

        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_stage_state_preparation_failure_is_sanitized_and_fails_closed() {
        let root = fresh_dir("state-preparation-failure");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let binary = root.join("missing-managed-daemon-sk_live_TOKEN_alice@example.com");
        let state_dir = root.join("state-sk_live_TOKEN_alice@example.com");
        std::fs::write(&state_dir, b"not a directory").expect("write hostile state fixture");
        let binary_text = binary.to_string_lossy().into_owned();
        let state_text = state_dir.to_string_lossy().into_owned();
        let root_text = root.to_string_lossy().into_owned();

        let manager = ConnectionManager::default();
        let error = start_managed_at_with_owner(
            &manager,
            &binary,
            &state_dir,
            &home,
            Duration::from_millis(200),
            None,
        )
        .await
        .unwrap_err();
        assert_managed_stage_code(
            &error,
            "Paths",
            "paths",
            &[&binary_text, &state_text, &root_text],
        );

        let retry = claim(&manager);
        manager.abort_managed_start(retry);
        assert_managed_failure_closed(&manager);

        remove_all_best_effort(&root);
    }

    #[test]
    fn managed_start_future_and_guard_are_send() {
        fn assert_send<T: Send>(_: T) {}

        let manager = ConnectionManager::default();
        let future = start_managed_at(
            &manager,
            Path::new("/nonexistent-managed-daemon"),
            Path::new("/nonexistent-managed-state"),
            Path::new("/nonexistent-managed-home"),
        );
        // Never polled: compile-time regression guard for the Tauri command
        // future being !Send (the original `&Receiver`-across-await defect).
        assert_send(future);

        let ticket = claim(&manager);
        let lifecycle = manager
            .lifecycle
            .begin_operation()
            .expect("lifecycle operation");
        assert_send(ManagedStartGuard::new(
            &manager,
            ticket,
            OwnerLifetime::finished_for_test(),
            lifecycle,
        ));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn cancelled_startup_releases_claim_and_cleans_child() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("cancel-startup");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = ConnectionManager::default();
        let mut start = Box::pin(start_managed_at(&manager, &script, &state_dir, &home));
        let mut child_pid = None;
        for _ in 0..500 {
            tokio::select! {
                result = &mut start => {
                    panic!("sleeping fixture must not become ready: {:?}", result);
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    child_pid = Some(pid);
                    break;
                }
            }
        }
        let child_pid = child_pid.expect("fixture child must have spawned");
        assert!(pid_alive(child_pid));

        // Cancel the command future. The RAII guard must release the claim and
        // the owned child must be killed/reaped without a stranded lease.
        drop(start);
        assert!(
            wait_pid_dead(child_pid, std::time::Duration::from_secs(10)).await,
            "cancelled startup must clean up its owned child"
        );

        let retry = claim(&manager);
        manager.abort_managed_start(retry);
        let state = manager.state.lock().unwrap();
        assert!(!state.starting);
        assert!(state.managed.is_none());
        drop(state);

        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_retirement(manager: &ConnectionManager, minimum: usize) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < deadline {
            if manager.state.lock().unwrap().retiring >= minimum {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("retirement fence was not registered");
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_new_pid(pidfile: &Path, old: u32, timeout: std::time::Duration) -> u32 {
        let deadline = std::time::Instant::now() + timeout;
        while std::time::Instant::now() < deadline {
            if let Ok(text) = std::fs::read_to_string(pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    if pid != old {
                        return pid;
                    }
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("restart did not spawn a new child");
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_retirement_release(manager: &ConnectionManager) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < deadline {
            if manager.state.lock().unwrap().retiring == 0 {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("retirement fence was not released after confirmed reap");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_start_blocks_restart_until_real_owner_reaped() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("cancel-owner-fence");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = Arc::new(ConnectionManager::default());
        let gate = crate::managed_server::OwnerCleanupGate::new();
        gate.hold();

        let start_manager = Arc::clone(&manager);
        let start_script = script.clone();
        let start_home = home.clone();
        let start_state = state_dir.clone();
        let mut start = Box::pin(start_managed_at_with_owner(
            &start_manager,
            &start_script,
            &start_state,
            &start_home,
            std::time::Duration::from_secs(60),
            Some(gate.clone()),
        ));
        let mut child_pid = None;
        for _ in 0..500 {
            tokio::select! {
                result = &mut start => {
                    panic!("sleeping fixture must not become ready: {:?}", result);
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    child_pid = Some(pid);
                    break;
                }
            }
        }
        let old_pid = child_pid.expect("fixture child must have spawned");
        assert!(pid_alive(old_pid));

        // Cancel the start future exactly as a dropped command would. The
        // owner is gated in its cleanup path, so the child is deterministically
        // still alive while the restart is attempted.
        drop(start);
        wait_for_retirement(&manager, 1).await;
        assert!(pid_alive(old_pid), "gated owner child must still be alive");

        let restart_manager = Arc::clone(&manager);
        let restart_script = script.clone();
        let restart_home = home.clone();
        let restart_state = state_dir.clone();
        let restart = tokio::spawn(async move {
            start_managed_at(
                &restart_manager,
                &restart_script,
                &restart_state,
                &restart_home,
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            !restart.is_finished(),
            "restart must wait for the real owner retirement"
        );
        let still_old = std::fs::read_to_string(&pidfile)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok());
        assert_eq!(
            still_old,
            Some(old_pid),
            "restart must not spawn while the old child still lives"
        );
        assert!(pid_alive(old_pid));

        gate.release();
        assert!(
            wait_pid_dead(old_pid, std::time::Duration::from_secs(10)).await,
            "released owner must kill/reap the old child"
        );
        wait_for_retirement_release(&manager).await;
        let new_pid = wait_for_new_pid(&pidfile, old_pid, std::time::Duration::from_secs(10)).await;
        assert!(pid_alive(new_pid));

        restart.abort();
        let _ = restart.await;
        assert!(
            wait_pid_dead(new_pid, std::time::Duration::from_secs(10)).await,
            "aborted restart must clean up its child"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn app_shutdown_waits_for_cancelled_owner_reap() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("cancel-owner-shutdown");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = Arc::new(ConnectionManager::default());
        let gate = crate::managed_server::OwnerCleanupGate::new();
        gate.hold();

        let start_manager = Arc::clone(&manager);
        let start_script = script.clone();
        let start_home = home.clone();
        let start_state = state_dir.clone();
        let mut start = Box::pin(start_managed_at_with_owner(
            &start_manager,
            &start_script,
            &start_state,
            &start_home,
            std::time::Duration::from_secs(60),
            Some(gate.clone()),
        ));
        let mut child_pid = None;
        for _ in 0..500 {
            tokio::select! {
                result = &mut start => {
                    panic!("sleeping fixture must not become ready: {:?}", result);
                }
                _ = tokio::time::sleep(std::time::Duration::from_millis(10)) => {}
            }
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    child_pid = Some(pid);
                    break;
                }
            }
        }
        let child_pid = child_pid.expect("fixture child must have spawned");
        drop(start);
        wait_for_retirement(&manager, 1).await;
        assert!(pid_alive(child_pid));

        let shutdown_manager = Arc::clone(&manager);
        let shutdown = tokio::spawn(async move { shutdown_manager.shutdown_managed() });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !shutdown.is_finished(),
            "app drain must not complete on mere future cancellation"
        );
        assert!(pid_alive(child_pid));

        gate.release();
        assert!(
            wait_pid_dead(child_pid, std::time::Duration::from_secs(10)).await,
            "cancelled owner must kill/reap its child"
        );
        let drained = tokio::time::timeout(std::time::Duration::from_secs(10), shutdown)
            .await
            .expect("app shutdown must finish after reaping")
            .expect("shutdown task");
        assert!(drained, "app drain must only complete after reaping");
        assert_eq!(manager.state.lock().unwrap().retiring, 0);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_stage_readiness_failure_is_sanitized_and_reaps_owned_child() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("readiness-failure");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);
        let script_text = script.to_string_lossy().into_owned();
        let root_text = root.to_string_lossy().into_owned();

        let manager = ConnectionManager::default();
        let error = start_managed_at_with_owner(
            &manager,
            &script,
            &state_dir,
            &home,
            std::time::Duration::from_millis(250),
            None,
        )
        .await
        .unwrap_err();
        assert_managed_stage_code(
            &error,
            "Readiness",
            "readiness",
            &[&script_text, &root_text],
        );

        let pid = read_pidfile(&pidfile).expect("fixture child must have spawned");
        assert!(
            wait_pid_dead(pid, std::time::Duration::from_secs(10)).await,
            "failed readiness must reap only the owned child"
        );
        assert_managed_failure_closed(&manager);

        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_start_blocks_restart_and_app_drain_until_owner_reaped() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("failed-owner-fence");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = Arc::new(ConnectionManager::default());
        let gate = crate::managed_server::OwnerCleanupGate::new();
        gate.hold();

        // Short readiness timeout makes this a genuine failed start while the
        // real owner still has a live child blocked in cleanup.
        let error = start_managed_at_with_owner(
            &manager,
            &script,
            &state_dir,
            &home,
            std::time::Duration::from_millis(150),
            Some(gate.clone()),
        )
        .await
        .unwrap_err();
        assert_managed_stage_code(&error, "Readiness", "readiness", &[]);
        wait_for_retirement(&manager, 1).await;
        let old_pid = std::fs::read_to_string(&pidfile)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok())
            .expect("fixture child must have spawned");
        assert!(
            pid_alive(old_pid),
            "gated failed-start owner child must still be alive"
        );

        let restart_manager = Arc::clone(&manager);
        let restart_script = script.clone();
        let restart_home = home.clone();
        let restart_state = state_dir.clone();
        let restart = tokio::spawn(async move {
            start_managed_at(
                &restart_manager,
                &restart_script,
                &restart_state,
                &restart_home,
            )
            .await
        });
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        assert!(
            !restart.is_finished(),
            "failed-start retry must wait for owner reaping"
        );
        let still_old = std::fs::read_to_string(&pidfile)
            .ok()
            .and_then(|text| text.trim().parse::<u32>().ok());
        assert_eq!(still_old, Some(old_pid));

        let shutdown_manager = Arc::clone(&manager);
        let shutdown = tokio::spawn(async move { shutdown_manager.shutdown_managed() });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !shutdown.is_finished(),
            "app drain must not complete before the owner is reaped"
        );
        assert!(pid_alive(old_pid));

        gate.release();
        assert!(
            wait_pid_dead(old_pid, std::time::Duration::from_secs(10)).await,
            "released owner must kill/reap the failed-start child"
        );
        let drained = tokio::time::timeout(std::time::Duration::from_secs(10), shutdown)
            .await
            .expect("app shutdown must finish after reaping")
            .expect("shutdown task");
        assert!(drained, "app drain must only complete after reaping");
        assert_eq!(manager.state.lock().unwrap().retiring, 0);

        let _ = restart.await;
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn concurrent_refresh_and_control_share_managed_server() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("concurrent-managed");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        let initial = start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        assert!(initial.is_empty());
        let pid = managed_pid(&manager).expect("owned server retained");

        // Cancel an in-flight network operation after one poll. It holds only
        // an Arc client clone, so the owned server and child are untouched.
        let mut in_flight = Box::pin(manager.refresh());
        let mut first_poll = None;
        std::future::poll_fn(|cx| {
            first_poll = Some(std::future::Future::poll(in_flight.as_mut(), cx));
            std::task::Poll::Ready(())
        })
        .await;
        assert!(
            matches!(first_poll, Some(std::task::Poll::Pending)),
            "network refresh must be in flight after its first poll"
        );
        drop(in_flight);
        assert_eq!(managed_pid(&manager), Some(pid));
        assert!(pid_alive(pid));

        let (r1, r2, r3, control) = tokio::join!(
            manager.refresh(),
            manager.list_downloads(),
            manager.refresh(),
            manager.control_download(ControlAction::RemoveRecord, "missing-test-id"),
        );
        assert!(r1.is_ok(), "concurrent refresh 1 failed: {r1:?}");
        assert!(r2.is_ok(), "concurrent list failed: {r2:?}");
        assert!(r3.is_ok(), "concurrent refresh 2 failed: {r3:?}");
        assert!(
            !matches!(&control, Err(BridgeError::NotConnected)),
            "concurrent control must not see NotConnected: {control:?}"
        );
        assert_eq!(managed_pid(&manager), Some(pid), "server must stay owned");
        assert!(pid_alive(pid));
        assert!(manager.refresh().await.is_ok());

        manager.shutdown_managed();
        assert!(wait_pid_dead(pid, std::time::Duration::from_secs(10)).await);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn crashed_managed_child_allows_explicit_restart() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("crashed-managed");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        let first_pid = managed_pid(&manager).expect("owned server retained");
        assert!(
            kill_managed_child_for_test(&manager),
            "owned child kill request must reach the owner thread"
        );
        assert!(wait_pid_dead(first_pid, std::time::Duration::from_secs(10)).await);

        let start = std::time::Instant::now();
        while start.elapsed() < std::time::Duration::from_secs(10) {
            let exited = {
                let state = manager.state.lock().unwrap();
                state
                    .managed
                    .as_ref()
                    .map(|server| server.has_exited())
                    .unwrap_or(true)
            };
            if exited {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(25)).await;
        }

        let restarted = start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("explicit restart after crash must succeed");
        assert!(restarted.is_empty());
        let second_pid = managed_pid(&manager).expect("restarted server retained");
        assert_ne!(second_pid, first_pid);
        assert!(pid_alive(second_pid));
        assert!(manager.refresh().await.is_ok());

        manager.shutdown_managed();
        assert!(wait_pid_dead(second_pid, std::time::Duration::from_secs(10)).await);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn disconnect_stops_managed_child_and_allows_restart() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("disconnect-managed");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        let first_pid = managed_pid(&manager).expect("owned server retained");

        manager.disconnect();
        assert!(managed_pid(&manager).is_none());
        assert!(wait_pid_dead(first_pid, std::time::Duration::from_secs(10)).await);
        assert_eq!(
            manager.refresh().await.unwrap_err(),
            BridgeError::NotConnected
        );

        let restarted = start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("restart after disconnect must succeed");
        assert!(restarted.is_empty());
        let second_pid = managed_pid(&manager).expect("restarted server retained");
        assert_ne!(second_pid, first_pid);
        assert!(pid_alive(second_pid));

        manager.shutdown_managed();
        assert!(wait_pid_dead(second_pid, std::time::Duration::from_secs(10)).await);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn inactive_live_managed_child_does_not_block_restart() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("inactive-managed");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        let old_pid = managed_pid(&manager).expect("owned server retained");

        // Simulate the old failure mode: a live daemon retained in state but
        // no longer reachable as the active connection.
        {
            let mut state = manager.state.lock().unwrap();
            state.active = ActiveConnection::None;
        }
        let (claim, retired) = manager
            .begin_managed_start()
            .expect("unreachable live daemon must not block an explicit restart");
        let retired = retired.expect("old live daemon must be removed from state");
        retired.shutdown().await;
        assert!(wait_pid_dead(old_pid, std::time::Duration::from_secs(10)).await);
        manager.abort_managed_start(claim);

        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    fn read_http_headers(stream: &mut impl std::io::Read) -> Vec<u8> {
        let mut buf = Vec::new();
        let mut byte = [0u8; 1];
        while !buf.ends_with(b"\r\n\r\n") && buf.len() < 16 * 1024 {
            match stream.read(&mut byte) {
                Ok(0) => break,
                Ok(_) => buf.push(byte[0]),
                Err(_) => break,
            }
        }
        buf
    }

    #[cfg(target_os = "linux")]
    fn manual_plain_listener(
        response: &'static [u8],
        status_line: &'static [u8],
    ) -> (
        String,
        std::sync::mpsc::Receiver<Vec<u8>>,
        std::thread::JoinHandle<()>,
    ) {
        use std::io::Write;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind manual listener");
        let addr = listener.local_addr().expect("manual listener addr");
        let (capture_tx, capture_rx) = std::sync::mpsc::channel::<Vec<u8>>();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept manual client");
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .expect("manual read timeout");
            let request = read_http_headers(&mut stream);
            let response_head = format!(
                "HTTP/1.1 {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                String::from_utf8_lossy(status_line),
                response.len()
            );
            stream
                .write_all(response_head.as_bytes())
                .expect("manual response head");
            stream.write_all(response).expect("manual response body");
            stream.flush().expect("manual response flush");
            let _ = capture_tx.send(request);
        });
        (format!("http://{addr}"), capture_rx, server)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn manual_connect_retires_managed_daemon_and_never_shuts_down_manual() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("manual-switch");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        let old_pid = managed_pid(&manager).expect("owned server retained");

        let (endpoint, captured, server) = manual_plain_listener(b"[]", b"200 OK");
        let items = manager
            .connect(&endpoint, "manual-token")
            .await
            .expect("manual connect must succeed");
        assert!(items.is_empty());
        assert!(managed_pid(&manager).is_none(), "managed binding retired");
        assert!(
            wait_pid_dead(old_pid, std::time::Duration::from_secs(10)).await,
            "manual switch must retire the superseded managed daemon"
        );
        {
            let state = manager.state.lock().unwrap();
            assert!(state.active == ActiveConnection::Manual);
            assert!(state.manual.is_some());
            assert!(state.managed.is_none());
        }

        let request = captured
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("captured manual request");
        server.join().expect("manual server thread");
        let text = String::from_utf8_lossy(&request);
        assert!(text.starts_with("GET /list HTTP/1.1"));
        assert!(
            !text.to_ascii_lowercase().contains("/shutdown"),
            "the manual listener must never receive a shutdown request"
        );

        manager.disconnect();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn failed_manual_connect_retires_managed_daemon_without_orphan() {
        let _guard = port_lock().lock().await;
        let Some(binary) = real_daemon_binary() else {
            eprintln!("skipping: real daemon fixture not available");
            return;
        };
        let root = fresh_dir("manual-failure");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");

        let manager = ConnectionManager::default();
        start_managed_at(&manager, &binary, &state_dir, &home)
            .await
            .expect("managed daemon must start");
        let old_pid = managed_pid(&manager).expect("owned server retained");

        let (endpoint, captured, server) =
            manual_plain_listener(b"boom", b"500 Internal Server Error");
        let error = manager
            .connect(&endpoint, "manual-token")
            .await
            .expect_err("manual connect must fail");
        assert_eq!(error, BridgeError::InvalidResponse);
        assert!(managed_pid(&manager).is_none(), "managed binding retired");
        assert!(
            wait_pid_dead(old_pid, std::time::Duration::from_secs(10)).await,
            "failed manual attempt must not orphan the managed daemon"
        );

        let request = captured
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("captured manual request");
        server.join().expect("manual server thread");
        let text = String::from_utf8_lossy(&request);
        assert!(!text.to_ascii_lowercase().contains("/shutdown"));

        manager.disconnect();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn app_shutdown_accounts_for_detached_start_and_reaps_child() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("app-shutdown-start");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = Arc::new(ConnectionManager::default());
        let start_manager = Arc::clone(&manager);
        let start_script = script.clone();
        let start_home = home.clone();
        let start_state = state_dir.clone();
        let task = tokio::spawn(async move {
            start_managed_at(&start_manager, &start_script, &start_state, &start_home).await
        });

        let mut child_pid = None;
        let wait_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < wait_deadline {
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    child_pid = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let child_pid = child_pid.expect("fixture child must have spawned");
        assert!(pid_alive(child_pid));
        assert!(!task.is_finished(), "start must still be detached");

        // App Exit while the start owns a spawned daemon that is not yet in
        // ConnectionState. Shutdown must cancel and account for it.
        let started = std::time::Instant::now();
        manager.shutdown_managed();
        let elapsed = started.elapsed();
        let result = task.await.expect("detached start task must join");
        assert_eq!(result.unwrap_err(), ManagedError::ShuttingDown);
        assert!(
            elapsed < std::time::Duration::from_secs(12),
            "app shutdown must stay bounded"
        );
        assert!(
            wait_pid_dead(child_pid, std::time::Duration::from_secs(10)).await,
            "detached start child must be killed/reaped"
        );
        {
            let state = manager.state.lock().unwrap();
            assert!(state.managed.is_none());
            assert!(!state.starting);
            assert!(state.shutting_down);
            assert_eq!(state.retiring, 0);
        }
        assert_eq!(
            start_managed_at(&manager, &script, &state_dir, &home)
                .await
                .unwrap_err(),
            ManagedError::ShuttingDown
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn new_start_waits_for_detached_retirement_before_spawning() {
        let _guard = port_lock().lock().await;
        let root = fresh_dir("retirement-gate");
        let home = root.join("home");
        std::fs::create_dir(&home).expect("create home");
        let state_dir = root.join("state");
        let pidfile = root.join("child.pid");
        let script = write_sleeping_fixture(&root, &pidfile);

        let manager = Arc::new(ConnectionManager::default());
        // Gate: a prior detached retirement is registered but has not finished.
        {
            let mut state = manager.state.lock().unwrap();
            state.mark_retirement();
        }
        let retirement_manager = Arc::clone(&manager);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let retirement = std::thread::spawn(move || {
            let _guard = retirement_manager.retirement_guard();
            let _ = ready_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
        });
        ready_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("retirement gate ready");

        let start_manager = Arc::clone(&manager);
        let start_script = script.clone();
        let start_home = home.clone();
        let start_state = state_dir.clone();
        let task = tokio::spawn(async move {
            start_managed_at(&start_manager, &start_script, &start_state, &start_home).await
        });

        let claim_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while std::time::Instant::now() < claim_deadline {
            let starting = manager.state.lock().unwrap().starting;
            if starting {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert!(
            manager.state.lock().unwrap().starting,
            "start must claim first"
        );
        // While the retirement gate is held, the new start must not spawn a
        // competing child for the fixed port.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !pidfile.exists(),
            "new start must wait for the detached retirement"
        );
        assert!(!task.is_finished());

        release_tx.send(()).expect("release retirement gate");
        retirement.join().expect("retirement gate thread");
        let mut child_pid = None;
        let spawn_deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while std::time::Instant::now() < spawn_deadline {
            if let Ok(text) = std::fs::read_to_string(&pidfile) {
                if let Ok(pid) = text.trim().parse::<u32>() {
                    child_pid = Some(pid);
                    break;
                }
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let child_pid = child_pid.expect("start must proceed after retirement completes");
        assert!(
            manager.state.lock().unwrap().retiring == 0,
            "retirement gate must be released before spawning"
        );

        task.abort();
        let _ = task.await;
        assert!(
            wait_pid_dead(child_pid, std::time::Duration::from_secs(10)).await,
            "aborted start must clean up its owned child"
        );
        remove_all_best_effort(&root);
    }

    #[test]
    fn late_confirmed_reap_clears_retirement_and_drain() {
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().unwrap();
            state.mark_retirement();
        }
        let owner = OwnerLifetime::new();
        let operation = manager.lifecycle.begin_cleanup();
        spawn_owner_cleanup(Arc::clone(&manager.state), owner.clone(), operation, true);

        assert_eq!(manager.state.lock().unwrap().retiring, 1);
        assert!(
            !manager
                .lifecycle
                .wait_for_drain(std::time::Duration::from_millis(25)),
            "a pending owner must keep the drain incomplete"
        );

        // Confirmation arrives after the bounded observation window. It must
        // still release the restart fence and the drain marker.
        owner.finish_for_test(true);
        assert_eq!(manager.state.lock().unwrap().retiring, 0);
        assert!(
            manager
                .lifecycle
                .wait_for_drain(std::time::Duration::from_millis(500)),
            "late confirmed reap must complete the drain"
        );
    }

    #[test]
    fn failed_double_reap_keeps_fence_and_drain_outstanding() {
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().unwrap();
            state.mark_retirement();
        }
        let owner = OwnerLifetime::new();
        let operation = manager.lifecycle.begin_cleanup();
        spawn_owner_cleanup(Arc::clone(&manager.state), owner.clone(), operation, true);

        // Both the bounded probe and the retained reaper failed to confirm an
        // exit. Success must not be claimed and both markers stay outstanding.
        owner.finish_for_test(false);
        assert!(!owner.was_reaped());
        assert_eq!(manager.state.lock().unwrap().retiring, 1);
        assert!(
            !manager
                .lifecycle
                .wait_for_drain(std::time::Duration::from_millis(25)),
            "unconfirmed reap must never complete the drain"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn app_shutdown_waits_for_detached_retirement() {
        let manager = Arc::new(ConnectionManager::default());
        {
            let mut state = manager.state.lock().unwrap();
            state.mark_retirement();
        }
        let retirement_manager = Arc::clone(&manager);
        let (ready_tx, ready_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let retirement = std::thread::spawn(move || {
            let _operation = retirement_manager
                .lifecycle
                .begin_operation()
                .expect("retirement lifecycle operation");
            let _guard = retirement_manager.retirement_guard();
            let _ = ready_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
        });
        ready_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("retirement gate ready");

        let shutdown_manager = Arc::clone(&manager);
        let shutdown = tokio::spawn(async move {
            shutdown_manager.shutdown_managed();
        });
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        assert!(
            !shutdown.is_finished(),
            "app shutdown must wait for a detached retirement"
        );

        release_tx.send(()).expect("release retirement gate");
        retirement.join().expect("retirement gate thread");
        tokio::time::timeout(std::time::Duration::from_secs(2), shutdown)
            .await
            .expect("app shutdown must drain within its bound")
            .expect("shutdown task");
        assert_eq!(manager.state.lock().unwrap().retiring, 0);
        assert!(manager.state.lock().unwrap().shutting_down);
    }

    #[tokio::test]
    async fn prior_retirement_wait_is_bounded_and_retryable() {
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().unwrap();
            state.mark_retirement();
        }
        let started = std::time::Instant::now();
        let error = manager
            .wait_for_prior_retirements(0, std::time::Duration::from_millis(100))
            .await
            .unwrap_err();
        assert_eq!(error, ManagedError::Retry);
        assert!(started.elapsed() >= std::time::Duration::from_millis(90));
        assert!(started.elapsed() < std::time::Duration::from_secs(2));

        {
            let mut state = manager.state.lock().unwrap();
            state.finish_retirement();
        }
        manager
            .wait_for_prior_retirements(0, std::time::Duration::from_millis(100))
            .await
            .expect("retry succeeds once retirement is complete");
    }

    // -----------------------------------------------------------------------
    // Global rate writer ordering/fencing against a loopback managed target.
    // -----------------------------------------------------------------------

    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::mpsc;
    use std::thread;

    struct RateTestCaptured {
        request_line: String,
        body: String,
    }

    const RATE_TEST_LIST: &str = r#"[{"id":"r-001","url":"https://dl.example.test/rate.bin","filename":"rate.bin","total_size":10,"downloaded":1,"progress":10.0,"speed":0.0,"status":"downloading","eta":1}]"#;

    fn rate_test_write_response(stream: &mut TcpStream, status_line: &str, body: &str) {
        let response = format!(
            "HTTP/1.1 {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            status_line,
            body.len(),
            body
        );
        let _ = stream.write_all(response.as_bytes());
        let _ = stream.flush();
    }

    fn rate_test_accept(listener: &TcpListener) -> TcpStream {
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    stream.set_nonblocking(false).expect("blocking stream");
                    return stream;
                }
                Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "no loopback connection accepted within deadline"
                    );
                    thread::sleep(std::time::Duration::from_millis(10));
                }
                Err(error) => panic!("accept failed: {error}"),
            }
        }
    }

    fn rate_test_read_head(stream: &mut TcpStream) -> String {
        let mut buf = [0u8; 4096];
        let mut head = Vec::new();
        while !head.windows(4).any(|window| window == b"\r\n\r\n") {
            match stream.read(&mut buf) {
                Ok(0) | Err(_) => break,
                Ok(count) => head.extend_from_slice(&buf[..count]),
            }
        }
        String::from_utf8_lossy(&head).to_string()
    }

    fn rate_test_capture_with_timeout(
        stream: &mut TcpStream,
        timeout: std::time::Duration,
    ) -> RateTestCaptured {
        stream
            .set_read_timeout(Some(timeout))
            .expect("set read timeout");
        let head = rate_test_read_head(stream);
        let head_end = head
            .find("\r\n\r\n")
            .map(|index| index + 4)
            .unwrap_or(head.len());
        let content_length: usize = head
            .get(..head_end)
            .unwrap_or_default()
            .split("\r\n")
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse().ok())
            .unwrap_or(0);
        let mut remaining = content_length.saturating_sub(head.len().saturating_sub(head_end));
        let mut body_bytes = head
            .as_bytes()
            .get(head_end..)
            .map(|tail| tail.to_vec())
            .unwrap_or_default();
        let mut buffer = [0u8; 4096];
        while remaining > 0 {
            match stream.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(count) => {
                    body_bytes.extend_from_slice(&buffer[..count]);
                    remaining = remaining.saturating_sub(count);
                }
            }
        }
        let request_line = head
            .get(..head_end)
            .unwrap_or_default()
            .split("\r\n")
            .next()
            .unwrap_or_default()
            .trim()
            .to_string();
        RateTestCaptured {
            request_line,
            body: String::from_utf8_lossy(&body_bytes).to_string(),
        }
    }

    fn rate_test_capture(stream: &mut TcpStream) -> RateTestCaptured {
        rate_test_capture_with_timeout(stream, std::time::Duration::from_secs(2))
    }

    fn rate_test_settings(rate: i64) -> String {
        format!(r#"{{"network":{{"global_rate_limit":"{rate} B/s"}}}}"#)
    }

    fn rate_test_ack(rate: i64) -> String {
        let status = if rate == 0 {
            "global_rate_unlimited"
        } else {
            "global_rate_limited"
        };
        format!(r#"{{"status":"{status}","rate":"{rate}"}}"#)
    }

    fn rate_test_spawn_scripted(
        responses: Vec<(&'static str, String)>,
    ) -> (String, thread::JoinHandle<Vec<RateTestCaptured>>) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(responses.len());
            for (status_line, body) in responses {
                let mut stream = rate_test_accept(&listener);
                captured.push(rate_test_capture(&mut stream));
                if status_line == "DROP" {
                    // Close without a response to model a network failure after
                    // the authenticated request was accepted.
                    continue;
                }
                rate_test_write_response(&mut stream, status_line, &body);
            }
            captured
        });
        (format!("http://{addr}"), server)
    }

    /// Keep the listener alive for a bounded window and capture anything that
    /// arrives after the scripted requests. This proves "no subsequent HTTP
    /// POST" instead of merely observing that a finite scripted response list
    /// was exhausted. The window is bounded overall: the deadline is checked
    /// before every accept and after every captured stream, and each stream's
    /// read timeout is capped to the remaining window so a slow peer cannot
    /// stretch the observation past the deadline.
    fn rate_test_watch_bounded(
        listener: &TcpListener,
        captured: &mut Vec<RateTestCaptured>,
        window: std::time::Duration,
    ) {
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let deadline = std::time::Instant::now() + window;
        loop {
            if std::time::Instant::now() >= deadline {
                break;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    stream.set_nonblocking(false).expect("blocking stream");
                    captured.push(rate_test_capture_with_timeout(&mut stream, remaining));
                    rate_test_write_response(&mut stream, "500 Internal Server Error", "{}");
                    if std::time::Instant::now() >= deadline {
                        break;
                    }
                }
                Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if std::time::Instant::now() >= deadline {
                        break;
                    }
                    let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                    thread::sleep(std::cmp::min(
                        std::time::Duration::from_millis(10),
                        remaining,
                    ));
                }
                Err(_) => break,
            }
        }
    }

    fn rate_test_spawn_scripted_watching(
        responses: Vec<(&'static str, String)>,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (watch_tx, watch_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(responses.len() + 1);
            for (status_line, body) in responses {
                let mut stream = rate_test_accept(&listener);
                captured.push(rate_test_capture(&mut stream));
                if status_line == "DROP" {
                    continue;
                }
                rate_test_write_response(&mut stream, status_line, &body);
            }
            // Start the bounded no-extra-POST window only after the test signals
            // that the operation under observation (discard/decision) finished.
            // The wait itself is bounded so a missing signal cannot hang the suite.
            let _ = watch_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_watch_bounded(
                &listener,
                &mut captured,
                std::time::Duration::from_millis(300),
            );
            captured
        });
        (format!("http://{addr}"), server, watch_tx)
    }

    async fn install_rate_test_managed(
        manager: &ConnectionManager,
        base: &str,
        pid: u32,
    ) -> (Arc<SurgeClient>, u64) {
        let client = Arc::new(
            SurgeClient::connect(base, "test-token")
                .await
                .expect("loopback managed client"),
        );
        let epoch = manager.install_test_managed(Arc::clone(&client), pid);
        (client, epoch)
    }

    fn rate_test_spawn_gated_post(
        status_line: &'static str,
        body: String,
        readback: String,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(3);
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            let mut second = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut second));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut second, status_line, &body);

            if status_line == "200 OK" {
                let mut third = rate_test_accept(&listener);
                captured.push(rate_test_capture(&mut third));
                rate_test_write_response(&mut third, "200 OK", &readback);
            }

            // Watch briefly for any request that must have been fenced off.
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(300);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        captured.push(rate_test_capture(&mut stream));
                        rate_test_write_response(&mut stream, "500 Internal Server Error", "{}");
                    }
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            break;
                        }
                        thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
            captured
        });
        (format!("http://{addr}"), server, started_rx, release_tx)
    }

    fn rate_test_spawn_two_writes(
        first_rate: i64,
        second_rate: i64,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(5);
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            let mut post1 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut post1));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut post1, "200 OK", &rate_test_ack(first_rate));

            let mut read1 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut read1));
            rate_test_write_response(&mut read1, "200 OK", &rate_test_settings(first_rate));

            let mut post2 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut post2));
            rate_test_write_response(&mut post2, "200 OK", &rate_test_ack(second_rate));

            let mut read2 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut read2));
            rate_test_write_response(&mut read2, "200 OK", &rate_test_settings(second_rate));
            captured
        });
        (format!("http://{addr}"), server, started_rx, release_tx)
    }

    /// Serve two same-origin managed clients, gate the first write, and watch
    /// briefly for a queued write that must never be sent to the replacement.
    fn rate_test_spawn_same_origin_replacement(
        first_rate: i64,
        queued_rate: i64,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(5);
            for _ in 0..2 {
                let mut connect = rate_test_accept(&listener);
                captured.push(rate_test_capture(&mut connect));
                rate_test_write_response(&mut connect, "200 OK", RATE_TEST_LIST);
            }

            let mut post1 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut post1));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut post1, "200 OK", &rate_test_ack(first_rate));

            let mut read1 = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut read1));
            rate_test_write_response(&mut read1, "200 OK", &rate_test_settings(first_rate));

            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(300);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        captured.push(rate_test_capture(&mut stream));
                        let is_post = captured
                            .last()
                            .is_some_and(|request| request.request_line.starts_with("POST "));
                        if is_post {
                            rate_test_write_response(
                                &mut stream,
                                "200 OK",
                                &rate_test_ack(queued_rate),
                            );
                        } else {
                            rate_test_write_response(
                                &mut stream,
                                "200 OK",
                                &rate_test_settings(queued_rate),
                            );
                        }
                    }
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            break;
                        }
                        thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
            captured
        });
        (format!("http://{addr}"), server, started_rx, release_tx)
    }

    fn rate_test_path(captured: &RateTestCaptured) -> &str {
        captured
            .request_line
            .split_whitespace()
            .nth(1)
            .unwrap_or_default()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn managed_rate_writes_are_serialized_in_first_acquired_order() {
        let first_rate = 1_000_000;
        let second_rate = 2_000_000;
        let (base, server, started, release) = rate_test_spawn_two_writes(first_rate, second_rate);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let first_manager = Arc::clone(&manager);
        let first =
            tokio::spawn(async move { first_manager.set_global_rate_limit(first_rate).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("first POST must reach the gated server");

        let second_manager = Arc::clone(&manager);
        let second =
            tokio::spawn(async move { second_manager.set_global_rate_limit(second_rate).await });
        let _ = release.send(());

        assert_eq!(first.await.expect("first set task"), Ok(first_rate));
        assert_eq!(second.await.expect("second set task"), Ok(second_rate));
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 5);
        assert_eq!(
            rate_test_path(&captured[1]),
            format!("/rate-limit/global?rate={first_rate}")
        );
        assert!(captured[2].request_line.starts_with("GET /settings "));
        assert_eq!(
            rate_test_path(&captured[3]),
            format!("/rate-limit/global?rate={second_rate}")
        );
        assert!(captured[4].request_line.starts_with("GET /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queued_rate_writer_cannot_retarget_same_origin_replacement_daemon() {
        const FIRST_RATE: i64 = 7_000_000;
        const QUEUED_RATE: i64 = 8_000_000;
        let (base, server, started, release) =
            rate_test_spawn_same_origin_replacement(FIRST_RATE, QUEUED_RATE);
        let manager = Arc::new(ConnectionManager::default());
        let (_client_a, _epoch) = install_rate_test_managed(&manager, &base, 8101).await;
        let replacement = Arc::new(
            SurgeClient::connect(&base, "test-token-b")
                .await
                .expect("same-origin replacement client"),
        );

        let first_manager = Arc::clone(&manager);
        let first =
            tokio::spawn(async move { first_manager.set_global_rate_limit(FIRST_RATE).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("first POST must reach the gated server");

        // This caller snapshots the original daemon while the first write
        // holds the writer gate, then remains queued.
        let second_manager = Arc::clone(&manager);
        let queued =
            tokio::spawn(async move { second_manager.set_global_rate_limit(QUEUED_RATE).await });
        let queued_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let active = manager.lifecycle.lock().active;
            if active >= 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < queued_deadline,
                "queued caller must snapshot and register before replacement"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Replace the active managed daemon at the same origin while the
        // queued caller is still waiting for the gate.
        manager.disconnect();
        manager.install_test_managed(Arc::clone(&replacement), 8102);
        let _ = release.send(());

        assert_eq!(
            first.await.expect("first set task"),
            Err(BridgeError::Superseded),
            "the old operation must not surface after replacement"
        );
        assert_eq!(
            queued.await.expect("queued set task"),
            Err(BridgeError::Superseded),
            "a queued caller must not mutate the replacement daemon"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            4,
            "the queued writer must not send any request to the replacement"
        );
        assert_eq!(
            rate_test_path(&captured[2]),
            format!("/rate-limit/global?rate={FIRST_RATE}")
        );
        assert!(captured[3].request_line.starts_with("GET /settings "));
        let queued_query = format!("rate={QUEUED_RATE}");
        assert!(
            captured
                .iter()
                .all(|request| !rate_test_path(request).contains(&queued_query)),
            "the queued rate must never reach the daemon"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ambiguous_managed_write_poisons_writer_across_same_daemon_reconnect() {
        const RATE: i64 = 3_000_000;
        let sentinel = "ambiguous-managed-write-sentinel";
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "500 Internal Server Error",
                format!(r#"{{"error":"{sentinel}"}}"#),
            ),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (client, epoch) = install_rate_test_managed(&manager, &base, 9001).await;

        let err = manager
            .set_global_rate_limit(RATE)
            .await
            .expect_err("ambiguous write must fail closed");
        assert_eq!(err, BridgeError::RateUnconfirmed);
        assert!(manager.rate_writer.poisoned.load(Ordering::SeqCst));

        manager.disconnect();
        let replacement_epoch = manager.install_test_managed(Arc::clone(&client), 9001);
        assert_ne!(replacement_epoch, epoch, "reconnect must change the epoch");
        assert_eq!(
            manager.set_global_rate_limit(0).await,
            Err(BridgeError::RateUnconfirmed),
            "poison must survive a same-daemon reconnect"
        );
        assert!(manager.rate_writer.poisoned.load(Ordering::SeqCst));

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "poisoned writer must not send another request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_managed_write_is_superseded_after_epoch_change() {
        const RATE: i64 = 4_000_000;
        let (base, server, started, release) =
            rate_test_spawn_gated_post("200 OK", rate_test_ack(RATE), rate_test_settings(RATE));
        let manager = Arc::new(ConnectionManager::default());
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 7001).await;

        let set_manager = Arc::clone(&manager);
        let set = tokio::spawn(async move { set_manager.set_global_rate_limit(RATE).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("POST must reach the gated server");

        manager.disconnect();
        manager.install_test_managed(Arc::clone(&client), 7001);
        let _ = release.send(());

        assert_eq!(
            set.await.expect("set task"),
            Err(BridgeError::Superseded),
            "an old confirmed write must not surface after reconnect"
        );
        assert!(
            !manager.rate_writer.poisoned.load(Ordering::SeqCst),
            "a definitive old success must not poison the writer"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        assert_eq!(
            rate_test_path(&captured[1]),
            format!("/rate-limit/global?rate={RATE}")
        );
        assert!(captured[2].request_line.starts_with("GET /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_ambiguous_write_still_reports_rate_unconfirmed() {
        const RATE: i64 = 4_100_000;
        let (base, server, started, release) = rate_test_spawn_gated_post(
            "500 Internal Server Error",
            "{}".to_string(),
            String::new(),
        );
        let manager = Arc::new(ConnectionManager::default());
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 7002).await;

        let set_manager = Arc::clone(&manager);
        let set = tokio::spawn(async move { set_manager.set_global_rate_limit(RATE).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("POST must reach the gated server");

        manager.disconnect();
        manager.install_test_managed(Arc::clone(&client), 7002);
        let _ = release.send(());

        assert_eq!(
            set.await.expect("set task"),
            Err(BridgeError::RateUnconfirmed),
            "a stale ambiguous write poisons globally and must stay visible"
        );
        assert!(
            manager.rate_writer.poisoned.load(Ordering::SeqCst),
            "an ambiguous old response must poison the writer"
        );
        assert_eq!(
            manager.set_global_rate_limit(0).await,
            Err(BridgeError::RateUnconfirmed),
            "poison must block any write to the replacement"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "poisoned writer must not send another request to the replacement"
        );
        assert_eq!(
            rate_test_path(&captured[1]),
            format!("/rate-limit/global?rate={RATE}")
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_caller_cannot_release_gate_or_bypass_poison() {
        const RATE: i64 = 5_000_000;
        let (base, server, started, release) = rate_test_spawn_gated_post(
            "500 Internal Server Error",
            "{}".to_string(),
            String::new(),
        );
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 6001).await;

        let first_manager = Arc::clone(&manager);
        let first = tokio::spawn(async move { first_manager.set_global_rate_limit(RATE).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("POST must reach the gated server");
        first.abort();
        let _ = first.await;
        let _ = release.send(());

        // The background task still owns the gate and finishes the ambiguous
        // write before this second mutation can start.
        assert_eq!(
            manager.set_global_rate_limit(0).await,
            Err(BridgeError::RateUnconfirmed),
            "cancelling the caller must not bypass the poison"
        );
        assert!(manager.rate_writer.poisoned.load(Ordering::SeqCst));
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "the next mutation must be refused before any request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_waits_for_cancelled_rate_post_and_fences_queued_write() {
        const RATE: i64 = 9_000_000;
        const QUEUED_RATE: i64 = 9_500_000;
        let (base, server, started, release) =
            rate_test_spawn_gated_post("200 OK", rate_test_ack(RATE), rate_test_settings(RATE));
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 6101).await;

        let first_manager = Arc::clone(&manager);
        let first = tokio::spawn(async move { first_manager.set_global_rate_limit(RATE).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("POST must reach the gated server");

        let queued_manager = Arc::clone(&manager);
        let queued =
            tokio::spawn(async move { queued_manager.set_global_rate_limit(QUEUED_RATE).await });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let active = manager.lifecycle.lock().active;
            if active >= 2 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "queued caller must register its lifecycle operation"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }

        // Cancel the first caller, but its detached task still owns the gate,
        // lifecycle ticket, and in-flight POST.
        first.abort();
        let _ = first.await;

        let shutdown_manager = Arc::clone(&manager);
        let (drain_tx, drain_rx) = mpsc::channel();
        let shutdown = thread::spawn(move || {
            let drained = shutdown_manager.shutdown_managed();
            let _ = drain_tx.send(drained);
        });
        let shutdown_deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        loop {
            if manager.lifecycle.is_shutting_down() {
                break;
            }
            assert!(
                std::time::Instant::now() < shutdown_deadline,
                "app shutdown did not start in time"
            );
            assert!(
                drain_rx.try_recv().is_err(),
                "app shutdown must wait for the detached rate POST"
            );
            thread::sleep(std::time::Duration::from_millis(10));
        }
        assert!(
            drain_rx.try_recv().is_err(),
            "app shutdown must wait for the detached rate POST"
        );

        let _ = release.send(());
        assert_eq!(
            queued.await.expect("queued set task"),
            Err(BridgeError::Superseded),
            "shutdown must fence the queued write before dispatch"
        );
        let drained = drain_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .expect("shutdown must drain after the detached POST finishes");
        assert!(drained, "registered rate work must drain on shutdown");
        shutdown.join().expect("shutdown thread");
        assert_eq!(
            manager.set_global_rate_limit(0).await,
            Err(BridgeError::Superseded),
            "writes must be rejected after the shutdown fence"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "no queued request may be sent after the shutdown fence"
        );
        assert_eq!(
            rate_test_path(&captured[1]),
            format!("/rate-limit/global?rate={RATE}")
        );
        assert!(captured[2].request_line.starts_with("GET /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readback_failure_poisons_managed_writer() {
        const RATE: i64 = 6_000_000;
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", rate_test_ack(RATE)),
            ("500 Internal Server Error", "{}".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5001).await;

        assert_eq!(
            manager.set_global_rate_limit(RATE).await,
            Err(BridgeError::RateUnconfirmed)
        );
        assert!(manager.rate_writer.poisoned.load(Ordering::SeqCst));
        assert_eq!(
            manager.set_global_rate_limit(0).await,
            Err(BridgeError::RateUnconfirmed)
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3, "poison must block a fourth request");
    }

    // -----------------------------------------------------------------------
    // Open-containing-folder command: id-only lookup, fresh list, validation
    // and final ownership fence against a loopback managed target.
    // -----------------------------------------------------------------------

    #[cfg(target_os = "linux")]
    struct RecordingLocationLauncher {
        calls: Mutex<Vec<PathBuf>>,
        result: Result<(), LocationError>,
    }

    #[cfg(target_os = "linux")]
    impl RecordingLocationLauncher {
        fn new() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Ok(()),
            }
        }

        fn failing() -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                result: Err(LocationError::LaunchFailed),
            }
        }

        fn calls(&self) -> Vec<PathBuf> {
            self.calls.lock().expect("launcher calls lock").clone()
        }
    }

    #[cfg(target_os = "linux")]
    impl LocationLauncher for RecordingLocationLauncher {
        fn launch_directory(&self, directory: &Path) -> Result<LocationLaunch, LocationError> {
            self.calls
                .lock()
                .expect("launcher calls lock")
                .push(directory.to_path_buf());
            match self.result {
                Ok(()) => Ok(LocationLaunch::test_result(Ok(()))),
                Err(error) => Err(error),
            }
        }
    }

    #[cfg(target_os = "linux")]
    struct GatedLocationLauncher {
        calls: Mutex<Vec<PathBuf>>,
        entered: Mutex<mpsc::Sender<()>>,
        release: Mutex<mpsc::Receiver<()>>,
    }

    #[cfg(target_os = "linux")]
    impl GatedLocationLauncher {
        fn calls(&self) -> Vec<PathBuf> {
            self.calls.lock().expect("gated calls lock").clone()
        }
    }

    #[cfg(target_os = "linux")]
    impl LocationLauncher for GatedLocationLauncher {
        fn launch_directory(&self, directory: &Path) -> Result<LocationLaunch, LocationError> {
            self.calls
                .lock()
                .expect("gated calls lock")
                .push(directory.to_path_buf());
            let _ = self.entered.lock().expect("gated entered lock").send(());
            let _ = self
                .release
                .lock()
                .expect("gated release lock")
                .recv_timeout(std::time::Duration::from_secs(30));
            Ok(LocationLaunch::test_result(Ok(())))
        }
    }

    #[cfg(target_os = "linux")]
    fn open_location_test_item(
        id: &str,
        destination: Option<&str>,
        status: &str,
        moving: bool,
        file_missing: bool,
    ) -> serde_json::Value {
        let mut item = serde_json::json!({
            "id": id,
            "url": "https://dl.example.test/file.bin",
            "filename": "file.bin",
            "total_size": 9,
            "downloaded": 9,
            "progress": 100.0,
            "speed": 0.0,
            "status": status,
            "eta": 0,
            "moving": moving,
            "file_missing": file_missing,
        });
        if let Some(destination) = destination {
            item["dest_path"] = serde_json::Value::String(destination.to_string());
        }
        item
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn hash_coordinator_persists_app_default_and_intents() {
        let root = fresh_dir("hash-coordinator");
        let coordinator = HashCoordinator::default();
        coordinator.ensure_loaded(&root).expect("load state");
        assert!(!coordinator.default_enabled().expect("default"));
        assert!(coordinator.set_default_enabled(true).expect("set default"));

        let intents = [
            HashIntent {
                id: "d-1".into(),
                enabled: true,
            },
            HashIntent {
                id: "d-1".into(),
                enabled: false,
            },
        ];
        coordinator
            .record_intents(&intents)
            .expect("record intents");
        assert!(coordinator.candidates("conn-a").is_empty());
        let visible = coordinator.visible(Some("conn-a"));
        assert_eq!(visible.len(), 1);
        assert_eq!(visible[0].state, "disabled");

        drop(coordinator);
        let reloaded = HashCoordinator::default();
        reloaded.ensure_loaded(&root).expect("reload state");
        assert!(reloaded.default_enabled().expect("persisted default"));
        assert_eq!(reloaded.visible(Some("conn-a"))[0].state, "disabled");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    fn persistence_fault(
        dir: &Path,
        pause: Option<&str>,
        fail: Option<&str>,
    ) -> crate::hash_persistence::FaultConfig {
        crate::hash_persistence::FaultConfig {
            pause: pause.map(str::to_owned),
            fail: fail.map(str::to_owned),
            cleanup: None,
            dir: Some(dir.to_path_buf()),
        }
    }

    #[cfg(target_os = "linux")]
    fn wait_for_path(path: &Path, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        while Instant::now() < deadline {
            if path.exists() {
                return true;
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        path.exists()
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn before_rename_failures_are_definitive_and_leave_the_domain_usable() {
        let root = fresh_dir("hash-before-rename");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(&root, None, Some("write"))));
        coordinator.ensure_loaded(&root).expect("load state");

        for point in ["write", "file_sync", "rename"] {
            coordinator
                .domain()
                .expect("owner")
                .set_fault(Some(persistence_fault(&root, None, Some(point))))
                .expect("arm fault");
            assert_eq!(
                coordinator.set_default_enabled(true),
                Err(BridgeError::State),
                "failure before rename is definitive ({point})"
            );
            assert!(!state_path.exists(), "nothing may be published ({point})");
            assert!(
                coordinator.persistence_confirmed(),
                "a before-rename failure must not quarantine ({point})"
            );
            assert!(!coordinator.default_enabled().expect("default still known"));
        }
        coordinator
            .domain()
            .expect("owner")
            .set_fault(None)
            .expect("clear fault");
        assert!(coordinator
            .set_default_enabled(true)
            .expect("retry succeeds"));
        drop(coordinator);
        let reloaded = HashCoordinator::default();
        reloaded.ensure_loaded(&root).expect("reload");
        assert!(reloaded.default_enabled().expect("persisted"));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn directory_sync_failure_is_published_but_reported_unconfirmed() {
        let root = fresh_dir("hash-dir-sync");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(&root, None, Some("dir_sync"))));
        coordinator.ensure_loaded(&root).expect("load state");

        assert_eq!(
            coordinator.set_default_enabled(true),
            Err(BridgeError::HashUnconfirmed)
        );
        assert!(!coordinator.persistence_confirmed());
        assert_eq!(
            coordinator.set_default_enabled(false),
            Err(BridgeError::HashUnconfirmed),
            "a quarantined owner is never replaced by a new writer"
        );
        let bytes = std::fs::read(&state_path).expect("published file");
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("valid json");
        assert_eq!(json["defaultEnabled"], true, "the rename really published");
        drop(coordinator);

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "a new owner must not confirm a publication whose directory sync failed"
        );
        assert!(root.join("automatic-hash.pending").exists());
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn crash_after_rename_leaves_publication_unconfirmed_for_the_next_owner() {
        let root = fresh_dir("hash-crash-rename");
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(
            &root,
            None,
            Some("crash_after_rename"),
        )));
        coordinator.ensure_loaded(&root).expect("load state");
        assert_eq!(
            coordinator.set_default_enabled(true),
            Err(BridgeError::HashUnconfirmed)
        );
        assert!(!coordinator.persistence_confirmed());
        drop(coordinator);

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "a crash after rename must not be silently confirmed by a successor"
        );
        assert!(root.join("automatic-hash.pending").exists());
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_hash_reads_fail_unconfirmed_on_a_pending_marker_while_the_queue_continues() {
        let root = fresh_dir("hash-command-pending");
        let marker = root.join(crate::hash_persistence::HASH_PENDING_FILE);
        std::fs::write(
            &marker,
            b"SURGUI-HASH-MARKER-2 pending 1 0000000000000000000000000000000000000000000000000000000000000000\n",
        )
        .expect("write real pending marker");
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
        ]);

        let manager = ConnectionManager::default();
        assert_eq!(
            manager.hashes.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "a real pending marker must not be silently confirmed"
        );
        assert_eq!(
            manager.hashes.initialization_failure(),
            Some(BridgeError::HashUnconfirmed),
            "the initialization failure must be recorded for later readers"
        );
        install_rate_test_managed(&manager, &base, 4242).await;

        // The download queue is independent of automatic-hash persistence.
        let queue = manager
            .refresh()
            .await
            .expect("managed queue must continue with unresolved hash state");
        assert_eq!(queue.len(), 1);

        assert_eq!(
            manager
                .get_download_hashes_checked()
                .await
                .expect_err("get must not return an empty success"),
            BridgeError::HashUnconfirmed,
            "get must not turn unresolved persistence into an empty success"
        );
        assert_eq!(
            manager
                .refresh_download_hashes_checked()
                .await
                .expect_err("refresh must not return an empty success"),
            BridgeError::HashUnconfirmed,
            "refresh must not turn unresolved persistence into an empty success"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "only connect and the queue refresh may reach the daemon"
        );

        // A recorded terminal failure is observable without reopening the same
        // unresolved directory on every read.
        std::fs::remove_file(&marker).expect("remove marker");
        assert_eq!(
            manager.hashes.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "the recorded failure must remain observable without a new attempt"
        );

        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_hash_reads_return_normal_empty_success_when_confirmed() {
        let root = fresh_dir("hash-command-empty");
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", "[]".to_string()),
            ("200 OK", "[]".to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        install_rate_test_managed(&manager, &base, 4242).await;

        assert!(
            manager
                .get_download_hashes_fenced(|| Ok(()))
                .await
                .expect("confirmed empty get")
                .is_empty(),
            "confirmed persistence with no records is a real empty success"
        );
        assert!(
            manager
                .refresh_download_hashes_fenced(|| Ok(()))
                .await
                .expect("confirmed empty refresh")
                .is_empty(),
            "confirmed persistence with no records is a real empty success"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "connect, get, and refresh must each contact the daemon exactly once"
        );
        for request in &captured {
            assert_eq!(
                rate_test_path(request),
                "/list",
                "every hash read must use the authenticated queue probe"
            );
        }
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_hash_reads_fail_closed_when_the_daemon_list_fails() {
        for (status, expected) in [
            ("500 Internal Server Error", BridgeError::InvalidResponse),
            ("DROP", BridgeError::Network),
        ] {
            let root = fresh_dir("hash-command-daemon-failure");
            let file = root.join("failed.bin");
            std::fs::write(&file, b"abc").expect("write fixture");
            let (base, server) = rate_test_spawn_scripted(vec![
                ("200 OK", RATE_TEST_LIST.to_string()),
                (status, "{}".to_string()),
                (status, "{}".to_string()),
            ]);
            let manager = ConnectionManager::default();
            manager
                .hashes
                .ensure_loaded(&root)
                .expect("load confirmed hash state");
            install_rate_test_managed(&manager, &base, 4242).await;
            seed_completed_hash(&manager, &root, "h-failed-read", 42, &file);
            // The refresh fixture triggers the worker, but this test is about
            // the synchronous command body. Stop the worker before it can race
            // the scripted responses.
            manager.lifecycle.begin_shutdown();

            assert_eq!(
                manager.get_download_hashes_fenced(|| Ok(())).await.err(),
                Some(expected),
                "get must surface the daemon verification failure"
            );
            assert_eq!(
                manager.refresh_download_hashes_checked().await.err(),
                Some(expected),
                "refresh must surface the daemon verification failure"
            );
            let stored = manager.download_hashes();
            let row = hash_row(&stored, "h-failed-read");
            assert_eq!(
                row.state, "complete",
                "a failed verification must not mutate the persisted digest"
            );
            assert!(
                row.md5.is_some(),
                "the withheld digest must remain persisted for a later retry"
            );

            let captured = server.join().expect("server thread panicked");
            assert_eq!(
                captured.len(),
                3,
                "connect, get, and refresh must each contact the daemon exactly once"
            );
            for request in &captured {
                assert_eq!(
                    rate_test_path(request),
                    "/list",
                    "a failed read must still be an authenticated queue probe"
                );
            }
            manager.hashes.cancel_current();
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn managed_hash_reads_recover_after_a_daemon_list_failure() {
        let root = fresh_dir("hash-command-daemon-recovery");
        let file = root.join("recovered.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let recovery_list = serde_json::json!([hash_test_item(
            "h-recovery",
            &destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("500 Internal Server Error", "{}".to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-recovery", 42, &file);
        manager.lifecycle.begin_shutdown();
        assert_eq!(
            manager.get_download_hashes_fenced(|| Ok(())).await.err(),
            Some(BridgeError::InvalidResponse)
        );
        server.join().expect("server thread panicked");

        // A later, successful authoritative read on the same owned persistence
        // serves the same digest without requiring a new hash computation.
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", recovery_list),
        ]);
        install_rate_test_managed(&manager, &base, 4343).await;
        let rows = manager
            .get_download_hashes_fenced(|| Ok(()))
            .await
            .expect("normal recovery succeeds");
        let row = hash_row(&rows, "h-recovery");
        assert_eq!(row.state, "complete");
        assert_eq!(row.md5.as_deref(), Some("900150983cd24fb0d6963f7d28e17f72"));
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "recovery is one connect probe and one authoritative /list"
        );
        for request in &captured {
            assert_eq!(rate_test_path(request), "/list");
        }
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn manual_and_offline_hash_reads_keep_a_positive_empty_result() {
        let root = fresh_dir("hash-command-manual-offline");
        let file = root.join("manual.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        seed_completed_hash(&manager, &root, "h-manual", 42, &file);
        manager
            .connect(&base, "manual-token")
            .await
            .expect("manual connection");
        assert!(
            manager
                .get_download_hashes_checked()
                .await
                .expect("manual reads stay positive")
                .is_empty(),
            "manual connections never surface managed digests"
        );
        assert!(
            manager
                .refresh_download_hashes_checked()
                .await
                .expect("manual refresh stays positive")
                .is_empty(),
            "manual refresh never surfaces managed digests"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            1,
            "only the manual connect may use the daemon"
        );
        manager.disconnect();
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);

        // Offline/disconnected readers keep the same positive empty result and
        // never probe a daemon they do not own.
        let root = fresh_dir("hash-command-offline");
        let offline = ConnectionManager::default();
        offline
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        assert!(offline
            .get_download_hashes_checked()
            .await
            .expect("offline reads stay positive")
            .is_empty());
        assert!(offline
            .refresh_download_hashes_checked()
            .await
            .expect("offline refresh stays positive")
            .is_empty());
        offline.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn daemon_list_failure_after_a_lifecycle_transition_is_superseded() {
        let root = fresh_dir("hash-command-daemon-superseded");
        let file = root.join("superseded.bin");
        std::fs::write(&file, b"abc").expect("write fixture");

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::new();
            let mut connect = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut connect));
            rate_test_write_response(&mut connect, "200 OK", RATE_TEST_LIST);

            let mut list = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut list));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut list, "500 Internal Server Error", "{}");
            captured
        });
        let base = format!("http://{addr}");

        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        manager.lifecycle.begin_shutdown();

        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification started its /list request");
        manager.install_test_managed(Arc::clone(&client), 4343);
        release_tx
            .send(())
            .expect("release the stale failure response");

        assert_eq!(
            read.await.expect("read task").err(),
            Some(BridgeError::Superseded),
            "a failure from a replaced lifecycle must not surface as its error"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2, "connect and the superseded /list only");
        for request in &captured {
            assert_eq!(rate_test_path(request), "/list");
        }
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn manual_connections_keep_empty_hash_rows_with_unresolved_persistence() {
        let root = fresh_dir("hash-command-manual");
        std::fs::write(
            root.join(crate::hash_persistence::HASH_PENDING_FILE),
            b"SURGUI-HASH-MARKER-2 pending 1 0000000000000000000000000000000000000000000000000000000000000000\n",
        )
        .expect("write real pending marker");
        let (endpoint, captured, server) = manual_plain_listener(b"[]", b"200 OK");

        let manager = ConnectionManager::default();
        assert_eq!(
            manager.hashes.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed)
        );
        manager
            .connect(&endpoint, "manual-token")
            .await
            .expect("manual connect must succeed independently");

        assert!(manager
            .get_download_hashes_checked()
            .await
            .expect("manual get keeps existing behavior")
            .is_empty());
        assert!(manager
            .refresh_download_hashes_checked()
            .await
            .expect("manual refresh keeps existing behavior")
            .is_empty());
        assert_eq!(
            manager.hashes.initialization_failure(),
            Some(BridgeError::HashUnconfirmed),
            "manual behavior must not erase the recorded managed failure"
        );

        let request = captured
            .recv_timeout(Duration::from_secs(5))
            .expect("captured manual request");
        server.join().expect("manual server thread");
        let text = String::from_utf8_lossy(&request);
        assert!(text.starts_with("GET /list HTTP/1.1"));

        manager.disconnect();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn foreign_state_change_is_detected_without_overwriting_it() {
        let root = fresh_dir("hash-external-change");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        let coordinator = HashCoordinator::default();
        coordinator.ensure_loaded(&root).expect("load state");
        let foreign = br#"{"version":2,"defaultEnabled":true,"records":[]}"#;
        std::fs::write(&state_path, foreign).expect("foreign write");

        assert_eq!(
            coordinator.set_default_enabled(false),
            Err(BridgeError::HashUnconfirmed)
        );
        assert_eq!(
            std::fs::read(&state_path).expect("foreign state preserved"),
            foreign
        );
        assert!(!coordinator.persistence_confirmed());
        drop(coordinator);
        let reloaded = HashCoordinator::default();
        reloaded.ensure_loaded(&root).expect("load foreign state");
        assert!(reloaded.default_enabled().expect("foreign value retained"));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn malformed_state_and_namespace_are_never_regenerated() {
        let root = fresh_dir("hash-malformed-state");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        std::fs::write(&state_path, b"{not json").expect("malformed state");
        let coordinator = HashCoordinator::default();
        assert_eq!(coordinator.ensure_loaded(&root), Err(BridgeError::State));
        assert_eq!(
            std::fs::read(&state_path).expect("state preserved"),
            b"{not json"
        );
        drop(coordinator);
        remove_all_best_effort(&root);

        let root = fresh_dir("hash-malformed-namespace");
        let namespace_path = root.join(crate::hash_state::HASH_NAMESPACE_FILE);
        std::fs::write(&namespace_path, b"bad-namespace").expect("malformed namespace");
        let coordinator = HashCoordinator::default();
        assert_eq!(coordinator.ensure_loaded(&root), Err(BridgeError::State));
        assert_eq!(
            std::fs::read(&namespace_path).expect("namespace preserved"),
            b"bad-namespace"
        );
        assert!(!root.join(AUTOMATIC_HASH_FILE).exists());
        drop(coordinator);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn second_owner_instance_fails_closed_until_the_first_really_dies() {
        let root = fresh_dir("hash-second-instance");
        let first = ConnectionManager::default();
        first.hashes.ensure_loaded(&root).expect("first owner");
        assert!(first.hashes.set_default_enabled(true).expect("write"));

        let second = ConnectionManager::default();
        assert_eq!(
            second.hashes.ensure_loaded(&root),
            Err(BridgeError::State),
            "a live owner makes the directory busy"
        );
        assert_eq!(
            second.hashes.set_default_enabled(false),
            Err(BridgeError::State),
            "the busy instance must not write or reset state"
        );

        first.shutdown_managed();
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            match second.hashes.ensure_loaded(&root) {
                Ok(()) => break,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(20))
                }
                Err(error) => panic!("successor never acquired the released lock: {error:?}"),
            }
        }
        assert!(
            second.hashes.default_enabled().expect("successor default"),
            "the successor validates the winner's published state"
        );
        drop(second);
        drop(first);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn concurrent_first_run_has_a_single_exclusive_namespace_winner() {
        let root = fresh_dir("hash-namespace-race");
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let mut workers = Vec::new();
        for _ in 0..2 {
            let root = root.clone();
            let barrier = Arc::clone(&barrier);
            workers.push(std::thread::spawn(move || {
                let manager = ConnectionManager::default();
                barrier.wait();
                let result = manager.hashes.ensure_loaded(&root);
                let namespace = manager.hashes.namespace();
                (manager, result, namespace)
            }));
        }
        let outcomes: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().expect("instance"))
            .collect();
        let ready: Vec<_> = outcomes
            .iter()
            .filter(|(_, result, _)| result.is_ok())
            .collect();
        assert_eq!(ready.len(), 1, "exactly one first-run owner wins");
        let winner_namespace = ready[0].2.clone().expect("winner namespace");
        assert!(outcomes
            .iter()
            .filter(|(_, result, _)| result.is_err())
            .all(|(_, _, namespace)| namespace.is_none()));
        // Drop both managers; the loser never created or replaced metadata.
        drop(outcomes);
        let reader = ConnectionManager::default();
        reader.hashes.ensure_loaded(&root).expect("successor loads");
        assert_eq!(
            reader.hashes.namespace().as_deref(),
            Some(winner_namespace.as_str())
        );
        drop(reader);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn load_and_namespace_barriers_are_deterministic() {
        for point in ["load", "namespace"] {
            let root = fresh_dir("hash-barrier");
            let manager = Arc::new(ConnectionManager::default());
            manager
                .hashes
                .set_persistence_fault(Some(persistence_fault(&root, Some(point), None)));
            let load = {
                let manager = Arc::clone(&manager);
                let root = root.clone();
                std::thread::spawn(move || manager.hashes.ensure_loaded(&root))
            };
            assert!(
                wait_for_path(
                    &root.join(format!("entered-{point}")),
                    Duration::from_secs(5)
                ),
                "helper must reach the {point} barrier"
            );
            std::fs::write(root.join(format!("release-{point}")), b"go").expect("release");
            assert_eq!(load.join().expect("load thread"), Ok(()));
            manager.hashes.begin_shutdown();
            drop(manager);
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn in_flight_publish_cannot_block_shutdown_or_surface_as_current() {
        let root = fresh_dir("hash-in-flight-publish");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                Some("rename_in_progress"),
                None,
            )))
            .expect("arm rename barrier");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let write = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result = manager.hashes.set_default_enabled(true);
                let _ = done_tx.send(result);
            })
        };
        assert!(
            wait_for_path(
                &root.join("entered-rename_in_progress"),
                Duration::from_secs(5)
            ),
            "the rename must be genuinely in progress"
        );
        let started = Instant::now();
        let drained = manager.shutdown_managed();
        let elapsed = started.elapsed();
        assert!(drained, "shutdown must complete within its bound");
        assert!(
            elapsed < Duration::from_secs(4),
            "shutdown waited on the in-flight filesystem operation: {elapsed:?}"
        );
        let result = done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("the commit thread must observe cancellation");
        assert!(
            matches!(
                result,
                Err(BridgeError::Superseded) | Err(BridgeError::HashUnconfirmed)
            ),
            "the old lifecycle must not report success: {result:?}"
        );
        assert!(!manager.hashes.persistence_confirmed());
        assert_eq!(
            manager.hashes.default_enabled(),
            Err(BridgeError::HashUnconfirmed),
            "the published-but-unconfirmed value must not surface from stale memory"
        );
        write.join().expect("write thread");
        let _ = std::fs::write(root.join("release-rename_in_progress"), b"go");
        drop(manager);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn ambiguous_rename_timeout_quarantines_and_discards_late_completion() {
        let root = fresh_dir("hash-rename-timeout");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                Some("rename_in_progress"),
                None,
            )))
            .expect("arm rename barrier");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let write = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result = manager.hashes.set_default_enabled(true);
                let _ = done_tx.send(result);
            })
        };
        assert!(wait_for_path(
            &root.join("entered-rename_in_progress"),
            Duration::from_secs(5)
        ));
        let result = done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("commit must time out and quarantine");
        assert!(
            matches!(
                result,
                Err(BridgeError::HashUnconfirmed) | Err(BridgeError::Superseded)
            ),
            "an unresolved rename is not a success: {result:?}"
        );
        assert!(!manager.hashes.persistence_confirmed());
        assert_eq!(
            manager.hashes.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "no replacement writer starts while the old operation is unresolved"
        );
        assert_eq!(
            manager.hashes.default_enabled(),
            Err(BridgeError::HashUnconfirmed)
        );
        // A late helper completion cannot be observed after the domain was
        // quarantined; the release file only exists to stop test threads.
        let _ = std::fs::write(root.join("release-rename_in_progress"), b"go");
        write.join().expect("write thread");
        drop(manager);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rename_errors_are_ambiguous_and_pending_marker_survives_restart() {
        for fault in ["rename_error", "rename_after_effect"] {
            let root = fresh_dir("hash-rename-ambiguous");
            let state_path = root.join(AUTOMATIC_HASH_FILE);
            let coordinator = HashCoordinator::default();
            coordinator.set_persistence_fault(Some(persistence_fault(&root, None, Some(fault))));
            coordinator.ensure_loaded(&root).expect("load state");
            assert_eq!(
                coordinator.set_default_enabled(true),
                Err(BridgeError::HashUnconfirmed),
                "a rename syscall error is ambiguous ({fault})"
            );
            assert!(
                !coordinator.persistence_confirmed(),
                "an ambiguous rename must quarantine, not report rollback ({fault})"
            );
            if fault == "rename_after_effect" {
                let bytes = std::fs::read(&state_path).expect("published file");
                let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
                assert_eq!(json["defaultEnabled"], true, "the rename really published");
            }
            drop(coordinator);

            // The pending marker is durable before the rename. A new owner must
            // not silently confirm either outcome after the process exits.
            let reloaded = HashCoordinator::default();
            assert_eq!(
                reloaded.ensure_loaded(&root),
                Err(BridgeError::HashUnconfirmed),
                "restart must not lose the unresolved publication ({fault})"
            );
            assert!(root.join("automatic-hash.pending").exists());
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_migration_or_invalid_marker_fails_closed_on_the_next_owner() {
        let root = fresh_dir("hash-migration-pending");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        std::fs::write(
            &state_path,
            br#"{ "version": 2, "defaultEnabled": true, "records": [] }"#,
        )
        .expect("legacy spacing needs normalization");
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(&root, None, Some("dir_sync"))));
        assert_eq!(
            coordinator.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "an ambiguous initialization publication must not become generic State"
        );
        drop(coordinator);
        assert!(root.join("automatic-hash.pending").exists());

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "a failed migration publication is still unresolved"
        );

        let invalid = fresh_dir("hash-invalid-pending");
        std::fs::write(
            invalid.join("automatic-hash.pending"),
            b"not a pending marker",
        )
        .expect("invalid marker");
        let invalid_owner = HashCoordinator::default();
        assert_eq!(
            invalid_owner.ensure_loaded(&invalid),
            Err(BridgeError::HashUnconfirmed),
            "an invalid marker is never treated as confirmation"
        );
        assert_eq!(
            std::fs::read(invalid.join("automatic-hash.pending")).expect("marker preserved"),
            b"not a pending marker"
        );
        remove_all_best_effort(&root);
        remove_all_best_effort(&invalid);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn initialization_definite_pre_rename_failure_stays_distinct_from_ambiguity() {
        let root = fresh_dir("hash-init-definite");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        std::fs::write(
            &state_path,
            br#"{ "version": 2, "defaultEnabled": true, "records": [] }"#,
        )
        .expect("legacy spacing needs normalization");
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(&root, None, Some("write"))));
        assert_eq!(
            coordinator.ensure_loaded(&root),
            Err(BridgeError::State),
            "a definite failure before rename is not an ambiguous publication"
        );
        assert!(!root.join("automatic-hash.pending").exists());
        assert!(
            std::fs::read(&state_path)
                .expect("previous state remains")
                .windows(b"\"version\": 2".len())
                .any(|window| window == b"\"version\": 2"),
            "the pre-existing state must not be rewritten"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn initialization_helper_exit_after_publication_maps_to_unconfirmed() {
        let root = fresh_dir("hash-init-crash");
        std::fs::write(
            root.join(AUTOMATIC_HASH_FILE),
            br#"{ "version": 2, "defaultEnabled": true, "records": [] }"#,
        )
        .expect("legacy spacing needs normalization");
        let coordinator = HashCoordinator::default();
        coordinator.set_persistence_fault(Some(persistence_fault(
            &root,
            None,
            Some("crash_after_rename"),
        )));
        assert_eq!(
            coordinator.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "a helper that exits after the rename is ambiguous, not generic State"
        );
        assert!(root
            .join(crate::hash_persistence::HASH_PENDING_FILE)
            .exists());
        drop(coordinator);

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "the successor must still fail closed on the pending marker"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refresh_fences_a_stale_manual_snapshot_before_managed_failure() {
        use std::sync::Barrier;

        let manager = Arc::new(ConnectionManager::default());
        {
            let mut state = manager.state.lock().unwrap();
            state.active = ActiveConnection::Manual;
            state.epoch = 11;
        }
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let switcher = {
            let manager = Arc::clone(&manager);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            std::thread::spawn(move || {
                entered.wait();
                {
                    let mut state = manager.state.lock().unwrap();
                    state.active = ActiveConnection::Managed;
                    state.epoch = state.epoch.wrapping_add(1);
                }
                release.wait();
            })
        };
        let ensure = {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            move || {
                entered.wait();
                release.wait();
                Err(BridgeError::HashUnconfirmed)
            }
        };

        let result = manager.refresh_download_hashes_fenced(ensure).await;
        switcher.join().expect("switcher thread");
        assert!(
            matches!(result, Err(BridgeError::HashUnconfirmed)),
            "a stale manual snapshot must not turn a managed failure into empty success: {result:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refresh_success_is_fenced_against_a_concurrent_mode_change() {
        use std::sync::Barrier;

        let manager = Arc::new(ConnectionManager::default());
        {
            let mut state = manager.state.lock().unwrap();
            state.active = ActiveConnection::Manual;
            state.epoch = 12;
        }
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let switcher = {
            let manager = Arc::clone(&manager);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            std::thread::spawn(move || {
                entered.wait();
                {
                    let mut state = manager.state.lock().unwrap();
                    state.active = ActiveConnection::Managed;
                    state.epoch = state.epoch.wrapping_add(1);
                }
                release.wait();
            })
        };
        let ensure = {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            move || {
                entered.wait();
                release.wait();
                Ok(())
            }
        };

        let result = manager.refresh_download_hashes_fenced(ensure).await;
        switcher.join().expect("switcher thread");
        assert!(
            matches!(result, Err(BridgeError::Superseded)),
            "rows initialized for the old mode must not be returned after a transition: {result:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_fences_a_managed_initialization_failure_across_a_transition() {
        use std::sync::Barrier;

        for (next_mode, label) in [
            (ActiveConnection::Manual, "managed/manual"),
            (ActiveConnection::Managed, "managed/reconnect"),
        ] {
            let manager = Arc::new(ConnectionManager::default());
            {
                let mut state = manager.state.lock().unwrap();
                state.active = ActiveConnection::Managed;
                state.epoch = 21;
            }
            let entered = Arc::new(Barrier::new(2));
            let release = Arc::new(Barrier::new(2));
            let switcher = {
                let manager = Arc::clone(&manager);
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                std::thread::spawn(move || {
                    entered.wait();
                    {
                        let mut state = manager.state.lock().unwrap();
                        state.active = next_mode;
                        state.epoch = state.epoch.wrapping_add(1);
                    }
                    release.wait();
                })
            };
            let ensure = {
                let entered = Arc::clone(&entered);
                let release = Arc::clone(&release);
                move || {
                    entered.wait();
                    release.wait();
                    Err(BridgeError::HashUnconfirmed)
                }
            };

            let result = manager.get_download_hashes_fenced(ensure).await;
            switcher.join().expect("switcher thread");
            assert!(
                matches!(result, Err(BridgeError::Superseded)),
                "a {label} transition during managed initialization must supersede its stale error: {result:?}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_success_is_fenced_when_the_mode_changes_during_ensure() {
        use std::sync::Barrier;

        let manager = Arc::new(ConnectionManager::default());
        {
            let mut state = manager.state.lock().unwrap();
            state.active = ActiveConnection::Managed;
            state.epoch = 22;
        }
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let switcher = {
            let manager = Arc::clone(&manager);
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            std::thread::spawn(move || {
                entered.wait();
                {
                    let mut state = manager.state.lock().unwrap();
                    state.active = ActiveConnection::Manual;
                    state.epoch = state.epoch.wrapping_add(1);
                }
                release.wait();
            })
        };
        let ensure = {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            move || {
                entered.wait();
                release.wait();
                Ok(())
            }
        };

        let result = manager.get_download_hashes_fenced(ensure).await;
        switcher.join().expect("switcher thread");
        assert!(
            matches!(result, Err(BridgeError::Superseded)),
            "a transition during ensure must not return the old lifecycle's rows: {result:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn get_manual_connections_skip_managed_initialization() {
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().unwrap();
            state.active = ActiveConnection::Manual;
            state.epoch = 23;
        }

        let rows = manager
            .get_download_hashes_fenced(|| panic!("manual get must not initialize managed state"))
            .await
            .expect("manual get keeps its empty-row behavior");
        assert!(rows.is_empty());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn refresh_is_fenced_after_the_verified_snapshot_awaits() {
        let root = fresh_dir("hash-refresh-post-await");
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let refresh = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.refresh_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification reached the publication barrier");

        // Change the connection while the verified snapshot is paused after
        // its filesystem/network awaits. The production refresh path must not
        // return the old connection's now-stale empty snapshot.
        {
            let mut state = manager.state.lock().expect("state lock");
            state.active = ActiveConnection::Manual;
            state.epoch = state.epoch.wrapping_add(1);
        }
        release_tx.send(()).expect("release publication");
        let result = refresh.await.expect("refresh task");
        manager.verified_pause.clear();
        server.join().expect("server thread panicked");

        assert!(
            matches!(result, Err(BridgeError::Superseded)),
            "a transition after the snapshot await must not surface a stale empty success: {result:?}"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn get_is_fenced_after_the_verified_snapshot_awaits() {
        let root = fresh_dir("hash-get-post-await");
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", "[]".to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load confirmed hash state");
        install_rate_test_managed(&manager, &base, 4242).await;

        // A get that is not overtaken by a transition still returns the
        // verified snapshot as a normal success.
        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let get = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("valid get reached the publication barrier");
        release_tx.send(()).expect("release valid publication");
        let result = get.await.expect("valid get task");
        manager.verified_pause.clear();
        assert!(
            matches!(result, Ok(ref rows) if rows.is_empty()),
            "a current verified snapshot must remain a normal empty success: {result:?}"
        );

        // Change the connection while a second get is paused after its
        // filesystem/network awaits. The production get path must not return
        // the old connection's now-stale empty snapshot.
        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let get = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("stale get reached the publication barrier");
        {
            let mut state = manager.state.lock().expect("state lock");
            state.active = ActiveConnection::Manual;
            state.epoch = state.epoch.wrapping_add(1);
        }
        release_tx.send(()).expect("release stale publication");
        let result = get.await.expect("stale get task");
        manager.verified_pause.clear();
        server.join().expect("server thread panicked");

        assert!(
            matches!(result, Err(BridgeError::Superseded)),
            "a transition after the snapshot await must not surface a stale empty get: {result:?}"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn shutdown_during_load_or_namespace_never_installs_an_owner() {
        for point in ["load", "namespace"] {
            let root = fresh_dir("hash-shutdown-init");
            let manager = Arc::new(ConnectionManager::default());
            manager
                .hashes
                .set_persistence_fault(Some(persistence_fault(&root, Some(point), None)));
            let load = {
                let manager = Arc::clone(&manager);
                let root = root.clone();
                std::thread::spawn(move || manager.hashes.ensure_loaded(&root))
            };
            assert!(
                wait_for_path(
                    &root.join(format!("entered-{point}")),
                    Duration::from_secs(5)
                ),
                "helper must reach the {point} barrier"
            );
            manager.hashes.begin_shutdown();
            std::fs::write(root.join(format!("release-{point}")), b"go").expect("release");
            let result = load.join().expect("load thread");
            assert!(
                result.is_err(),
                "shutdown during {point} must reject initialization: {result:?}"
            );
            assert!(
                manager.hashes.domain().is_none(),
                "no owner may be installed after shutdown ({point})"
            );
            assert!(!manager.hashes.persistence_confirmed());
            assert!(
                manager.hashes.ensure_loaded(&root).is_err(),
                "shutdown must prevent launching a replacement owner ({point})"
            );
            assert!(manager.hashes.domain().is_none());
            drop(manager);
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn timed_out_prelock_open_is_one_attempt_per_directory_and_process() {
        use std::time::Instant;

        let root = fresh_dir("hash-open-timeout");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .set_persistence_fault(Some(persistence_fault(&root, Some("load"), None)));
        let first = {
            let manager = Arc::clone(&manager);
            let root = root.clone();
            std::thread::spawn(move || manager.hashes.ensure_loaded(&root))
        };
        assert!(
            wait_for_path(&root.join("entered-load"), Duration::from_secs(5)),
            "helper must hang before acquiring the lock"
        );
        assert!(
            first.join().expect("first open thread").is_err(),
            "the timed-out open must fail closed"
        );
        let attempts = |root: &Path| {
            std::fs::read_dir(root)
                .expect("attempt dir")
                .flatten()
                .filter(|entry| {
                    let name = entry.file_name();
                    let name = name.to_string_lossy();
                    name.starts_with("entered-load-")
                })
                .count()
        };
        assert_eq!(attempts(&root), 1, "exactly one helper attempt was made");

        let started = Instant::now();
        let second = {
            let manager = Arc::clone(&manager);
            let root = root.clone();
            std::thread::spawn(move || manager.hashes.ensure_loaded(&root))
        };
        std::thread::sleep(Duration::from_millis(750));
        let finished = second.is_finished();
        if !finished {
            // Red path: release the unintended replacement helper so the test
            // can report the failure without leaving a paused process behind.
            let _ = std::fs::write(root.join("release-load"), b"go");
        }
        let result = second.join().expect("second open thread");
        assert!(
            finished,
            "a retry after an unresolved pre-lock attempt must not spawn another helper: {:?}",
            started.elapsed()
        );
        assert!(result.is_err());
        assert_eq!(
            attempts(&root),
            1,
            "no replacement helper may be spawned for the unresolved directory"
        );
        drop(manager);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn marker_prepublication_failure_rolls_back_and_keeps_the_domain_usable() {
        let root = fresh_dir("hash-marker-rollback");
        let coordinator = HashCoordinator::default();
        coordinator.ensure_loaded(&root).expect("load state");
        assert!(coordinator
            .set_default_enabled(true)
            .expect("initial write"));
        coordinator
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                None,
                Some("marker_pending_dir_sync"),
            )))
            .expect("arm marker fault");

        assert_eq!(
            coordinator.set_default_enabled(false),
            Err(BridgeError::State),
            "a marker failure before rename is a definitive pre-publication failure"
        );
        assert!(
            !root.join("automatic-hash.pending").exists(),
            "the failed pending marker must be rolled back when cleanup succeeds"
        );
        assert!(coordinator.persistence_confirmed());
        assert!(
            coordinator
                .default_enabled()
                .expect("old state remains known"),
            "the healthy previous state is not stranded"
        );

        coordinator
            .domain()
            .expect("owner")
            .set_fault(None)
            .expect("clear fault");
        assert!(!coordinator.set_default_enabled(false).expect("retry"));
        drop(coordinator);
        let reloaded = HashCoordinator::default();
        reloaded.ensure_loaded(&root).expect("reload healthy state");
        assert!(!reloaded.default_enabled().expect("persisted retry"));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn failed_marker_cleanup_reports_unresolved_instead_of_claiming_rollback() {
        let root = fresh_dir("hash-marker-cleanup-failed");
        let coordinator = HashCoordinator::default();
        coordinator.ensure_loaded(&root).expect("load state");
        assert!(coordinator
            .set_default_enabled(true)
            .expect("initial write"));
        let mut fault = persistence_fault(&root, None, Some("marker_pending_dir_sync"));
        fault.cleanup = Some("marker_cleanup".into());
        coordinator
            .domain()
            .expect("owner")
            .set_fault(Some(fault))
            .expect("arm marker and cleanup fault");

        assert_eq!(
            coordinator.set_default_enabled(false),
            Err(BridgeError::HashUnconfirmed),
            "a marker whose cleanup also failed is unresolved, not rolled back"
        );
        assert!(root.join("automatic-hash.pending").exists());
        assert!(!coordinator.persistence_confirmed());
        drop(coordinator);

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "the next owner must fail closed on the unresolved marker"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn acked_marker_cleanup_failures_remain_durable_known_across_restart() {
        for point in ["marker_unlink", "marker_unlink_sync"] {
            let root = fresh_dir("hash-marker-cleanup");
            let coordinator = HashCoordinator::default();
            coordinator.ensure_loaded(&root).expect("load state");
            coordinator
                .domain()
                .expect("owner")
                .set_fault(Some(persistence_fault(&root, None, Some(point))))
                .expect("arm cleanup fault");

            assert!(
                coordinator
                    .set_default_enabled(true)
                    .expect("authorized write"),
                "an already-acked durable write is confirmed even if cleanup fails ({point})"
            );
            if point == "marker_unlink" {
                let marker = std::fs::read_to_string(root.join("automatic-hash.pending"))
                    .expect("acked marker retained");
                assert!(
                    marker.contains("acked"),
                    "the retained marker records durable authorization ({point})"
                );
            }
            coordinator
                .domain()
                .expect("owner")
                .set_fault(None)
                .expect("clear fault");
            drop(coordinator);

            let reloaded = HashCoordinator::default();
            reloaded
                .ensure_loaded(&root)
                .expect("a durably acked state is accepted, not unconfirmed");
            assert!(reloaded.default_enabled().expect("persisted default"));
            assert!(
                !root.join("automatic-hash.pending").exists(),
                "recovery cleans up the acked marker ({point})"
            );
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn lost_ack_reply_is_reported_unconfirmed_but_the_authorized_state_is_durable() {
        let root = fresh_dir("hash-lost-ack");
        let coordinator = Arc::new(HashCoordinator::default());
        coordinator.ensure_loaded(&root).expect("load state");
        coordinator
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                Some("marker_acked_ready"),
                None,
            )))
            .expect("arm ack barrier");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let write = {
            let coordinator = Arc::clone(&coordinator);
            std::thread::spawn(move || {
                let result = coordinator.set_default_enabled(true);
                let _ = done_tx.send(result);
            })
        };
        assert!(
            wait_for_path(
                &root.join("entered-marker_acked_ready"),
                Duration::from_secs(5)
            ),
            "the helper must pause after the durable ack and before its reply"
        );
        let result = done_rx
            .recv_timeout(Duration::from_secs(6))
            .expect("the lost reply must time out");
        assert_eq!(
            result,
            Err(BridgeError::HashUnconfirmed),
            "a lost reply is not reported as success"
        );
        assert!(!coordinator.persistence_confirmed());
        let _ = std::fs::write(root.join("release-marker_acked_ready"), b"go");
        write.join().expect("write thread");
        drop(coordinator);

        let reloaded = HashCoordinator::default();
        reloaded
            .ensure_loaded(&root)
            .expect("the durably authorized state may be visible after a lost reply");
        assert!(
            reloaded.default_enabled().expect("authorized default"),
            "this is not an exactly-once or reply-derived outcome promise"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_lifecycle_commit_never_becomes_acked_and_fails_closed_after_restart() {
        let root = fresh_dir("hash-stale-epoch-restart");
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let ticket = {
            let state = manager.state.lock().unwrap();
            manager
                .hash_write_ticket_locked(&state)
                .expect("managed hash ticket")
        };
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                Some("marker_durable_ready"),
                None,
            )))
            .expect("arm durable barrier");
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let write = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result =
                    mutate_hash_at_ticket(&manager.state, &manager.hashes, &ticket, |slot| {
                        if !slot.loaded {
                            return Err(BridgeError::State);
                        }
                        slot.store
                            .record_intents(&[HashIntent {
                                id: "stale-epoch".to_owned(),
                                enabled: true,
                            }])
                            .map_err(|_| BridgeError::State)
                    });
                let _ = done_tx.send(result);
            })
        };
        assert!(
            wait_for_path(
                &root.join("entered-marker_durable_ready"),
                Duration::from_secs(5)
            ),
            "the state must be durable but not yet acknowledged"
        );
        manager.install_test_managed(Arc::clone(&client), 4343);
        let _ = std::fs::write(root.join("release-marker_durable_ready"), b"go");
        let result = done_rx
            .recv_timeout(Duration::from_secs(6))
            .expect("stale write must finish");
        assert!(
            matches!(
                result,
                Err(BridgeError::Superseded) | Err(BridgeError::HashUnconfirmed)
            ),
            "the stale lifecycle must not publish authority: {result:?}"
        );
        write.join().expect("write thread");
        let captured = server.join().expect("server thread");
        assert_eq!(captured.len(), 1);
        assert!(root.join("automatic-hash.pending").exists());
        drop(manager);

        let reloaded = HashCoordinator::default();
        assert_eq!(
            reloaded.ensure_loaded(&root),
            Err(BridgeError::HashUnconfirmed),
            "an unacknowledged stale publication must fail closed after restart"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn migration_is_normalized_by_the_isolated_owner() {
        let root = fresh_dir("hash-owner-migration");
        let state_path = root.join(AUTOMATIC_HASH_FILE);
        let md5 = "900150983cd24fb0d6963f7d28e17f72";
        let sha256 = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad";
        let fingerprint = crate::hash_state::queue_fingerprint("old-1", 1, "https://example.test");
        let legacy = format!(
            r#"{{"version":2,"defaultEnabled":true,"records":[{{"id":"old-1","enabled":true,"status":"complete","generation":4,"namespace":"00112233445566778899aabbccddeeff","addedAt":1,"fingerprint":"{fingerprint}","fileSize":3,"mtimeSec":1,"mtimeNsec":2,"fileDev":10,"fileIno":20,"md5":"{md5}","sha256":"{sha256}","resultVersion":2}}]}}"#
        );
        std::fs::write(&state_path, legacy.as_bytes()).expect("legacy state");
        let manager = ConnectionManager::default();
        manager.hashes.ensure_loaded(&root).expect("migrate load");
        assert!(
            manager.hashes.default_enabled().expect("default preserved"),
            "the v2 app default survives migration"
        );
        assert!(
            manager
                .hashes
                .candidates("00112233445566778899aabbccddeeff")
                .is_empty(),
            "legacy completed results are not served as current"
        );
        drop(manager);
        let bytes = std::fs::read(&state_path).expect("normalized state");
        let json: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        assert_eq!(json["records"][0]["status"], "stale");
        assert_eq!(json["records"][0]["generation"], 5);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[allow(clippy::too_many_arguments)]
    fn hash_test_item(
        id: &str,
        destination: &str,
        status: &str,
        phase: Option<&str>,
        processing: bool,
        processed: bool,
        added_at: i64,
        total: i64,
        downloaded: i64,
    ) -> serde_json::Value {
        let mut item = serde_json::json!({
            "id": id,
            "url": "https://dl.example.test/private-url",
            "filename": "abc.bin",
            "total_size": total,
            "downloaded": downloaded,
            "progress": 100.0,
            "speed": 0.0,
            "status": status,
            "eta": 0,
            "processing": processing,
            "processed": processed,
            "added_at": added_at,
            "dest_path": destination,
        });
        if let Some(phase) = phase {
            item["phase"] = serde_json::Value::String(phase.to_owned());
        }
        item
    }

    #[cfg(target_os = "linux")]
    fn hash_test_fingerprint(id: &str, added_at: i64) -> String {
        crate::hash_state::queue_fingerprint(id, added_at, "https://dl.example.test/private-url")
    }

    #[cfg(target_os = "linux")]
    const HASH_TEST_NO_HOOK: &str = r#"{"categories":{"category_enabled":false,"categories":[]}}"#;

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_hashes_completed_download_with_known_digests() {
        let root = fresh_dir("hash-known");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        let result = automatic_hash::hash_one(
            &client,
            "h-1",
            42,
            &hash_test_fingerprint("h-1", 42),
            &cancel,
            || true,
        )
        .await
        .expect("hash one");
        match result {
            automatic_hash::HashOneOutcome::Completed(completed) => {
                assert_eq!(completed.added_at, 42);
                assert_eq!(completed.md5, "900150983cd24fb0d6963f7d28e17f72");
                assert_eq!(
                    completed.sha256,
                    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
                );
                assert_eq!(completed.size, 3);
            }
            other => panic!("expected completed hashes, got {other:?}"),
        }
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 5);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn automatic_hash_worker_completes_persisted_intent_in_background() {
        let root = fresh_dir("hash-worker");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let manager = ConnectionManager::default();
        crate::hash_persistence::clear_persist_diagnostic();
        manager.hashes.ensure_loaded(&root).unwrap_or_else(|error| {
            panic!(
                "load hash state failed: {error:?}; diagnostic={:?}",
                crate::hash_persistence::last_persist_diagnostic()
            )
        });
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let _ = client;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-1".into(),
                    enabled: true,
                }],
                &[(
                    "h-1".into(),
                    crate::hash_state::HashProvenance {
                        namespace,
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-1", 42),
                    },
                )],
            )
            .expect("record intent");
        manager.trigger_hashing();

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let rows = manager.download_hashes();
            if let Some(row) = rows.iter().find(|row| row.id == "h-1") {
                if row.state == "complete" {
                    assert_eq!(row.md5.as_deref(), Some("900150983cd24fb0d6963f7d28e17f72"));
                    assert_eq!(
                        row.sha256.as_deref(),
                        Some("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
                    );
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "hash worker did not publish in time"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 6);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn restart_pending_intent_resumes_once_on_the_same_owned_queue() {
        let root = fresh_dir("hash-restart-pending");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();

        // First app run saves a pending intent, then exits before hashing.
        let first = HashCoordinator::default();
        first.ensure_loaded(&root).expect("load state");
        let namespace = first.namespace().expect("queue namespace");
        first
            .record_intents_with(
                &[HashIntent {
                    id: "h-1".into(),
                    enabled: true,
                }],
                &[(
                    "h-1".into(),
                    crate::hash_state::HashProvenance {
                        namespace: namespace.clone(),
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-1", 42),
                    },
                )],
            )
            .expect("record pending intent");
        drop(first);

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("reload hash state");
        assert_eq!(
            manager.hashes.namespace().as_deref(),
            Some(namespace.as_str()),
            "the same app-private queue must keep its namespace across restart"
        );
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5151).await;
        manager.trigger_hashing();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let rows = manager.download_hashes();
            if rows
                .iter()
                .any(|row| row.id == "h-1" && row.state == "complete")
            {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the saved pending intent did not resume after restart"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            6,
            "restart must hash the pending item exactly once"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn completed_result_is_retained_after_restart_only_after_queue_checks() {
        let root = fresh_dir("hash-restart-complete");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let first = ConnectionManager::default();
        first.hashes.ensure_loaded(&root).expect("load state");
        let (_client, _epoch) = install_rate_test_managed(&first, &base, 6161).await;
        let namespace = first.hashes.namespace().expect("queue namespace");
        first
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-1".into(),
                    enabled: true,
                }],
                &[(
                    "h-1".into(),
                    crate::hash_state::HashProvenance {
                        namespace,
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-1", 42),
                    },
                )],
            )
            .expect("record intent");
        first.trigger_hashing();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while first
            .download_hashes()
            .iter()
            .find(|row| row.id == "h-1")
            .is_none_or(|row| row.state != "complete")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "fixture did not complete hashing"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        first.hashes.cancel_current();
        server.join().expect("server thread panicked");
        drop(first);

        // Restart: a fresh manager/connection/pid sees the completed result
        // only after the same authoritative queue record is revalidated.
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let second = ConnectionManager::default();
        second.hashes.ensure_loaded(&root).expect("reload state");
        let (_client, _epoch) = install_rate_test_managed(&second, &base, 7171).await;
        let rows = second
            .verified_download_hashes()
            .await
            .expect("verified restart rows");
        let row = rows.iter().find(|row| row.id == "h-1").expect("row");
        assert_eq!(row.state, "complete", "matching queue retains the result");
        assert!(row.md5.is_some());
        server.join().expect("server thread panicked");
        drop(second);

        // Restart again with a replaced/removed queue: the saved digest must
        // fail closed as stale before it is served.
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let third = ConnectionManager::default();
        third.hashes.ensure_loaded(&root).expect("reload state");
        let (_client, _epoch) = install_rate_test_managed(&third, &base, 8181).await;
        let rows = third
            .verified_download_hashes()
            .await
            .expect("verified restart rows");
        let row = rows.iter().find(|row| row.id == "h-1").expect("row");
        assert_eq!(row.state, "stale");
        assert!(row.md5.is_none());
        assert!(row.sha256.is_none());
        server.join().expect("server thread panicked");
        third.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_cancelled_before_read_does_not_contact_daemon() {
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(true));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Cancelled
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 1, "cancelled work must not fetch /list");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_blocks_completed_finalizing_and_hook_running() {
        let list = serde_json::json!([hash_test_item(
            "h-1",
            "/tmp/does-not-matter.bin",
            "completed",
            Some("finalizing"),
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Pending
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "finalizing must not open or hash the file"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_waits_for_configured_hook_completion() {
        let list = serde_json::json!([hash_test_item(
            "h-1",
            "/tmp/does-not-matter.bin",
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let hook = serde_json::json!({
            "categories": {
                "category_enabled": true,
                "categories": [{
                    "name": "All",
                    "pattern": ".*",
                    "path": "/tmp",
                    "post_download_command": "true"
                }]
            }
        })
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
            ("200 OK", hook),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Pending
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_treats_duplicate_and_missing_ids_safely() {
        let duplicate = serde_json::json!([
            hash_test_item("h-1", "/tmp/a", "completed", None, false, false, 42, 3, 3),
            hash_test_item("h-1", "/tmp/a", "completed", None, false, false, 42, 3, 3)
        ])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", duplicate),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Unavailable
        );
        server.join().expect("server thread panicked");

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4243).await;
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Stale
        );
        server.join().expect("server thread panicked");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_does_not_publish_after_generation_change() {
        let root = fresh_dir("hash-generation");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let first = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let second = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            43,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", first),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", second),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Stale
        );
        server.join().expect("server thread panicked");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn automatic_hash_worker_processes_every_pending_candidate() {
        let root = fresh_dir("hash-multiple-pending");
        let first_file = root.join("first.bin");
        let second_file = root.join("second.bin");
        std::fs::write(&first_file, b"abc").expect("write first fixture");
        std::fs::write(&second_file, b"abc").expect("write second fixture");
        let list = serde_json::json!([
            hash_test_item(
                "h-1",
                &first_file.to_string_lossy(),
                "completed",
                None,
                false,
                false,
                42,
                3,
                3
            ),
            hash_test_item(
                "h-2",
                &second_file.to_string_lossy(),
                "completed",
                None,
                false,
                false,
                43,
                3,
                3
            )
        ])
        .to_string();
        let no_hook = HASH_TEST_NO_HOOK.to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", no_hook.clone()),
            ("200 OK", list.clone()),
            ("200 OK", no_hook.clone()),
            ("200 OK", list.clone()),
            ("200 OK", no_hook.clone()),
            ("200 OK", list.clone()),
            ("200 OK", no_hook),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        let provenance = |id: &str, added_at| {
            (
                id.to_owned(),
                crate::hash_state::HashProvenance {
                    namespace: namespace.clone(),
                    added_at,
                    fingerprint: hash_test_fingerprint(id, added_at),
                },
            )
        };
        manager
            .hashes
            .record_intents_with(
                &[
                    HashIntent {
                        id: "h-1".into(),
                        enabled: true,
                    },
                    HashIntent {
                        id: "h-2".into(),
                        enabled: true,
                    },
                ],
                &[provenance("h-1", 42), provenance("h-2", 43)],
            )
            .expect("record intents");
        manager.trigger_hashing();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let rows = manager.download_hashes();
            let done = ["h-1", "h-2"].iter().all(|id| {
                rows.iter()
                    .any(|row| row.id == *id && row.state == "complete")
            });
            if done {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "the single worker must finish every pending candidate"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 10);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hash_worker_only_reconciles_the_cohort_captured_before_list() {
        let root = fresh_dir("hash-cohort-worker");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let old_list = serde_json::json!([hash_test_item(
            "h-old",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (third_tx, third_rx) = mpsc::channel();
        let (release_third_tx, release_third_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::new();
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            let mut second = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut second));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut second, "200 OK", &old_list);

            let mut third = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut third));
            let _ = third_tx.send(());
            let _ = release_third_rx.recv_timeout(std::time::Duration::from_secs(5));
            drop(third);
            captured
        });
        let base = format!("http://{addr}");

        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        let provenance = |id: &str, added_at| {
            (
                id.to_owned(),
                crate::hash_state::HashProvenance {
                    namespace: namespace.clone(),
                    added_at,
                    fingerprint: hash_test_fingerprint(id, added_at),
                },
            )
        };
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-old".into(),
                    enabled: true,
                }],
                &[provenance("h-old", 42)],
            )
            .expect("record existing intent");
        manager.trigger_hashing();

        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("worker started its /list request");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-new".into(),
                    enabled: true,
                }],
                &[provenance("h-new", 43)],
            )
            .expect("record a newer intent while /list is in flight");
        release_tx
            .send(())
            .expect("release the older /list snapshot");

        third_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("worker finished reconciling and started the next request");
        let new_state = manager
            .download_hashes()
            .into_iter()
            .find(|row| row.id == "h-new")
            .map(|row| row.state);
        manager.hashes.cancel_current();
        release_third_tx.send(()).expect("release the worker");
        server.join().expect("server thread panicked");

        assert_eq!(
            new_state.as_deref(),
            Some("pending"),
            "an intent added after the /list snapshot must not be invalidated by that snapshot"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn hash_worker_slot_is_single_and_restarts_with_a_fresh_token() {
        let coordinator = HashCoordinator::default();
        let first = coordinator.start_worker().expect("single worker starts");
        assert!(
            coordinator.start_worker().is_none(),
            "a concurrent trigger must coalesce instead of starting another worker"
        );
        coordinator.cancel_current();
        let second = coordinator
            .finish_worker(&first, true)
            .expect("dirty work must survive a cancelled worker");
        assert!(
            !second.load(Ordering::SeqCst),
            "the restarted worker must not inherit the cancelled token"
        );
        assert!(coordinator.start_worker().is_none());
        assert!(coordinator.take_dirty());
        assert!(coordinator.finish_worker(&second, true).is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_rejects_reused_id_with_different_provenance_before_hashing() {
        let list = serde_json::json!([hash_test_item(
            "h-1",
            "/no/such/file-must-not-be-opened.bin",
            "completed",
            None,
            false,
            false,
            99,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Stale,
            "a reused id with different provenance must never be hashed"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "no file or settings work after a mismatch"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_rechecks_hook_configuration_after_reading() {
        let root = fresh_dir("hash-hook-recheck");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let hook = serde_json::json!({
            "categories": {
                "category_enabled": true,
                "categories": [{
                    "name": "All",
                    "pattern": ".*",
                    "path": "/tmp",
                    "post_download_command": "true"
                }]
            }
        })
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", hook),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await
            .expect("hash one"),
            automatic_hash::HashOneOutcome::Pending,
            "a hook that became applicable must block publication"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 5);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn automatic_hash_fails_closed_when_the_post_hash_hook_config_is_malformed() {
        let root = fresh_dir("hash-hook-malformed");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", r#"{"categories":{}}"#.to_string()),
        ]);
        let (client, _epoch) =
            install_rate_test_managed(&ConnectionManager::default(), &base, 4242).await;
        let cancel = Arc::new(AtomicBool::new(false));
        assert_eq!(
            automatic_hash::hash_one(
                &client,
                "h-1",
                42,
                &hash_test_fingerprint("h-1", 42),
                &cancel,
                || true
            )
            .await,
            Err(automatic_hash::HashWorkError::Daemon),
            "malformed hook settings must not publish a digest"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 5);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_download_with_hash_binds_fast_completion_to_the_acknowledged_provenance() {
        let root = fresh_dir("hash-add-fast");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let item = hash_test_item(
            "fast-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3,
        );
        let status_object = item.to_string();
        let list = serde_json::json!([item]).to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"fast-1","filename":"abc.bin"}"#.to_string(),
            ),
            ("200 OK", status_object),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/abc.bin", true)
            .await
            .expect("add");
        assert_eq!(receipt.status, AddOutcome::Queued);
        assert_eq!(receipt.id.as_deref(), Some("fast-1"));
        assert_eq!(receipt.hash_recorded, Some(true));

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            let rows = manager.download_hashes();
            if let Some(row) = rows.iter().find(|row| row.id == "fast-1") {
                if row.state == "complete" {
                    assert_eq!(row.md5.as_deref(), Some("900150983cd24fb0d6963f7d28e17f72"));
                    break;
                }
            }
            assert!(
                std::time::Instant::now() < deadline,
                "fast completion was not bound to the acknowledged id"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 8);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    fn lifecycle_marker(manager: &ConnectionManager) -> (u64, u64) {
        let epoch = manager.state.lock().unwrap().epoch;
        (epoch, manager.hashes.fence())
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn disconnect_advances_epoch_and_fence_atomically() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("lifecycle-atomic-disconnect");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let before = lifecycle_marker(&manager);
        let (entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                manager.disconnect();
                let _ = done_tx.send(());
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("disconnect reached the lifecycle fence");
        assert_eq!(
            lifecycle_marker(&manager),
            before,
            "fence and epoch must not be published separately"
        );
        release_tx.send(()).expect("release disconnect");
        done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("disconnect completed");
        worker.join().expect("disconnect thread");
        let after = lifecycle_marker(&manager);
        assert_eq!(after.0, before.0.wrapping_add(1));
        assert_eq!(after.1, before.1.wrapping_add(1));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn shutdown_advances_epoch_and_fence_atomically() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("lifecycle-atomic-shutdown");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let before = lifecycle_marker(&manager);
        let (entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let drained = manager.shutdown_managed();
                let _ = done_tx.send(drained);
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown reached the lifecycle fence");
        assert_eq!(
            lifecycle_marker(&manager),
            before,
            "shutdown must not publish the fence before the epoch"
        );
        release_tx.send(()).expect("release shutdown");
        let drained = done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("shutdown completed");
        assert!(drained);
        worker.join().expect("shutdown thread");
        let after = lifecycle_marker(&manager);
        assert_eq!(after.0, before.0.wrapping_add(1));
        assert_eq!(after.1, before.1.wrapping_add(1));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn managed_start_advances_epoch_and_fence_atomically() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("lifecycle-atomic-managed");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let before = lifecycle_marker(&manager);
        let (entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let (done_tx, done_rx) = mpsc::channel();
        let worker = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let claim = manager.begin_managed_start();
                let _ = done_tx.send(claim.is_ok());
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("managed start reached the lifecycle fence");
        assert_eq!(
            lifecycle_marker(&manager),
            before,
            "managed start must not publish the fence before the epoch"
        );
        release_tx.send(()).expect("release managed start");
        assert!(done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("managed start completed"));
        worker.join().expect("managed start thread");
        let after = lifecycle_marker(&manager);
        assert_eq!(after.0, before.0.wrapping_add(1));
        assert_eq!(after.1, before.1.wrapping_add(1));
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn worker_start_and_respawn_wait_for_the_lifecycle_fence() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("hash-worker-lifecycle-gap");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let first = manager.hashes.start_worker().expect("start worker");
        assert!(
            manager.hashes.start_worker().is_none(),
            "second trigger marks pending work"
        );

        let (entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let (disconnect_tx, disconnect_rx) = mpsc::channel();
        let disconnect = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                manager.disconnect();
                let _ = disconnect_tx.send(());
            })
        };
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("disconnect paused after cancelling but before fencing");

        // In the gap between cancellation and the fence, neither a fresh
        // trigger nor a finishing worker may install an uncancelled worker
        // against the old lifecycle.
        let start_hashes = Arc::clone(&manager.hashes);
        let (start_tx, start_rx) = mpsc::channel();
        let starter = std::thread::spawn(move || {
            let started = start_hashes.start_worker().is_some();
            let _ = start_tx.send(started);
        });
        assert!(
            start_rx.recv_timeout(Duration::from_millis(250)).is_err(),
            "start_worker must wait for the lifecycle fence"
        );

        let finish_hashes = Arc::clone(&manager.hashes);
        let (finish_tx, finish_rx) = mpsc::channel();
        let finisher = std::thread::spawn(move || {
            let respawned = finish_hashes.finish_worker(&first, true).is_some();
            let _ = finish_tx.send(respawned);
        });
        assert!(
            finish_rx.recv_timeout(Duration::from_millis(250)).is_err(),
            "finish_worker must wait for the lifecycle fence before respawning"
        );

        release_tx.send(()).expect("release disconnect");
        disconnect_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("disconnect completed");
        start_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("start_worker completed after the fence");
        assert!(
            finish_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("finish_worker completed after the fence"),
            "pending dirty work must respawn with a fresh uncancelled token"
        );
        disconnect.join().expect("disconnect thread");
        starter.join().expect("starter thread");
        finisher.join().expect("finisher thread");
        manager.hashes.cancel_worker();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejected_managed_start_does_not_cancel_or_fence_live_work() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("managed-start-reject");
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let token = manager.hashes.start_worker().expect("start worker");
        {
            let mut state = manager.state.lock().unwrap();
            state.starting = true;
            state.start_generation = 7;
        }
        let before = lifecycle_marker(&manager);
        let (_entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let (done_tx, done_rx) = mpsc::channel();
        let begin = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let already_started = matches!(
                    manager.begin_managed_start(),
                    Err(ManagedError::AlreadyStarted)
                );
                let _ = done_tx.send(already_started);
            })
        };
        let result = done_rx.recv_timeout(Duration::from_millis(300));
        if result.is_err() {
            // Old behavior: the rejected start entered the fence pause first.
            let _ = release_tx.send(());
        }
        let already_started = result
            .or_else(|_| done_rx.recv_timeout(Duration::from_secs(5)).map_err(|_| ()))
            .expect("rejected managed start must return without waiting on the fence");
        begin.join().expect("begin thread");
        assert!(already_started);
        assert!(
            !token.load(Ordering::SeqCst),
            "a rejected start must not cancel the live worker"
        );
        assert_eq!(
            lifecycle_marker(&manager),
            before,
            "a rejected start must not advance the epoch or fence"
        );
        assert!(
            manager.state.lock().unwrap().starting,
            "a rejected start must not clear the existing claim"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn manual_connect_advances_epoch_and_fence_atomically() {
        use std::sync::Arc;
        use std::time::Duration;

        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = Arc::new(ConnectionManager::default());
        let before = lifecycle_marker(&manager);
        let (entered_rx, release_tx) = manager.lifecycle_fence_pause.arm();
        let connect = tokio::spawn({
            let manager = Arc::clone(&manager);
            let base = base.clone();
            async move { manager.connect(&base, "test-token").await }
        });
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("manual connect reached the lifecycle fence");
        assert_eq!(
            lifecycle_marker(&manager),
            before,
            "manual connect must not publish the fence before the epoch"
        );
        release_tx.send(()).expect("release manual connect");
        connect
            .await
            .expect("connect task")
            .expect("manual connect succeeds");
        server.join().expect("server thread");
        let after = lifecycle_marker(&manager);
        assert_eq!(after.0, before.0.wrapping_add(1));
        assert_eq!(after.1, before.1.wrapping_add(1));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn blocked_hash_persistence_does_not_block_shutdown_and_supersedes_the_write() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("hash-persist-shutdown");
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        install_rate_test_managed(&manager, &base, 4242).await;
        let ticket = {
            let state = manager.state.lock().unwrap();
            manager
                .hash_write_ticket_locked(&state)
                .expect("managed hash ticket")
        };
        let (write_entered_rx, write_release_tx) = manager.hashes.hash_commit_pause.arm();
        let (write_done_tx, write_done_rx) = mpsc::channel();
        let write = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result =
                    mutate_hash_at_ticket(&manager.state, &manager.hashes, &ticket, |slot| {
                        if !slot.loaded {
                            return Err(BridgeError::State);
                        }
                        slot.store
                            .record_intents(&[HashIntent {
                                id: "blocked-persist".to_owned(),
                                enabled: true,
                            }])
                            .map_err(|_| BridgeError::State)
                    });
                let _ = write_done_tx.send(matches!(result, Err(BridgeError::Superseded)));
            })
        };
        write_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("hash write staged and paused before publishing");

        let (shutdown_done_tx, shutdown_done_rx) = mpsc::channel();
        let shutdown = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let drained = manager.shutdown_managed();
                let _ = shutdown_done_tx.send(drained);
            })
        };
        let shutdown_result = shutdown_done_rx.recv_timeout(Duration::from_secs(2));

        write_release_tx
            .send(())
            .expect("release staged hash write");
        let superseded = write_done_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("hash write completed");
        write.join().expect("hash write thread");
        shutdown.join().expect("shutdown thread");
        assert!(
            shutdown_result
                .expect("shutdown must not wait for a hash write blocked in durable persistence"),
            "shutdown must drain within its bound"
        );
        assert!(
            superseded,
            "a write staged before shutdown must not publish after the fence"
        );
        let captured = server.join().expect("server thread");
        assert_eq!(captured.len(), 1);
        assert!(
            manager
                .download_hashes()
                .iter()
                .all(|row| row.id != "blocked-persist"),
            "the superseded write must not install a record"
        );
        manager.hashes.hash_commit_pause.clear();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_flag_supersedes_a_ticket_write_before_the_fence() {
        use std::sync::{mpsc, Arc};
        use std::time::Duration;

        let root = fresh_dir("hash-shutdown-flag");
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        install_rate_test_managed(&manager, &base, 4242).await;
        let ticket = {
            let state = manager.state.lock().unwrap();
            manager
                .hash_write_ticket_locked(&state)
                .expect("managed hash ticket")
        };
        let (write_entered_rx, write_release_tx) = manager.hashes.hash_write_pause.arm();
        let (write_done_tx, write_done_rx) = mpsc::channel();
        let write = {
            let manager = Arc::clone(&manager);
            std::thread::spawn(move || {
                let result =
                    mutate_hash_at_ticket(&manager.state, &manager.hashes, &ticket, |slot| {
                        if !slot.loaded {
                            return Err(BridgeError::State);
                        }
                        slot.store
                            .record_intents(&[HashIntent {
                                id: "shutdown-flag".to_owned(),
                                enabled: true,
                            }])
                            .map_err(|_| BridgeError::State)
                    });
                let _ = write_done_tx.send(matches!(result, Err(BridgeError::Superseded)));
            })
        };
        write_entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("hash write paused before validation");

        // Simulate the earliest part of shutdown: the flag is set before the
        // epoch/fence transition can acquire the lifecycle gate.
        manager.hashes.begin_shutdown();
        write_release_tx.send(()).expect("release paused write");
        assert!(
            write_done_rx
                .recv_timeout(Duration::from_secs(5))
                .expect("hash write completed"),
            "shutdown begin must reject a ticket captured before the fence moved"
        );
        write.join().expect("hash write thread");
        assert!(
            manager
                .download_hashes()
                .iter()
                .all(|row| row.id != "shutdown-flag"),
            "a shutdown-flagged write must not install a record"
        );
        manager.hashes.hash_write_pause.clear();
        server.join().expect("server thread");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_hash_intent_is_fenced_against_a_reconnect_during_the_write() {
        let root = fresh_dir("hash-add-fence");
        let item = hash_test_item(
            "fast-race",
            "/tmp/not-opened.bin",
            "downloading",
            None,
            false,
            false,
            42,
            3,
            1,
        );
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"fast-race","filename":"abc.bin"}"#.to_string(),
            ),
            ("200 OK", item.to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_rx, release_tx) = manager.hashes.hash_write_pause.arm();
        let add = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .add_download_with_options("https://dl.example.test/abc.bin", true)
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("add reached the fenced intent write");

        // Replace the connection after the old add pinned its epoch but before
        // it commits the intent. The old ticket must not write into the new
        // lifecycle's state.
        manager.install_test_managed(Arc::clone(&client), 4343);
        manager.lifecycle.begin_shutdown();
        release_tx.send(()).expect("release the fenced write");

        let receipt = add
            .await
            .expect("add task")
            .expect("add receipt remains a success");
        manager.hashes.hash_write_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(captured.len(), 3);
        assert_eq!(receipt.id.as_deref(), Some("fast-race"));
        assert_eq!(
            receipt.hash_recorded,
            Some(false),
            "a superseded add must not claim a persisted intent"
        );
        assert!(
            manager
                .download_hashes()
                .iter()
                .all(|row| row.id != "fast-race"),
            "the old add must not install a record into the replacement lifecycle"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn published_intent_after_reconnect_is_not_surfaced_as_current() {
        let root = fresh_dir("hash-publish-reconnect");
        let item = hash_test_item(
            "late-race",
            "/tmp/not-opened.bin",
            "downloading",
            None,
            false,
            false,
            42,
            3,
            1,
        );
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"late-race","filename":"abc.bin"}"#.to_string(),
            ),
            ("200 OK", item.to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(
                &root,
                Some("rename_in_progress"),
                None,
            )))
            .expect("arm rename barrier");

        let add = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .add_download_with_options("https://dl.example.test/abc.bin", true)
                    .await
            }
        });
        assert!(
            wait_for_path(
                &root.join("entered-rename_in_progress"),
                Duration::from_secs(15)
            ),
            "the intent rename must be in progress"
        );
        // Reconnect while the already-authorized rename is physically in
        // flight. It may still publish, but it must not become current.
        manager.install_test_managed(Arc::clone(&client), 4343);
        std::fs::write(root.join("release-rename_in_progress"), b"go").expect("release");
        let receipt = add
            .await
            .expect("add task")
            .expect("add receipt remains a success");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        assert_eq!(receipt.id.as_deref(), Some("late-race"));
        assert_eq!(
            receipt.hash_recorded,
            Some(false),
            "a rename published after reconnect is not a confirmed intent"
        );
        assert!(!manager.hashes.persistence_confirmed());
        assert!(
            manager
                .download_hashes()
                .iter()
                .all(|row| row.id != "late-race"),
            "the published old-lifecycle record must not surface as current"
        );
        drop(manager);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone, Copy)]
    enum HashVerification {
        FileRemoved,
        FileReplaced,
        QueueRemoved,
    }

    #[cfg(target_os = "linux")]
    async fn completed_hash_fixture(
        tag: &str,
        verification: HashVerification,
    ) -> (
        PathBuf,
        PathBuf,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        ConnectionManager,
    ) {
        let root = fresh_dir(tag);
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let verification_body = match verification {
            HashVerification::QueueRemoved => "[]".to_string(),
            HashVerification::FileRemoved | HashVerification::FileReplaced => list.clone(),
        };
        let mut responses = vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", list),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
            ("200 OK", verification_body),
        ];
        if !matches!(verification, HashVerification::QueueRemoved) {
            responses.push(("200 OK", HASH_TEST_NO_HOOK.to_string()));
        }
        let (base, server) = rate_test_spawn_scripted(responses);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-1".into(),
                    enabled: true,
                }],
                &[(
                    "h-1".into(),
                    crate::hash_state::HashProvenance {
                        namespace,
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-1", 42),
                    },
                )],
            )
            .expect("record intent");
        manager.trigger_hashing();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while manager
            .download_hashes()
            .iter()
            .find(|row| row.id == "h-1")
            .is_none_or(|row| row.state != "complete")
        {
            assert!(
                std::time::Instant::now() < deadline,
                "fixture did not complete hashing"
            );
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        (root, file, server, manager)
    }

    #[cfg(target_os = "linux")]
    fn seed_completed_hash(
        manager: &ConnectionManager,
        root: &Path,
        id: &str,
        added_at: i64,
        destination: &Path,
    ) -> String {
        crate::hash_persistence::clear_persist_diagnostic();
        manager.hashes.ensure_loaded(root).expect("load hash state");
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: id.into(),
                    enabled: true,
                }],
                &[(
                    id.into(),
                    crate::hash_state::HashProvenance {
                        namespace: namespace.clone(),
                        added_at,
                        fingerprint: hash_test_fingerprint(id, added_at),
                    },
                )],
            )
            .expect("record bound intent");
        let candidate = manager
            .hashes
            .candidates(&namespace)
            .into_iter()
            .find(|candidate| candidate.id == id)
            .expect("candidate");
        let cancel = Arc::new(AtomicBool::new(false));
        let size = std::fs::metadata(destination)
            .expect("fixture metadata")
            .len();
        let digests =
            crate::file_hash::hash_file(&destination.to_string_lossy(), Some(size), &cancel)
                .expect("hash fixture");
        assert!(
            manager
                .hashes
                .mark_complete(
                    id,
                    candidate.generation,
                    candidate.fence,
                    crate::hash_state::HashCompleted {
                        added_at,
                        md5: digests.md5,
                        sha256: digests.sha256,
                        size: digests.size,
                        mtime_sec: digests.mtime_sec,
                        mtime_nsec: digests.mtime_nsec,
                        ctime_sec: digests.ctime_sec,
                        ctime_nsec: digests.ctime_nsec,
                        file_dev: digests.file_dev,
                        file_ino: digests.file_ino,
                    },
                )
                .unwrap_or_else(|error| {
                    let diagnostic = crate::hash_persistence::last_persist_diagnostic()
                        .unwrap_or_else(|| "<none>".into());
                    panic!(
                        "complete fixture failed: {error:?}; last persistence diagnostic: {diagnostic}"
                    )
                }),
            "fixture completion must publish"
        );
        namespace
    }

    #[cfg(target_os = "linux")]
    fn hash_row<'a>(rows: &'a [DownloadHashDto], id: &str) -> &'a DownloadHashDto {
        rows.iter().find(|row| row.id == id).expect("row remains")
    }

    #[cfg(target_os = "linux")]
    fn assert_not_served_complete(row: &DownloadHashDto) {
        assert_ne!(row.state, "complete");
        assert!(row.md5.is_none());
        assert!(row.sha256.is_none());
        assert!(row.bytes.is_none());
        assert!(row.result_version.is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn verified_hashes_do_not_serve_completed_rows_still_finalizing_or_verifying() {
        for phase in ["finalizing", "verifying"] {
            let root = fresh_dir("hash-verify-phase");
            let file = root.join("abc.bin");
            std::fs::write(&file, b"abc").expect("write fixture");
            let destination = file.to_string_lossy().into_owned();
            let list = serde_json::json!([hash_test_item(
                "h-1",
                &destination,
                "completed",
                Some(phase),
                false,
                false,
                42,
                3,
                3
            )])
            .to_string();
            let (base, server) = rate_test_spawn_scripted(vec![
                ("200 OK", RATE_TEST_LIST.to_string()),
                ("200 OK", list),
            ]);
            let manager = ConnectionManager::default();
            manager
                .hashes
                .ensure_loaded(&root)
                .expect("load hash state");
            let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
            seed_completed_hash(&manager, &root, "h-1", 42, &file);

            let rows = manager
                .verified_download_hashes()
                .await
                .expect("verified phase rows");
            assert_not_served_complete(hash_row(&rows, "h-1"));
            let captured = server.join().expect("server thread panicked");
            assert_eq!(captured.len(), 2, "{phase} must not fetch hook settings");
            manager.hashes.cancel_current();
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn verified_hashes_respect_current_hook_applicability() {
        let root = fresh_dir("hash-verify-hook");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let hook = serde_json::json!({
            "categories": {
                "category_enabled": true,
                "categories": [{
                    "name": "All",
                    "pattern": ".*",
                    "path": "/tmp",
                    "post_download_command": "true"
                }]
            }
        })
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
            ("200 OK", hook),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);

        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified hook rows");
        assert_not_served_complete(hash_row(&rows, "h-1"));
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn verified_hashes_recheck_changed_hook_configuration() {
        let root = fresh_dir("hash-verify-hook-change");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            false,
            42,
            3,
            3
        )])
        .to_string();
        let hook = serde_json::json!({
            "categories": {
                "category_enabled": true,
                "categories": [{
                    "name": "All",
                    "pattern": ".*",
                    "path": "/tmp",
                    "post_download_command": "true"
                }]
            }
        })
        .to_string();

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", HASH_TEST_NO_HOOK.to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified hook-change rows");
        let first = hash_row(&rows, "h-1");
        assert_eq!(first.state, "complete");
        assert!(first.md5.is_some());
        server.join().expect("server thread panicked");

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
            ("200 OK", hook),
        ]);
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4343).await;
        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified hook rows");
        assert_not_served_complete(hash_row(&rows, "h-1"));
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn verified_hashes_fail_closed_on_malformed_or_failed_hook_settings() {
        for (status, body) in [
            ("200 OK", r#"{"categories":{}}"#.to_string()),
            ("500 Internal Server Error", "{}".to_string()),
        ] {
            let root = fresh_dir("hash-verify-hook-failure");
            let file = root.join("abc.bin");
            std::fs::write(&file, b"abc").expect("write fixture");
            let destination = file.to_string_lossy().into_owned();
            let list = serde_json::json!([hash_test_item(
                "h-1",
                &destination,
                "completed",
                None,
                false,
                false,
                42,
                3,
                3
            )])
            .to_string();
            let (base, server) = rate_test_spawn_scripted(vec![
                ("200 OK", RATE_TEST_LIST.to_string()),
                ("200 OK", list),
                (status, body),
            ]);
            let manager = ConnectionManager::default();
            manager
                .hashes
                .ensure_loaded(&root)
                .expect("load hash state");
            let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
            seed_completed_hash(&manager, &root, "h-1", 42, &file);

            let result = manager.verified_download_hashes().await;
            assert_eq!(
                result.err(),
                Some(BridgeError::InvalidResponse),
                "unvalidated settings must not become an empty success"
            );
            let captured = server.join().expect("server thread panicked");
            assert_eq!(captured.len(), 3);
            manager.hashes.cancel_current();
            remove_all_best_effort(&root);
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_strip_a_record_completed_after_the_snapshot() {
        let root = fresh_dir("hash-verify-concurrent");
        let first_file = root.join("first.bin");
        let second_file = root.join("second.bin");
        std::fs::write(&first_file, b"abc").expect("write first fixture");
        std::fs::write(&second_file, b"xyz").expect("write second fixture");
        let first_destination = first_file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &first_destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = seed_completed_hash(&manager, &root, "h-1", 42, &first_file);
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-2".into(),
                    enabled: true,
                }],
                &[(
                    "h-2".into(),
                    crate::hash_state::HashProvenance {
                        namespace,
                        added_at: 43,
                        fingerprint: hash_test_fingerprint("h-2", 43),
                    },
                )],
            )
            .expect("record later intent");
        let later = manager
            .hashes
            .candidates(&manager.hashes.namespace().expect("namespace"))
            .into_iter()
            .find(|candidate| candidate.id == "h-2")
            .expect("later candidate");
        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let serve = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.verified_download_hashes().await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("validation reached the publication barrier");

        let cancel = Arc::new(AtomicBool::new(false));
        let size = std::fs::metadata(&second_file)
            .expect("fixture metadata")
            .len();
        let digests =
            crate::file_hash::hash_file(&second_file.to_string_lossy(), Some(size), &cancel)
                .expect("hash later fixture");
        assert!(manager
            .hashes
            .mark_complete(
                "h-2",
                later.generation,
                later.fence,
                crate::hash_state::HashCompleted {
                    added_at: 43,
                    md5: digests.md5,
                    sha256: digests.sha256,
                    size: digests.size,
                    mtime_sec: digests.mtime_sec,
                    mtime_nsec: digests.mtime_nsec,
                    ctime_sec: digests.ctime_sec,
                    ctime_nsec: digests.ctime_nsec,
                    file_dev: digests.file_dev,
                    file_ino: digests.file_ino,
                },
            )
            .expect("complete later record"));
        release_tx.send(()).expect("release publication");
        let rows = serve.await.expect("serve task").expect("verified rows");
        manager.verified_pause.clear();
        server.join().expect("server thread panicked");

        let first = hash_row(&rows, "h-1");
        assert_eq!(first.state, "complete");
        assert!(first.md5.is_some());
        assert_not_served_complete(hash_row(&rows, "h-2"));
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_do_not_invalidate_completions_after_the_list_snapshot() {
        let root = fresh_dir("hash-verify-list-snapshot");
        let old_file = root.join("old.bin");
        let new_file = root.join("new.bin");
        std::fs::write(&old_file, b"abc").expect("write old fixture");
        std::fs::write(&new_file, b"xyz").expect("write new fixture");
        let old_destination = old_file.to_string_lossy().into_owned();
        // `processed: true` skips the hook settings request so the only gated
        // request is the authoritative `/list` read itself.
        let old_list = serde_json::json!([hash_test_item(
            "h-old",
            &old_destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::new();
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            // Hold the authoritative `/list` response while a newer completion
            // is persisted, so the response is genuinely older than that record.
            let mut second = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut second));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut second, "200 OK", &old_list);
            captured
        });
        let base = format!("http://{addr}");

        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-old", 42, &old_file);

        let serve = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.verified_download_hashes().await }
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("validation started its /list request");

        // A new add can complete (and record its digest) while the older
        // `/list` response is still in flight. It must not be part of the
        // snapshot that this response is allowed to invalidate.
        seed_completed_hash(&manager, &root, "h-new", 43, &new_file);
        release_tx
            .send(())
            .expect("release the older /list snapshot");

        let rows = serve.await.expect("serve task").expect("verified rows");
        server.join().expect("server thread panicked");
        manager.hashes.cancel_current();

        let old = hash_row(&rows, "h-old");
        assert_eq!(old.state, "complete");
        assert!(old.md5.is_some());
        let new = hash_row(&rows, "h-new");
        assert_ne!(
            new.state, "stale",
            "an older /list must not invalidate a completion created after the snapshot"
        );
        assert_not_served_complete(new);
        let stored = manager
            .download_hashes()
            .into_iter()
            .find(|row| row.id == "h-new")
            .expect("new record remains");
        assert_eq!(
            stored.state, "complete",
            "the fresh digest must remain stored until its own verification pass"
        );
        assert!(stored.md5.is_some());
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_are_superseded_by_an_epoch_change_during_validation() {
        let root = fresh_dir("hash-verify-epoch");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let serve = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.verified_download_hashes().await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("validation reached the publication barrier");

        manager.install_test_managed(Arc::clone(&client), 4343);
        release_tx.send(()).expect("release publication");
        let result = serve.await.expect("serve task");
        manager.verified_pause.clear();
        server.join().expect("server thread panicked");

        assert_eq!(
            result.err(),
            Some(BridgeError::Superseded),
            "an epoch change during validation must never fabricate an empty success"
        );
        let stored = manager.download_hashes();
        let row = hash_row(&stored, "h-1");
        assert_eq!(
            row.state, "complete",
            "the superseded read must not publish or clear the persisted digest"
        );
        assert!(row.md5.is_some());
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_fail_closed_when_the_managed_process_exits_after_the_list() {
        let root = fresh_dir("hash-verify-exit-after-list");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        let (entered_rx, release_tx) = manager.verified_list_pause.arm();
        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification reached the post-list barrier");

        manager.mark_test_managed_exited();
        release_tx.send(()).expect("release the /list snapshot");
        let result = read.await.expect("read task");
        manager.verified_list_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(
            result.err(),
            Some(BridgeError::NotConnected),
            "a process exit after /list must not fabricate an empty success"
        );
        assert_eq!(captured.len(), 2);
        let stored = manager.download_hashes();
        let row = hash_row(&stored, "h-1");
        assert_eq!(row.state, "complete");
        assert!(
            row.md5.is_some(),
            "the exited process must not clear the persisted digest"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_fail_closed_when_the_managed_process_exits_at_the_final_barrier() {
        let root = fresh_dir("hash-verify-exit-final");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        // Stop the refresh-triggered worker so only the command body reaches
        // the scripted daemon.
        manager.lifecycle.begin_shutdown();
        let (entered_rx, release_tx) = manager.verified_pause.arm();
        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.refresh_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification reached the publication barrier");

        manager.mark_test_managed_exited();
        release_tx.send(()).expect("release publication");
        let result = read.await.expect("read task");
        manager.verified_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(
            result.err(),
            Some(BridgeError::NotConnected),
            "a process exit at the final barrier must not fabricate an empty success"
        );
        assert_eq!(captured.len(), 2);
        let stored = manager.download_hashes();
        let row = hash_row(&stored, "h-1");
        assert_eq!(row.state, "complete");
        assert!(
            row.md5.is_some(),
            "the final barrier must not clear the persisted digest"
        );
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_propagate_a_definite_invalidation_failure() {
        let (root, file, server, manager) = completed_hash_fixture(
            "hash-verify-invalidate-before-rename",
            HashVerification::FileRemoved,
        )
        .await;
        std::fs::remove_file(&file).expect("remove completed file");
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(&root, None, Some("rename"))))
            .expect("arm definitive failure");

        let result = manager.get_download_hashes_fenced(|| Ok(())).await;
        assert_eq!(
            result.err(),
            Some(BridgeError::State),
            "a before-rename invalidation failure must surface its exact error"
        );

        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(None)
            .expect("clear definitive failure");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 8);
        let stored = manager.download_hashes();
        let row = hash_row(&stored, "h-1");
        assert_eq!(
            row.state, "complete",
            "a definitive failure must not stale or serve the unverified digest"
        );
        assert!(row.md5.is_some());
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_preserve_an_ambiguous_invalidation_as_unconfirmed() {
        let (root, file, server, manager) = completed_hash_fixture(
            "hash-verify-invalidate-unconfirmed",
            HashVerification::FileRemoved,
        )
        .await;
        std::fs::remove_file(&file).expect("remove completed file");
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(&root, None, Some("dir_sync"))))
            .expect("arm ambiguous failure");

        let result = manager.get_download_hashes_fenced(|| Ok(())).await;
        assert_eq!(
            result.err(),
            Some(BridgeError::HashUnconfirmed),
            "an ambiguous invalidation must stay HashUnconfirmed, not become State or empty"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 8);
        let stored = manager.download_hashes();
        let row = hash_row(&stored, "h-1");
        assert_eq!(
            row.state, "unavailable",
            "no stale digest may be served after an ambiguous invalidation"
        );
        assert!(row.md5.is_none());
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_supersede_an_invalidation_error_after_an_epoch_change() {
        let (root, file, server, manager) = completed_hash_fixture(
            "hash-verify-invalidate-epoch",
            HashVerification::FileRemoved,
        )
        .await;
        let manager = Arc::new(manager);
        std::fs::remove_file(&file).expect("remove completed file");
        manager
            .hashes
            .domain()
            .expect("owner")
            .set_fault(Some(persistence_fault(&root, Some("write"), None)))
            .expect("arm write barrier");

        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        assert!(
            wait_for_path(
                &root.join("entered-write"),
                std::time::Duration::from_secs(15)
            ),
            "invalidation reached the persistence write barrier"
        );

        let client = {
            let state = manager.state.lock().expect("test state lock");
            Arc::clone(&state.test_managed.as_ref().expect("test managed").client)
        };
        manager.install_test_managed(client, 4343);
        std::fs::write(
            root.join(AUTOMATIC_HASH_FILE),
            br#"{"version":2,"defaultEnabled":true,"records":[]}"#,
        )
        .expect("inject foreign state");
        std::fs::write(root.join("release-write"), b"go").expect("release write barrier");

        let result = read.await.expect("read task");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            result.err(),
            Some(BridgeError::Superseded),
            "an old invalidation error must not surface after a lifecycle change"
        );
        assert_eq!(captured.len(), 8);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_supersede_a_stale_invalidation_fence() {
        let (root, file, server, manager) = completed_hash_fixture(
            "hash-verify-invalidate-fence",
            HashVerification::FileRemoved,
        )
        .await;
        let manager = Arc::new(manager);
        std::fs::remove_file(&file).expect("remove completed file");
        let (entered_rx, release_tx) = manager.verified_list_pause.arm();
        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification reached the post-list barrier");

        manager.hashes.cancel_current();
        release_tx.send(()).expect("release the /list snapshot");
        let result = read.await.expect("read task");
        manager.verified_list_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(
            result.err(),
            Some(BridgeError::Superseded),
            "a moved hash fence is a lifecycle change, not an empty hash result"
        );
        assert_eq!(captured.len(), 8);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_do_not_treat_an_already_invalidated_record_as_empty() {
        let (root, file, server, manager) = completed_hash_fixture(
            "hash-verify-invalidate-already",
            HashVerification::FileRemoved,
        )
        .await;
        let manager = Arc::new(manager);
        std::fs::remove_file(&file).expect("remove completed file");
        let (entered_rx, release_tx) = manager.verified_list_pause.arm();
        let read = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move { manager.get_download_hashes_fenced(|| Ok(())).await }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("verification reached the post-list barrier");

        let namespace = manager.hashes.namespace().expect("queue namespace");
        let fence = manager.hashes.fence();
        let record = manager
            .hashes
            .completed_for(&namespace)
            .into_iter()
            .find(|record| record.id == "h-1")
            .expect("completed record");
        assert!(
            manager
                .hashes
                .invalidate_completed(&record, fence)
                .expect("concurrent invalidation"),
            "the exact record must invalidate under the current fence"
        );
        release_tx.send(()).expect("release the /list snapshot");
        let rows = read
            .await
            .expect("read task")
            .expect("a concurrent invalidation is not a false empty success");
        manager.verified_list_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(captured.len(), 8);
        let row = hash_row(&rows, "h-1");
        assert_eq!(row.state, "stale");
        assert!(row.md5.is_none());
        assert!(row.sha256.is_none());
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn record_hash_intents_never_returns_unverified_completed_digests() {
        let root = fresh_dir("hash-intents-verified");
        let file = root.join("abc.bin");
        std::fs::write(&file, b"abc").expect("write fixture");
        let destination = file.to_string_lossy().into_owned();
        let list = serde_json::json!([hash_test_item(
            "h-1",
            &destination,
            "completed",
            None,
            false,
            true,
            42,
            3,
            3
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        seed_completed_hash(&manager, &root, "h-1", 42, &file);
        std::fs::remove_file(&file).expect("remove completed file");
        manager.lifecycle.begin_shutdown();

        let rows = manager
            .record_hash_intents(&[])
            .await
            .expect("record and serve verified rows");
        assert_stale_after_verification(rows);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn record_hash_intents_reconciles_only_the_transaction_cohort() {
        let root = fresh_dir("hash-intents-cohort");
        let list = serde_json::json!([hash_test_item(
            "h-1",
            "/tmp/not-opened.bin",
            "downloading",
            None,
            false,
            false,
            42,
            3,
            1
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list.clone()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        // Stop the background worker from fetching `/list` or hashing; this
        // test only exercises the synchronous intent transaction.
        manager.lifecycle.begin_shutdown();

        let (entered_rx, release_tx) = manager.record_intents_pause.arm();
        let rebind = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .record_hash_intents(&[HashIntent {
                        id: "h-1".into(),
                        enabled: true,
                    }])
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("record_hash_intents entered the cohort barrier");

        // Replace the same id with a newer generation while the older list
        // snapshot is still held. The replacement must not enter the cohort
        // this call is allowed to reconcile against that older response.
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-1".into(),
                    enabled: true,
                }],
                &[(
                    "h-1".into(),
                    crate::hash_state::HashProvenance {
                        namespace: namespace.clone(),
                        added_at: 99,
                        fingerprint: crate::hash_state::queue_fingerprint(
                            "h-1",
                            99,
                            "https://dl.example.test/private-url",
                        ),
                    },
                )],
            )
            .expect("concurrent rebind");
        release_tx
            .send(())
            .expect("release the older /list snapshot");

        let rows = rebind
            .await
            .expect("record task")
            .expect("record and serve verified rows");
        manager.record_intents_pause.clear();
        server.join().expect("server thread panicked");

        let candidate = manager
            .hashes
            .candidates(&namespace)
            .into_iter()
            .find(|candidate| candidate.id == "h-1");
        let candidate = candidate.expect("the newer rebind must remain eligible for hashing");
        assert_eq!(
            candidate.added_at, 99,
            "the concurrently rebound provenance must survive the older list"
        );
        let row = rows
            .iter()
            .find(|row| row.id == "h-1")
            .expect("row remains");
        assert_ne!(
            row.state, "stale",
            "an intervening rebind must not be invalidated by the older list"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn record_hash_intents_are_fenced_against_a_reconnect_during_the_write() {
        let root = fresh_dir("hash-record-write-fence");
        let list = serde_json::json!([hash_test_item(
            "h-race",
            "/tmp/not-opened.bin",
            "downloading",
            None,
            false,
            false,
            42,
            3,
            1
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_rx, release_tx) = manager.hashes.hash_write_pause.arm();
        let record = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .record_hash_intents(&[HashIntent {
                        id: "h-race".into(),
                        enabled: true,
                    }])
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("record reached the fenced intent write");

        manager.install_test_managed(Arc::clone(&client), 4343);
        release_tx.send(()).expect("release the fenced write");

        let result = record.await.expect("record task");
        manager.hashes.hash_write_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(captured.len(), 2);
        assert!(
            matches!(result, Err(BridgeError::Superseded)),
            "an older record snapshot must not commit after a reconnect"
        );
        assert!(
            manager
                .download_hashes()
                .iter()
                .all(|row| row.id != "h-race"),
            "the old record must not install a record into the replacement lifecycle"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn record_hash_intents_reconcile_is_fenced_against_a_reconnect() {
        let root = fresh_dir("hash-record-reconcile-fence");
        let list = serde_json::json!([hash_test_item(
            "h-new",
            "/tmp/not-opened.bin",
            "downloading",
            None,
            false,
            false,
            99,
            3,
            1
        )])
        .to_string();
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", list),
            ("200 OK", "[]".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-old".into(),
                    enabled: true,
                }],
                &[(
                    "h-old".into(),
                    crate::hash_state::HashProvenance {
                        namespace,
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-old", 42),
                    },
                )],
            )
            .expect("seed preexisting intent");

        let (entered_rx, release_tx) = manager.record_intents_pause.arm();
        let record = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .record_hash_intents(&[HashIntent {
                        id: "h-new".into(),
                        enabled: true,
                    }])
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("record reached the reconcile barrier");

        manager.install_test_managed(Arc::clone(&client), 4343);
        manager.lifecycle.begin_shutdown();
        release_tx
            .send(())
            .expect("release the older list snapshot");

        record
            .await
            .expect("record task")
            .expect("record and serve verified rows");
        manager.record_intents_pause.clear();
        server.join().expect("server thread panicked");

        let old = manager
            .download_hashes()
            .into_iter()
            .find(|row| row.id == "h-old")
            .expect("preexisting row remains");
        assert_ne!(
            old.state, "stale",
            "an older /list must not stale a record across a reconnect"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn hash_worker_reconcile_is_fenced_against_a_reconnect() {
        let root = fresh_dir("hash-worker-reconcile-fence");
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", "[]".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let namespace = manager.hashes.namespace().expect("queue namespace");
        manager
            .hashes
            .record_intents_with(
                &[HashIntent {
                    id: "h-old".into(),
                    enabled: true,
                }],
                &[(
                    "h-old".into(),
                    crate::hash_state::HashProvenance {
                        namespace: namespace.clone(),
                        added_at: 42,
                        fingerprint: hash_test_fingerprint("h-old", 42),
                    },
                )],
            )
            .expect("seed preexisting intent");

        let (entered_rx, release_tx) = manager.hashes.hash_write_pause.arm();
        manager.trigger_hashing();
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("worker reached the fenced reconcile");

        manager.install_test_managed(Arc::clone(&client), 4343);
        manager.lifecycle.begin_shutdown();
        release_tx
            .send(())
            .expect("release the older list snapshot");

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while manager.hashes.lock_worker().running {
            assert!(
                std::time::Instant::now() < deadline,
                "superseded worker did not exit"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        manager.hashes.hash_write_pause.clear();
        server.join().expect("server thread panicked");

        let old = manager
            .download_hashes()
            .into_iter()
            .find(|row| row.id == "h-old")
            .expect("preexisting row remains");
        assert_ne!(
            old.state, "stale",
            "an older worker /list must not stale a record across a reconnect"
        );
        assert!(
            manager
                .hashes
                .candidates(&namespace)
                .iter()
                .any(|candidate| candidate.id == "h-old" && candidate.added_at == 42),
            "the superseded reconcile must leave the record eligible for the new lifecycle"
        );
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    fn assert_stale_after_verification(rows: Vec<DownloadHashDto>) {
        let row = rows
            .iter()
            .find(|row| row.id == "h-1")
            .expect("row remains");
        assert_eq!(row.state, "stale");
        assert!(row.md5.is_none());
        assert!(row.sha256.is_none());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_invalidate_a_removed_file() {
        let (root, file, server, manager) =
            completed_hash_fixture("hash-verify-removed", HashVerification::FileRemoved).await;
        std::fs::remove_file(&file).expect("remove completed file");
        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified rows");
        assert_stale_after_verification(rows);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 8);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verified_hashes_invalidate_a_replaced_file_and_removed_queue_record() {
        let (root, file, server, manager) =
            completed_hash_fixture("hash-verify-replaced", HashVerification::FileReplaced).await;
        std::fs::write(&file, b"xyz").expect("replace file contents");
        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified rows");
        assert_stale_after_verification(rows);
        server.join().expect("server thread panicked");
        remove_all_best_effort(&root);

        let (root, _file, server, manager) =
            completed_hash_fixture("hash-verify-queue", HashVerification::QueueRemoved).await;
        let rows = manager
            .verified_download_hashes()
            .await
            .expect("verified rows");
        assert_stale_after_verification(rows);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 7);
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn add_receipt_preserves_queued_id_and_withholds_approval_id() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"download-id-1","filename":"new.bin"}"#.to_string(),
            ),
        ]);
        let client = SurgeClient::connect(&base, "test-token")
            .await
            .expect("connect");
        let receipt = client
            .add_download_receipt("https://dl.example.test/new.bin")
            .await
            .expect("accepted add");
        assert_eq!(receipt.outcome, AddOutcome::Queued);
        assert_eq!(receipt.id.as_deref(), Some("download-id-1"));
        server.join().expect("server thread panicked");

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "202 Accepted",
                r#"{"status":"pending_approval","id":"approval-request-1"}"#.to_string(),
            ),
        ]);
        let client = SurgeClient::connect(&base, "test-token")
            .await
            .expect("connect");
        let receipt = client
            .add_download_receipt("https://dl.example.test/pending.bin")
            .await
            .expect("pending add");
        assert_eq!(receipt.outcome, AddOutcome::PendingApproval);
        assert_eq!(receipt.id, None, "approval ids must never bind an intent");
        server.join().expect("server thread panicked");
    }

    #[cfg(target_os = "linux")]
    fn open_location_test_body(
        id: &str,
        destination: Option<&str>,
        status: &str,
        moving: bool,
        file_missing: bool,
    ) -> String {
        serde_json::json!([open_location_test_item(
            id,
            destination,
            status,
            moving,
            file_missing
        )])
        .to_string()
    }

    #[cfg(target_os = "linux")]
    async fn assert_open_location_error(body: String, id: &str, expected: BridgeError) {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", body),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let launcher = Arc::new(RecordingLocationLauncher::new());
        let result = manager
            .open_download_location_with(id, Arc::clone(&launcher))
            .await;
        let _captured = server.join().expect("server thread panicked");
        assert_eq!(result, Err(expected));
        assert!(
            launcher.calls().is_empty(),
            "rejected locations must not launch"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_rejects_invalid_ids_without_network() {
        let manager = ConnectionManager::default();
        let launcher = Arc::new(RecordingLocationLauncher::new());
        let long_id = "x".repeat(MAX_DOWNLOAD_ID_BYTES + 1);
        for id in ["", "\0", long_id.as_str()] {
            assert_eq!(
                manager
                    .open_download_location_with(id, Arc::clone(&launcher))
                    .await,
                Err(BridgeError::InvalidDownloadId)
            );
        }
        assert!(launcher.calls().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_rejects_manual_connections() {
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        manager
            .connect(&base, "test-token")
            .await
            .expect("manual connection");
        let launcher = Arc::new(RecordingLocationLauncher::new());
        assert_eq!(
            manager
                .open_download_location_with("d-1", Arc::clone(&launcher))
                .await,
            Err(BridgeError::ManagedConnectionRequired)
        );
        assert!(launcher.calls().is_empty());
        let _captured = server.join().expect("server thread panicked");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_launches_valid_completed_download_folder() {
        let root = fresh_dir("open-location-valid");
        let parent = root.join("dir ; $(echo pwn) `id` & 'quote'");
        std::fs::create_dir_all(&parent).expect("create parent fixture");
        let file = parent.join("-file \"double\" 'single' ; $HOME `touch pwned` & !.bin");
        std::fs::write(&file, b"completed").expect("write file fixture");
        let destination = file.to_string_lossy().into_owned();
        let body = open_location_test_body("d-1", Some(&destination), "completed", false, false);

        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", body),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let launcher = Arc::new(RecordingLocationLauncher::new());
        assert_eq!(
            manager
                .open_download_location_with("d-1", Arc::clone(&launcher))
                .await,
            Ok(())
        );
        assert_eq!(launcher.calls(), vec![parent.clone()]);
        assert!(
            !parent.join("pwned").exists(),
            "metacharacters must stay literal"
        );
        let _captured = server.join().expect("server thread panicked");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_rejects_non_unique_and_incomplete_items() {
        let duplicate = serde_json::json!([
            open_location_test_item("d-1", Some("/no/such/file.bin"), "completed", false, false),
            open_location_test_item("d-1", Some("/no/such/file.bin"), "completed", false, false),
        ])
        .to_string();
        assert_open_location_error(duplicate, "d-1", BridgeError::DownloadAmbiguous).await;
        assert_open_location_error(
            open_location_test_body(
                "other",
                Some("/no/such/file.bin"),
                "completed",
                false,
                false,
            ),
            "d-1",
            BridgeError::DownloadNotFound,
        )
        .await;
        assert_open_location_error(
            open_location_test_body(
                "d-1",
                Some("/no/such/file.bin"),
                "downloading",
                false,
                false,
            ),
            "d-1",
            BridgeError::DownloadNotCompleted,
        )
        .await;
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_rejects_moving_missing_and_invalid_destinations() {
        assert_open_location_error(
            open_location_test_body("d-1", Some("/no/such/file.bin"), "completed", true, false),
            "d-1",
            BridgeError::DownloadMoving,
        )
        .await;
        assert_open_location_error(
            open_location_test_body("d-1", Some("/no/such/file.bin"), "completed", false, true),
            "d-1",
            BridgeError::DownloadFileMissing,
        )
        .await;
        assert_open_location_error(
            open_location_test_body("d-1", Some("relative/file.bin"), "completed", false, false),
            "d-1",
            BridgeError::LocationUnavailable,
        )
        .await;
        assert_open_location_error(
            open_location_test_body("d-1", None, "completed", false, false),
            "d-1",
            BridgeError::LocationUnavailable,
        )
        .await;

        let root = fresh_dir("open-location-vanished");
        let missing = root.join("vanished.bin");
        let destination = missing.to_string_lossy().into_owned();
        assert_open_location_error(
            open_location_test_body("d-1", Some(&destination), "completed", false, false),
            "d-1",
            BridgeError::DownloadFileMissing,
        )
        .await;
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_reports_sanitized_launch_failure() {
        let root = fresh_dir("open-location-launch-failure");
        let file = root.join("completed.bin");
        std::fs::write(&file, b"completed").expect("write file fixture");
        let destination = file.to_string_lossy().into_owned();
        let body = open_location_test_body("d-1", Some(&destination), "completed", false, false);
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", body),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let launcher = Arc::new(RecordingLocationLauncher::failing());
        assert_eq!(
            manager
                .open_download_location_with("d-1", Arc::clone(&launcher))
                .await,
            Err(BridgeError::LocationLaunchFailed)
        );
        assert_eq!(launcher.calls(), vec![root.clone()]);
        let _captured = server.join().expect("server thread panicked");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    fn open_location_test_spawn_gated_refresh(
        body: String,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(2);
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            let mut second = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut second));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut second, "200 OK", &body);
            captured
        });
        (format!("http://{addr}"), server, started_rx, release_tx)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_location_rejects_daemon_replacement_during_refresh() {
        let root = fresh_dir("open-location-stale");
        let file = root.join("completed.bin");
        std::fs::write(&file, b"completed").expect("write file fixture");
        let destination = file.to_string_lossy().into_owned();
        let body = open_location_test_body("d-1", Some(&destination), "completed", false, false);
        let (base, server, started_rx, release_tx) = open_location_test_spawn_gated_refresh(body);
        let manager = Arc::new(ConnectionManager::default());
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let launcher = Arc::new(RecordingLocationLauncher::new());

        let manager_task = Arc::clone(&manager);
        let launcher_task = Arc::clone(&launcher);
        let task = tokio::spawn(async move {
            manager_task
                .open_download_location_with("d-1", Arc::clone(&launcher_task))
                .await
        });

        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("refresh must start");
        manager.install_test_managed(Arc::clone(&client), 9999);
        release_tx.send(()).expect("release refresh");

        assert_eq!(task.await.expect("open task"), Err(BridgeError::Superseded));
        assert!(
            launcher.calls().is_empty(),
            "a replaced daemon must never launch"
        );
        let _captured = server.join().expect("server thread panicked");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn open_location_rejects_launch_after_shutdown_fence() {
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let operation = manager
            .lifecycle
            .begin_operation()
            .expect("reserve before shutdown");
        let snapshot = {
            let state = manager.state.lock().expect("state lock");
            state
                .managed_location_snapshot()
                .expect("managed location snapshot")
        };

        // Interleaving under test: the lifecycle fence is set, but shutdown has
        // not yet acquired the state lock to publish `state.shutting_down`.
        manager.lifecycle.begin_shutdown();
        assert!(!manager.state.lock().expect("state lock").shutting_down);

        let launcher = Arc::new(RecordingLocationLauncher::new());
        let result = manager
            .launch_location_if_current(
                operation,
                &snapshot,
                Arc::clone(&launcher),
                PathBuf::from("/tmp"),
            )
            .await;
        assert_eq!(result.err(), Some(BridgeError::Superseded));
        assert!(
            launcher.calls().is_empty(),
            "a launch after the shutdown fence must not start"
        );
        assert!(
            manager.lifecycle.begin_operation().is_none(),
            "no action may be reserved after the shutdown fence"
        );

        manager.shutdown_managed();
        let _captured = server.join().expect("server thread panicked");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn open_location_gated_launch_keeps_shutdown_bounded() {
        let root = fresh_dir("open-location-gated-stall");
        let file = root.join("completed.bin");
        std::fs::write(&file, b"completed").expect("write file fixture");
        let destination = file.to_string_lossy().into_owned();
        let body = open_location_test_body("d-1", Some(&destination), "completed", false, false);
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", body),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let launcher = Arc::new(GatedLocationLauncher {
            calls: Mutex::new(Vec::new()),
            entered: Mutex::new(entered_tx),
            release: Mutex::new(release_rx),
        });
        let task_manager = Arc::clone(&manager);
        let task_launcher = Arc::clone(&launcher);
        let task = tokio::spawn(async move {
            task_manager
                .open_download_location_with("d-1", task_launcher)
                .await
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("the launch worker must enter the gated spawn");

        let shutdown_manager = Arc::clone(&manager);
        let (shutdown_tx, shutdown_rx) = mpsc::channel();
        let shutdown = thread::spawn(move || {
            let started = Instant::now();
            let drained = shutdown_manager.shutdown_managed();
            let _ = shutdown_tx.send((drained, started.elapsed()));
        });
        let (drained, elapsed) = shutdown_rx
            .recv_timeout(LIFECYCLE_DRAIN_TIMEOUT + std::time::Duration::from_secs(5))
            .expect("shutdown must return within its fixed drain bound");
        assert!(
            !drained,
            "a stalled accepted launch must not be reported as drained"
        );
        assert!(
            elapsed <= LIFECYCLE_DRAIN_TIMEOUT + std::time::Duration::from_secs(3),
            "shutdown must not wait indefinitely for the blocking launch"
        );
        shutdown.join().expect("shutdown thread");

        // The reservation was accepted before the fence, so the launch is
        // allowed to finish after shutdown began.
        release_tx.send(()).expect("release the gated launcher");
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), task)
            .await
            .expect("an accepted launch must finish after release")
            .expect("launch task");
        assert_eq!(result, Ok(()));
        assert_eq!(launcher.calls().len(), 1);
        assert!(
            manager.lifecycle.begin_operation().is_none(),
            "no action may be reserved after the shutdown fence"
        );

        let _captured = server.join().expect("server thread panicked");
        remove_all_best_effort(&root);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn location_validation_permit_caps_blocking_work() {
        let manager = ConnectionManager::default();
        let gate = Arc::clone(&manager.location_validation);
        let held = gate.try_acquire().expect("hold the validation permit");

        let called = Arc::new(AtomicBool::new(false));
        let called_in_closure = Arc::clone(&called);
        let result = manager
            .validate_location_blocking(move || {
                called_in_closure.store(true, Ordering::SeqCst);
                Ok(PathBuf::from("/tmp"))
            })
            .await;
        assert_eq!(result.err(), Some(BridgeError::LocationUnavailable));
        assert!(
            !called.load(Ordering::SeqCst),
            "a busy permit must reject without running more validation work"
        );

        drop(held);
        assert_eq!(
            manager
                .validate_location_blocking(|| Ok(PathBuf::from("/tmp")))
                .await,
            Ok(PathBuf::from("/tmp"))
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn location_validation_permit_survives_cancelled_caller() {
        let manager = Arc::new(ConnectionManager::default());
        let gate = Arc::clone(&manager.location_validation);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();

        let task_manager = Arc::clone(&manager);
        let task = tokio::spawn(async move {
            task_manager
                .validate_location_blocking(move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
                    Ok(PathBuf::from("/tmp"))
                })
                .await
        });
        started_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("validation must start");
        assert!(
            gate.try_acquire().is_none(),
            "the running closure must hold the permit"
        );

        task.abort();
        let _ = task.await;
        assert!(
            gate.try_acquire().is_none(),
            "cancelling the caller must not release the validation permit"
        );

        release_tx.send(()).expect("release validation");
        let deadline = Instant::now() + std::time::Duration::from_secs(3);
        loop {
            if let Some(permit) = gate.try_acquire() {
                drop(permit);
                break;
            }
            assert!(
                Instant::now() < deadline,
                "the permit must be released after validation completes"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ambiguous_settings_write_poisons_settings_but_not_rate_writer() {
        const RATE: i64 = 1_234_000;
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("500 Internal Server Error", "{}".to_string()),
            ("200 OK", rate_test_ack(RATE)),
            ("200 OK", rate_test_settings(RATE)),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5151).await;

        assert_eq!(
            manager.set_max_concurrent_downloads(3, 5).await,
            Err(BridgeError::SettingsUnconfirmed),
            "an ambiguous settings write must fail closed"
        );
        assert!(
            manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "an ambiguous settings write must poison settings writes"
        );
        assert!(
            !manager.rate_writer.poisoned.load(Ordering::SeqCst),
            "settings poisoning must not touch rate control"
        );

        assert_eq!(
            manager.set_global_rate_limit(RATE).await,
            Ok(RATE),
            "rate control must still work after a settings ambiguity"
        );
        assert_eq!(
            manager.set_max_concurrent_downloads(3, 5).await,
            Err(BridgeError::SettingsUnconfirmed),
            "the poisoned settings writer must refuse later writes"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            4,
            "the poisoned settings writer must not send another request"
        );
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "settings write must use PATCH, got {}",
            captured[1].request_line
        );
        assert!(captured[2]
            .request_line
            .starts_with("POST /rate-limit/global"));
        assert!(captured[3].request_line.starts_with("GET /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_ambiguous_settings_write_stays_unconfirmed_after_epoch_change() {
        let (base, server, started, release) = rate_test_spawn_gated_post(
            "500 Internal Server Error",
            "{}".to_string(),
            String::new(),
        );
        let manager = Arc::new(ConnectionManager::default());
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 5152).await;

        let set_manager = Arc::clone(&manager);
        let set = tokio::spawn(async move { set_manager.set_max_concurrent_downloads(3, 5).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("PATCH must reach the gated server");

        manager.disconnect();
        manager.install_test_managed(Arc::clone(&client), 5152);
        let _ = release.send(());

        assert_eq!(
            set.await.expect("set task"),
            Err(BridgeError::SettingsUnconfirmed),
            "a stale ambiguous settings write poisons globally and must stay visible"
        );
        assert!(
            manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "the stale ambiguous response must poison the settings writer"
        );
        assert_eq!(
            manager.set_max_concurrent_downloads(3, 5).await,
            Err(BridgeError::SettingsUnconfirmed),
            "poison must block any write to the replacement"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "poisoned settings writer must not send another request"
        );
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "settings write must use PATCH, got {}",
            captured[1].request_line
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_value_settings_write_confirms_via_daemon_patch() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"network":{"max_concurrent_downloads":3}}"#.to_string(),
            ),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5160).await;

        assert_eq!(manager.set_max_concurrent_downloads(3, 3).await, Ok(3));

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "same-value writes must still reach the daemon"
        );
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "same-value writes must not bypass the daemon conflict check"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn same_value_settings_write_rejects_external_change() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", "{}".to_string()),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5161).await;

        assert_eq!(
            manager.set_max_concurrent_downloads(3, 3).await,
            Err(BridgeError::SettingsConflict),
            "a same-value write must report an externally changed daemon setting"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2);
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "same-value writes must not bypass the daemon conflict check"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_same_value_settings_write_is_superseded() {
        let (base, server, started, release) =
            rate_test_spawn_gated_post("409 Conflict", "{}".to_string(), String::new());
        let manager = Arc::new(ConnectionManager::default());
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 5162).await;

        let set_manager = Arc::clone(&manager);
        let set = tokio::spawn(async move { set_manager.set_max_concurrent_downloads(3, 3).await });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("same-value PATCH must reach the gated server");

        manager.disconnect();
        manager.install_test_managed(Arc::clone(&client), 5162);
        let _ = release.send(());

        assert_eq!(
            set.await.expect("set task"),
            Err(BridgeError::Superseded),
            "a stale same-value write must not report a local success"
        );
        assert!(
            !manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "a definitive conflict on a stale connection must not poison the writer"
        );

        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2);
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "settings write must use PATCH, got {}",
            captured[1].request_line
        );
    }

    fn download_dir_settings(value: &str) -> String {
        format!(
            r#"{{"general":{{"default_download_dir":{value}}}}}"#,
            value = serde_json::to_string(value).expect("json string")
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_get_returns_saved_value() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", download_dir_settings("/data/incoming")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5201).await;

        assert_eq!(
            manager.get_default_download_dir().await,
            Ok("/data/incoming".to_string())
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2);
        assert!(captured[1].request_line.starts_with("GET /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_get_rejects_malformed_response() {
        for (name, body) in [
            ("missing key", r#"{"general":{}}"#.to_string()),
            (
                "wrong type",
                r#"{"general":{"default_download_dir":7}}"#.to_string(),
            ),
            ("not json", "not-json".to_string()),
            ("nul byte", download_dir_settings("a\0b")),
        ] {
            let (base, server) = rate_test_spawn_scripted(vec![
                ("200 OK", RATE_TEST_LIST.to_string()),
                ("200 OK", body),
            ]);
            let manager = ConnectionManager::default();
            let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5202).await;
            assert_eq!(
                manager.get_default_download_dir().await,
                Err(BridgeError::InvalidResponse),
                "malformed download dir must fail closed: {name}"
            );
            server.join().expect("server thread panicked");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_set_confirms_readback() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", download_dir_settings("/b")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5203).await;

        assert_eq!(
            manager
                .set_default_download_dir("/a".to_string(), "/b".to_string())
                .await,
            Ok("/b".to_string())
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2);
        assert!(
            captured[1].request_line.starts_with("PATCH /settings "),
            "download dir write must use PATCH, got {}",
            captured[1].request_line
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_set_conflict_does_not_poison() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", "{}".to_string()),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5204).await;

        assert_eq!(
            manager
                .set_default_download_dir("/a".to_string(), "/b".to_string())
                .await,
            Err(BridgeError::SettingsConflict),
            "a 409 must surface as a reload-and-retry conflict"
        );
        assert!(
            !manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "a definitive conflict must not poison the shared settings writer"
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 2);
        assert!(captured[1].request_line.starts_with("PATCH /settings "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_ambiguous_write_poisons_shared_settings_writer() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("500 Internal Server Error", "{}".to_string()),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5205).await;

        assert_eq!(
            manager
                .set_default_download_dir("/a".to_string(), "/b".to_string())
                .await,
            Err(BridgeError::SettingsUnconfirmed)
        );
        assert!(
            manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "an ambiguous download-dir write must fence later settings writes"
        );
        // The shared gate also blocks max-concurrent saves until restart.
        assert_eq!(
            manager.set_max_concurrent_downloads(3, 5).await,
            Err(BridgeError::SettingsUnconfirmed)
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "the poisoned writer must not send a second settings request"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_rejects_manual_mutation_without_ipc() {
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().expect("state lock");
            state.active = ActiveConnection::Manual;
        }
        assert_eq!(
            manager
                .set_default_download_dir("/a".to_string(), "/b".to_string())
                .await,
            Err(BridgeError::ManagedConnectionRequired),
            "a manual (possibly remote) daemon must never be mutated by the picker"
        );
        assert!(
            !manager.settings_writer.poisoned.load(Ordering::SeqCst),
            "a rejected remote mutation must not poison the writer"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn download_dir_rejects_oversize_and_nul_without_ipc() {
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 5206).await;

        let too_long = "x".repeat(crate::surge_client::MAX_DOWNLOAD_DIR_LEN + 1);
        assert_eq!(
            manager
                .set_default_download_dir(String::new(), too_long)
                .await,
            Err(BridgeError::InvalidResponse)
        );
        assert_eq!(
            manager
                .set_default_download_dir("bad\0path".to_string(), "/b".to_string())
                .await,
            Err(BridgeError::InvalidResponse)
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            1,
            "local validation must fail before any PATCH is sent"
        );
    }

    #[test]
    fn download_dir_bridge_errors_never_disclose_paths() {
        let secret = "/secret/daemon/path-zz-9";
        for error in [
            BridgeError::SettingsConflict,
            BridgeError::SettingsUnconfirmed,
            BridgeError::ManagedConnectionRequired,
            BridgeError::InvalidResponse,
        ] {
            let debug = format!("{error:?}");
            let display = format!("{error}");
            assert!(
                !debug.contains(secret) && !display.contains(secret),
                "bridge error must never echo the daemon path: {debug} / {display}"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Destination collision decisions (opaque, one-use, epoch-bound).
    // -----------------------------------------------------------------------

    const COLLISION_TEST_ID: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

    fn collision_test_add_body(filename: &str) -> String {
        format!(
            r#"{{"status":"collision","decision_id":"{COLLISION_TEST_ID}","filename":"{filename}"}}"#
        )
    }

    /// Make subsequent collision handles deterministic for one manager.
    fn inject_collision_handles(manager: &ConnectionManager, handles: &[&str]) {
        *manager
            .collision_handle_override
            .lock()
            .expect("collision handle override lock") =
            Some(handles.iter().map(|handle| handle.to_string()).collect());
    }

    fn collision_test_decision_body(action: &str) -> String {
        format!(r#"{{"decision_id":"{COLLISION_TEST_ID}","action":"{action}"}}"#)
    }

    #[test]
    fn collision_handle_generation_is_deterministic_with_an_injected_nonce() {
        let sequence = AtomicU64::new(7);
        let handle = new_collision_handle_with(&sequence, || Ok([0x11; COLLISION_NONCE_LEN]))
            .expect("handle");
        assert_eq!(
            handle,
            format!("0000000000000007{}", "11".repeat(COLLISION_NONCE_LEN))
        );
        assert!(!handle.contains(COLLISION_TEST_ID));
    }

    #[test]
    fn collision_handle_generation_fails_closed_on_nonce_failure_and_exhaustion() {
        let sequence = AtomicU64::new(1);
        let nonce_error = new_collision_handle_with(&sequence, || Err(BridgeError::State))
            .expect_err("a random failure must fail closed");
        assert_eq!(nonce_error, BridgeError::State);
        assert_eq!(
            sequence.load(Ordering::Relaxed),
            1,
            "a failed nonce must not consume a sequence number"
        );

        let exhausted = AtomicU64::new(u64::MAX);
        let exhausted_error =
            new_collision_handle_with(&exhausted, || Ok([0u8; COLLISION_NONCE_LEN]))
                .expect_err("counter exhaustion must fail closed");
        assert_eq!(exhausted_error, BridgeError::State);
        assert_eq!(exhausted.load(Ordering::Relaxed), u64::MAX);
    }

    #[test]
    fn collision_handle_sequence_stays_unique_under_concurrent_generation() {
        let sequence = Arc::new(AtomicU64::new(1));
        let handles = Arc::new(Mutex::new(Vec::new()));
        let mut workers = Vec::new();
        for _ in 0..8 {
            let sequence = Arc::clone(&sequence);
            let handles = Arc::clone(&handles);
            workers.push(thread::spawn(move || {
                let mut local = Vec::with_capacity(64);
                for _ in 0..64 {
                    local.push(
                        new_collision_handle_with(&sequence, || Ok([0x5a; COLLISION_NONCE_LEN]))
                            .expect("concurrent handle"),
                    );
                }
                handles.lock().expect("handles lock").extend(local);
            }));
        }
        for worker in workers {
            worker.join().expect("handle worker");
        }
        let handles = handles.lock().expect("handles lock");
        assert_eq!(handles.len(), 512);
        let unique: std::collections::HashSet<_> = handles.iter().collect();
        assert_eq!(
            unique.len(),
            handles.len(),
            "the checked sequence must keep concurrent handles unique"
        );
    }

    /// Serve list + add + a gated decision POST. The decision reply is held
    /// until the test releases it, and any request after the reply is captured
    /// so a retry can be detected.
    fn collision_test_spawn_gated_decision(
        decision_body: String,
    ) -> (
        String,
        thread::JoinHandle<Vec<RateTestCaptured>>,
        mpsc::Receiver<()>,
        mpsc::Sender<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let server = thread::spawn(move || {
            let mut captured = Vec::with_capacity(3);
            let mut first = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut first));
            rate_test_write_response(&mut first, "200 OK", RATE_TEST_LIST);

            let mut add = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut add));
            rate_test_write_response(
                &mut add,
                "409 Conflict",
                &collision_test_add_body("file.iso"),
            );

            let mut decision = rate_test_accept(&listener);
            captured.push(rate_test_capture(&mut decision));
            let _ = started_tx.send(());
            let _ = release_rx.recv_timeout(std::time::Duration::from_secs(5));
            rate_test_write_response(&mut decision, "200 OK", &decision_body);

            // Watch briefly for a retry or stale request that must be fenced.
            listener
                .set_nonblocking(true)
                .expect("nonblocking listener");
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(300);
            loop {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        captured.push(rate_test_capture(&mut stream));
                        rate_test_write_response(&mut stream, "500 Internal Server Error", "{}");
                    }
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if std::time::Instant::now() >= deadline {
                            break;
                        }
                        thread::sleep(std::time::Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
            captured
        });
        (format!("http://{addr}"), server, started_rx, release_tx)
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn add_binds_managed_mode_to_the_snapshot_client_across_a_reconnect() {
        // The add client is captured dead against a managed daemon. A reconnect
        // is simulated after the atomic snapshot but before the request leaves.
        // The request must still be the managed collision opt-in on that same
        // client; it must never be downgraded to a legacy add because the
        // separate mode read raced the reconnect.
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-1","filename":"file.iso"}"#.to_string(),
            ),
        ]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_rx, release_tx) = manager.add_mode_pause.arm();
        let add = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .add_download_with_options("https://dl.example.test/file.iso", false)
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("add must capture mode before its request");

        // Simulate a reconnect that switches to a manual connection while the
        // captured managed client is about to be used.
        {
            let mut state = manager.state.lock().expect("state lock");
            state.active = ActiveConnection::Manual;
            state.epoch = state.epoch.wrapping_add(1);
            state.collisions.clear();
        }
        release_tx.send(()).expect("release add");

        let result = add.await.expect("add task");
        manager.add_mode_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(
            result.expect_err("a stale add must not surface as success"),
            BridgeError::Superseded
        );
        assert_eq!(captured.len(), 2);
        assert!(captured[1].request_line.starts_with("POST /download "));
        assert!(
            captured[1].body.contains("\"collision_policy\":\"ask\""),
            "the captured managed client must never receive a legacy add: {}",
            captured[1].body
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn legacy_add_fails_closed_on_a_managed_connection_without_sending() {
        // The legacy add IPC cannot present the managed collision prompt. It
        // must reject the request before any POST instead of silently using
        // the overwrite-prone managed legacy route.
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let result = manager
            .add_download("https://dl.example.test/file.iso")
            .await;
        let captured = server.join().expect("server thread panicked");

        assert_eq!(result, Err(BridgeError::CollisionPromptRequired));
        assert_eq!(
            captured.len(),
            1,
            "a managed legacy add must fail closed before any POST"
        );
        assert!(captured[0].request_line.starts_with("GET /list "));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn legacy_add_remains_explicitly_available_for_a_manual_connection() {
        // Manual external legacy compatibility is intentional: the same IPC
        // still performs the released non-collision add for a manual daemon.
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-manual","filename":"file.iso"}"#.to_string(),
            ),
        ]);
        let client = Arc::new(
            SurgeClient::connect(&base, "manual-token")
                .await
                .expect("manual loopback client"),
        );
        let manager = ConnectionManager::default();
        {
            let mut state = manager.state.lock().expect("state lock");
            state.epoch = state.epoch.wrapping_add(1);
            state.manual = Some(Arc::clone(&client));
            state.active = ActiveConnection::Manual;
        }

        let outcome = manager
            .add_download("https://dl.example.test/file.iso")
            .await
            .expect("manual legacy add");
        let captured = server.join().expect("server thread panicked");

        assert_eq!(outcome, AddOutcome::Queued);
        assert_eq!(captured.len(), 2);
        assert!(captured[1].request_line.starts_with("POST /download "));
        assert!(
            !captured[1].body.contains("collision_policy"),
            "a manual legacy add must not receive the managed collision opt-in: {}",
            captured[1].body
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn legacy_add_binds_managed_mode_to_the_snapshot_across_a_reconnect() {
        // The mode is captured in the same snapshot as the client. A reconnect
        // to manual after the snapshot must not let the captured managed client
        // receive a legacy add; the request fails closed on the captured mode.
        let (base, server) = rate_test_spawn_scripted(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        let (entered_rx, release_tx) = manager.add_mode_pause.arm();
        let add = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                manager
                    .add_download("https://dl.example.test/file.iso")
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("add must capture mode before its request");

        {
            let mut state = manager.state.lock().expect("state lock");
            state.active = ActiveConnection::Manual;
            state.epoch = state.epoch.wrapping_add(1);
            state.collisions.clear();
        }
        release_tx.send(()).expect("release add");

        let result = add.await.expect("add task");
        manager.add_mode_pause.clear();
        let captured = server.join().expect("server thread panicked");

        assert_eq!(result, Err(BridgeError::CollisionPromptRequired));
        assert_eq!(
            captured.len(),
            1,
            "the captured managed snapshot must never receive a legacy POST"
        );
    }

    #[tokio::test]
    async fn collision_handle_is_one_use_bound_to_the_add_epoch() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-1","filename":"file.iso"}"#.to_string(),
            ),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        assert_eq!(receipt.status, AddOutcome::Collision);
        let challenge = receipt.collision.clone().expect("collision challenge");
        assert!(!challenge.handle.is_empty());
        assert!(
            !challenge.handle.contains(COLLISION_TEST_ID),
            "the opaque handle must never embed the daemon decision id"
        );
        assert_eq!(challenge.filename, "file.iso");
        let debug = format!("{receipt:?}");
        assert!(
            !debug.contains(COLLISION_TEST_ID),
            "the daemon decision id must never surface through Debug"
        );

        let decision = manager
            .resolve_download_collision(&challenge.handle, CollisionAction::DownloadAnyway)
            .await
            .expect("decision");
        assert_eq!(decision.status, CollisionDecisionStatus::Queued);
        assert_eq!(decision.id.as_deref(), Some("q-1"));

        // A second decision on the claimed handle fails closed and sends
        // nothing, so a download can never be added twice.
        let stale = manager
            .resolve_download_collision(&challenge.handle, CollisionAction::Replace)
            .await
            .expect_err("handle is one-use");
        assert_eq!(stale, BridgeError::CollisionStale);

        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3);
        assert!(captured[1].request_line.starts_with("POST /download "));
        assert!(
            captured[1].body.contains("\"collision_policy\":\"ask\""),
            "the managed add must opt into the collision prompt"
        );
        assert!(captured[2]
            .request_line
            .starts_with("POST /collision-decision "));
        assert_eq!(
            captured[2].body,
            collision_test_decision_body("download_anyway"),
            "the decision POST must carry only the expected payload"
        );
    }

    #[tokio::test]
    async fn collision_discard_is_local_idempotent_and_prevents_accumulation() {
        // Three prompts the UI cannot present. Each discard must consume only
        // its own local handle, be safe to repeat, and send nothing at all, so
        // repeated failures cannot accumulate decision ids.
        let (base, server, watch_start) = rate_test_spawn_scripted_watching(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("one.iso")),
            ("409 Conflict", collision_test_add_body("two.iso")),
            ("409 Conflict", collision_test_add_body("three.iso")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;

        for _ in 0..3 {
            let receipt = manager
                .add_download_with_options("https://dl.example.test/file.iso", false)
                .await
                .expect("collision add");
            assert_eq!(receipt.status, AddOutcome::Collision);
            let handle = receipt.collision.expect("challenge").handle;
            assert_eq!(
                manager.state.lock().expect("state lock").collisions.len(),
                1,
                "an unsupported prompt retains exactly one handle before discard"
            );
            manager
                .discard_download_collision(&handle)
                .expect("local discard");
            assert_eq!(
                manager.state.lock().expect("state lock").collisions.len(),
                0,
                "discard consumes the local handle"
            );
            manager
                .discard_download_collision(&handle)
                .expect("discard is idempotent");
            assert_eq!(
                manager
                    .resolve_download_collision(&handle, CollisionAction::Replace)
                    .await
                    .expect_err("a discarded handle is one-use"),
                BridgeError::CollisionStale
            );
        }

        // Start the bounded observation only after the discards finished, so the
        // window provably covers the operations under test.
        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            4,
            "only the connect list and three adds may reach the daemon"
        );
        assert!(
            captured
                .iter()
                .all(|request| !request.request_line.contains("/collision-decision")),
            "a local discard must never send a decision"
        );
    }

    #[tokio::test]
    async fn collision_discard_is_epoch_fenced_and_never_removes_a_newer_handle() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("old.iso")),
        ]);
        let manager = ConnectionManager::default();
        let (client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        inject_collision_handles(&manager, &["old-epoch-handle", "new-epoch-handle"]);
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let old_handle = receipt.collision.expect("challenge").handle;
        assert_eq!(old_handle, "old-epoch-handle");

        // Simulate a stale discard racing a newer retained handle. The old
        // entry is deliberately left in place so the epoch fence itself, not
        // the normal connection-change clear, must reject the discard.
        let new_handle = {
            let mut state = manager.state.lock().expect("state lock");
            state.epoch = state.epoch.wrapping_add(1);
            let new_handle = manager.next_collision_handle().expect("new handle");
            state.collision_seq = state
                .collision_seq
                .checked_add(1)
                .expect("collision sequence");
            let created = state.collision_seq;
            let epoch = state.epoch;
            state.collisions.insert(
                new_handle.clone(),
                PendingCollision {
                    client: Arc::clone(&client),
                    epoch,
                    decision_id: COLLISION_TEST_ID.to_string(),
                    filename: "new.iso".to_string(),
                    hash: false,
                    created,
                },
            );
            new_handle
        };
        assert_eq!(new_handle, "new-epoch-handle");

        assert_eq!(
            manager
                .discard_download_collision(&old_handle)
                .expect_err("an old epoch handle is stale"),
            BridgeError::CollisionStale
        );
        {
            let state = manager.state.lock().expect("state lock");
            assert!(
                state.collisions.contains_key(&new_handle),
                "a stale discard must not remove a newer handle"
            );
            assert!(
                state.collisions.contains_key(&old_handle),
                "a fenced discard removes nothing"
            );
        }
        manager
            .discard_download_collision(&new_handle)
            .expect("the current handle can be discarded");
        assert!(!manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .contains_key(&new_handle));

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "discard must never send a decision or an add"
        );
    }

    #[tokio::test]
    async fn collision_discard_does_not_change_a_normal_decision() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-1","filename":"file.iso"}"#.to_string(),
            ),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let decision = manager
            .resolve_download_collision(&handle, CollisionAction::DownloadAnyway)
            .await
            .expect("normal decision");
        assert_eq!(decision.status, CollisionDecisionStatus::Queued);
        // A late local discard for the same one-use handle is a harmless no-op
        // and cannot change or retry the already applied decision.
        manager
            .discard_download_collision(&handle)
            .expect("discard after decision is idempotent");
        assert!(manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .is_empty());

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "a normal decision sends exactly one decision POST and is not retried"
        );
        assert!(captured[1].request_line.starts_with("POST /download "));
        assert!(captured[2]
            .request_line
            .starts_with("POST /collision-decision "));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collision_discard_during_in_flight_decision_does_not_cancel_or_retry() {
        let body = r#"{"status":"queued","id":"q-1","filename":"file.iso"}"#.to_string();
        let (base, server, started, release) = collision_test_spawn_gated_decision(body);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        inject_collision_handles(&manager, &["in-flight-handle"]);
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;
        assert_eq!(handle, "in-flight-handle");

        let worker_manager = Arc::clone(&manager);
        let worker_handle = handle.clone();
        let worker = tokio::spawn(async move {
            worker_manager
                .resolve_download_collision(&worker_handle, CollisionAction::Replace)
                .await
        });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("decision POST must be in flight");

        // The handle was claimed atomically before the POST left. A discard
        // arriving now is an idempotent no-op: it must not abort, duplicate, or
        // alter the in-flight decision.
        manager
            .discard_download_collision(&handle)
            .expect("discard during flight is harmless");
        manager
            .discard_download_collision(&handle)
            .expect("repeated discard during flight is harmless");

        release.send(()).expect("release decision response");
        let decision = worker
            .await
            .expect("decision task")
            .expect("in-flight decision must still complete");
        assert_eq!(decision.status, CollisionDecisionStatus::Queued);

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "a discard must not add a POST to an in-flight decision"
        );
        assert!(captured[1].request_line.starts_with("POST /download "));
        assert!(captured[2]
            .request_line
            .starts_with("POST /collision-decision "));
        assert_eq!(
            captured[2].body,
            collision_test_decision_body("replace"),
            "the in-flight decision payload must remain unchanged"
        );
        assert!(manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .is_empty());
    }

    #[tokio::test]
    async fn collision_discard_first_sends_no_decision_and_consumes_the_handle() {
        let (base, server, watch_start) = rate_test_spawn_scripted_watching(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        inject_collision_handles(&manager, &["discard-first-handle"]);
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;
        assert_eq!(handle, "discard-first-handle");

        manager
            .discard_download_collision(&handle)
            .expect("discard first");
        assert_eq!(
            manager
                .resolve_download_collision(&handle, CollisionAction::Replace)
                .await
                .expect_err("a discarded handle is one-use"),
            BridgeError::CollisionStale
        );

        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "discard-first must never send a decision POST"
        );
        assert!(
            captured
                .iter()
                .all(|request| !request.request_line.contains("/collision-decision")),
            "the bounded listener saw no decision even after discard-first"
        );
    }

    #[tokio::test]
    async fn collision_delayed_old_discard_does_not_remove_a_newer_prompt() {
        let (base, server, watch_start) = rate_test_spawn_scripted_watching(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("old.iso")),
            ("409 Conflict", collision_test_add_body("new.iso")),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-new","filename":"new.iso"}"#.to_string(),
            ),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        inject_collision_handles(&manager, &["old-handle", "new-handle"]);

        let old_handle = manager
            .add_download_with_options("https://dl.example.test/old.iso", false)
            .await
            .expect("old collision add")
            .collision
            .expect("old challenge")
            .handle;
        let new_handle = manager
            .add_download_with_options("https://dl.example.test/new.iso", false)
            .await
            .expect("new collision add")
            .collision
            .expect("new challenge")
            .handle;
        assert_eq!(old_handle, "old-handle");
        assert_eq!(new_handle, "new-handle");

        // The old prompt's discard arrives after the new prompt is retained. It
        // must remove only its own handle, leaving the newer prompt usable.
        manager
            .discard_download_collision(&old_handle)
            .expect("delayed old discard");
        {
            let state = manager.state.lock().expect("state lock");
            assert!(!state.collisions.contains_key(&old_handle));
            assert!(
                state.collisions.contains_key(&new_handle),
                "a delayed old discard must not remove a newer prompt"
            );
        }
        let decision = manager
            .resolve_download_collision(&new_handle, CollisionAction::Replace)
            .await
            .expect("newer decision");
        assert_eq!(decision.status, CollisionDecisionStatus::Queued);

        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            4,
            "only the newer prompt may send a decision POST"
        );
        assert_eq!(
            captured[3].body,
            collision_test_decision_body("replace"),
            "the newer prompt's decision payload must be intact"
        );
    }

    #[tokio::test]
    async fn collision_duplicate_handle_insertion_fails_closed_without_overwriting() {
        let (base, server, watch_start) = rate_test_spawn_scripted_watching(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("old.iso")),
            ("409 Conflict", collision_test_add_body("new.iso")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        inject_collision_handles(&manager, &["duplicate-handle", "duplicate-handle"]);

        manager
            .add_download_with_options("https://dl.example.test/old.iso", false)
            .await
            .expect("first collision add");
        assert_eq!(
            manager
                .add_download_with_options("https://dl.example.test/new.iso", false)
                .await
                .expect_err("a repeated handle must fail closed"),
            BridgeError::State
        );
        {
            let state = manager.state.lock().expect("state lock");
            assert_eq!(
                state.collisions.len(),
                1,
                "the failed insertion must never overwrite the retained handle"
            );
            assert!(state.collisions.contains_key("duplicate-handle"));
        }

        // A late discard still refers to the old prompt, which is the only
        // entry under this key; the rejected newer insertion was never visible.
        manager
            .discard_download_collision("duplicate-handle")
            .expect("old handle discard");
        assert!(manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .is_empty());

        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "duplicate insertion must not cause any decision POST"
        );
        assert!(
            captured
                .iter()
                .all(|request| !request.request_line.contains("/collision-decision")),
            "the bounded listener saw no decision for a rejected insertion"
        );
    }

    #[tokio::test]
    async fn collision_cap_is_bounded_and_stale_discard_never_removes_newer() {
        let (base, server, watch_start) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        let (client, epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let handles: Vec<String> = (0..MAX_PENDING_COLLISIONS + 2)
            .map(|index| format!("cap-handle-{index:03}"))
            .collect();
        {
            let mut injected = manager
                .collision_handle_override
                .lock()
                .expect("collision handle override lock");
            *injected = Some(handles.iter().cloned().collect());
        }
        let challenge = CollisionChallenge {
            decision_id: COLLISION_TEST_ID.to_string(),
            filename: "cap.iso".to_string(),
        };
        for _ in &handles {
            manager
                .store_collision(&client, epoch, &challenge, false)
                .expect("retain collision under the cap");
        }

        {
            let state = manager.state.lock().expect("state lock");
            assert_eq!(state.collisions.len(), MAX_PENDING_COLLISIONS);
            assert!(
                !state.collisions.contains_key(&handles[0])
                    && !state.collisions.contains_key(&handles[1]),
                "the two oldest handles are evicted at the cap"
            );
            assert!(
                state.collisions.contains_key(&handles[2])
                    && state.collisions.contains_key(&handles[handles.len() - 1]),
                "the newest handles are retained at the cap"
            );
        }

        // A delayed discard for an evicted old handle is a no-op and cannot
        // remove any newer retained handle.
        manager
            .discard_download_collision(&handles[0])
            .expect("evicted handle discard is a no-op");
        assert!(manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .contains_key(&handles[2]));
        manager
            .discard_download_collision(&handles[2])
            .expect("current oldest handle can still be discarded");
        assert!(!manager
            .state
            .lock()
            .expect("state lock")
            .collisions
            .contains_key(&handles[2]));

        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            1,
            "cap maintenance and discard must never send a request"
        );
    }

    #[tokio::test]
    async fn collision_exhausted_sequence_while_full_leaves_registry_untouched() {
        let (base, server, watch_start) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);
        let manager = ConnectionManager::default();
        let (client, epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let handles: Vec<String> = (0..MAX_PENDING_COLLISIONS)
            .map(|index| format!("seq-full-{index:03}"))
            .collect();
        {
            let mut injected = manager
                .collision_handle_override
                .lock()
                .expect("collision handle override lock");
            *injected = Some(handles.iter().cloned().collect());
        }
        let challenge = CollisionChallenge {
            decision_id: COLLISION_TEST_ID.to_string(),
            filename: "full.iso".to_string(),
        };
        for _ in &handles {
            manager
                .store_collision(&client, epoch, &challenge, false)
                .expect("fill registry to the cap");
        }
        // Exhaust the insertion order while the registry is full. The next
        // insertion must fail closed before any eviction.
        let before: std::collections::HashSet<String> = {
            let mut state = manager.state.lock().expect("state lock");
            state.collision_seq = u64::MAX;
            state.collisions.keys().cloned().collect()
        };
        assert_eq!(before.len(), MAX_PENDING_COLLISIONS);
        {
            let mut injected = manager
                .collision_handle_override
                .lock()
                .expect("collision handle override lock");
            *injected = Some(vec!["seq-exhausted".to_string()].into_iter().collect());
        }
        assert_eq!(
            manager
                .store_collision(&client, epoch, &challenge, false)
                .expect_err("exhausted sequence must fail closed"),
            BridgeError::State
        );
        {
            let state = manager.state.lock().expect("state lock");
            assert_eq!(
                state.collision_seq,
                u64::MAX,
                "a failed insertion must not advance the sequence"
            );
            assert_eq!(
                state.collisions.len(),
                MAX_PENDING_COLLISIONS,
                "an exhausted sequence while full must not evict"
            );
            let after: std::collections::HashSet<String> =
                state.collisions.keys().cloned().collect();
            assert_eq!(after, before, "all full-registry handles must be untouched");
            assert!(
                !state.collisions.contains_key("seq-exhausted"),
                "the rejected handle must never be retained"
            );
        }

        watch_start.send(()).expect("start bounded watch");
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            1,
            "sequence exhaustion must never send a request"
        );
        assert!(
            captured
                .iter()
                .all(|request| !request.request_line.contains("/collision-decision")),
            "the bounded listener saw no decision for an exhausted sequence"
        );
    }

    #[tokio::test]
    async fn collision_handle_is_stale_after_reconnect_and_sends_nothing() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        manager.disconnect();

        let err = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect_err("stale handle");
        assert_eq!(err, BridgeError::CollisionStale);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            2,
            "a stale decision must never reach a replacement daemon"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collision_decision_reply_after_reconnect_is_ambiguous_and_not_retried() {
        let body = r#"{"status":"queued","id":"q-old","filename":"file.iso"}"#.to_string();
        let (base, server, started, release) = collision_test_spawn_gated_decision(body);
        let manager = Arc::new(ConnectionManager::default());
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let worker_manager = Arc::clone(&manager);
        let worker = tokio::spawn(async move {
            worker_manager
                .resolve_download_collision(&handle, CollisionAction::Replace)
                .await
        });
        started
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("decision POST must be in flight");

        // The POST is already on the wire; reconnect cannot cancel it. Its
        // late reply must be reported as ambiguous, not success, and must not
        // be retried on the replacement connection.
        manager.disconnect();
        release.send(()).expect("release decision response");

        let result = worker.await.expect("decision task");
        assert_eq!(
            result.expect_err("in-flight reply after reconnect must be ambiguous"),
            BridgeError::CollisionUnconfirmed
        );
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3, "the late reply must not trigger a retry");
        assert!(captured[2]
            .request_line
            .starts_with("POST /collision-decision "));
    }

    #[tokio::test]
    async fn collision_decision_one_use_under_concurrent_calls() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-1","filename":"file.iso"}"#.to_string(),
            ),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let (first, second) = tokio::join!(
            manager.resolve_download_collision(&handle, CollisionAction::DownloadAnyway),
            manager.resolve_download_collision(&handle, CollisionAction::Replace),
        );
        let mut accepted = 0;
        let mut stale = 0;
        for result in [first, second] {
            match result {
                Ok(_) => accepted += 1,
                Err(BridgeError::CollisionStale) => stale += 1,
                Err(error) => panic!("unexpected collision error: {error:?}"),
            }
        }
        assert_eq!(accepted, 1);
        assert_eq!(stale, 1);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "only one decision POST may leave for a one-use handle"
        );
    }

    #[tokio::test]
    async fn collision_lost_decision_response_is_unconfirmed_and_never_retried() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            ("DROP", String::new()),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let err = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect_err("lost response");
        assert_eq!(err, BridgeError::CollisionUnconfirmed);

        let stale = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect_err("no retry");
        assert_eq!(stale, BridgeError::CollisionStale);

        let captured = server.join().expect("server thread panicked");
        assert_eq!(
            captured.len(),
            3,
            "an ambiguous decision POST must never be retried"
        );
    }

    #[tokio::test]
    async fn collision_daemon_404_is_stale_and_never_retried() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            ("404 Not Found", "Collision decision not found".to_string()),
        ]);
        let manager = ConnectionManager::default();
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", false)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let stale = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect_err("daemon 404 is stale");
        assert_eq!(stale, BridgeError::CollisionStale);

        let again = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect_err("one-use");
        assert_eq!(again, BridgeError::CollisionStale);
        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 3, "a stale decision must never be retried");
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn collision_decision_preserves_requested_hash_intent() {
        let root = fresh_dir("collision-hash");
        let item = r#"{"id":"q-hash","url":"https://dl.example.test/file.iso","filename":"file.iso","total_size":3,"downloaded":0,"progress":0.0,"speed":0.0,"status":"queued","eta":-1,"added_at":77}"#;
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("409 Conflict", collision_test_add_body("file.iso")),
            (
                "200 OK",
                r#"{"status":"queued","id":"q-hash","filename":"file.iso"}"#.to_string(),
            ),
            ("200 OK", item.to_string()),
            // The background hash worker reconciles the newly bound intent
            // against one authoritative /list before it can exit.
            ("200 OK", RATE_TEST_LIST.to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .hashes
            .ensure_loaded(&root)
            .expect("load hash state");
        let (_client, _epoch) = install_rate_test_managed(&manager, &base, 4242).await;
        let receipt = manager
            .add_download_with_options("https://dl.example.test/file.iso", true)
            .await
            .expect("collision add");
        let handle = receipt.collision.expect("challenge").handle;

        let decision = manager
            .resolve_download_collision(&handle, CollisionAction::Replace)
            .await
            .expect("decision");
        assert_eq!(decision.status, CollisionDecisionStatus::Queued);
        assert_eq!(decision.hash_recorded, Some(true));

        let captured = server.join().expect("server thread panicked");
        assert_eq!(captured.len(), 5);
        manager.hashes.cancel_current();
        remove_all_best_effort(&root);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stale_manual_snapshot_binding_rejects_before_post() {
        let (base_a, server_a) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
        ]);
        let (base_b, server_b, watch_tx) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);

        let manager = ConnectionManager::default();
        manager
            .connect(&base_a, "test-token")
            .await
            .expect("connect listener A");
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener A");
        let binding_a = manager
            .bind_queue_snapshot(snapshot_a.epoch)
            .expect("current manual snapshot binds");
        assert!(matches!(binding_a.mode, ActiveConnection::Manual));
        assert_eq!(binding_a.epoch, snapshot_a.epoch);
        {
            let state = manager.state.lock().expect("state lock");
            let active = state.manual.as_ref().expect("manual client retained");
            assert!(
                Arc::ptr_eq(&binding_a.client, active),
                "binding must capture the exact active client"
            );
        }

        manager
            .connect(&base_b, "test-token")
            .await
            .expect("reconnect listener B");
        assert_eq!(
            manager
                .bind_queue_snapshot(snapshot_a.epoch)
                .expect_err("stale snapshot must fail closed"),
            BridgeError::Superseded
        );
        watch_tx.send(()).expect("start bounded listener B watch");

        let captured_b = server_b.join().expect("listener B thread");
        assert_eq!(
            captured_b.len(),
            1,
            "listener B must see only its reconnect /list, never a stale POST"
        );
        assert_eq!(rate_test_path(&captured_b[0]), "/list");
        let captured_a = server_a.join().expect("listener A thread");
        assert_eq!(
            captured_a.len(),
            2,
            "listener A saw only connect and snapshot /list"
        );
        assert!(captured_a
            .iter()
            .all(|request| request.request_line.starts_with("GET /list ")));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn managed_snapshot_cannot_bind_or_dispatch_to_reconnected_listener() {
        let (base_a, server_a) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
        ]);
        let (base_b, server_b, watch_tx) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);

        let manager = ConnectionManager::default();
        let (client_a, _epoch_a) = install_rate_test_managed(&manager, &base_a, 41_001).await;
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on managed listener A");
        let binding_a = manager
            .bind_queue_snapshot(snapshot_a.epoch)
            .expect("current managed snapshot binds");
        assert!(matches!(binding_a.mode, ActiveConnection::Managed));
        assert!(
            Arc::ptr_eq(&binding_a.client, &client_a),
            "binding must capture the exact managed client Arc"
        );

        manager.disconnect();
        let (_client_b, _epoch_b) = install_rate_test_managed(&manager, &base_b, 41_002).await;
        assert_eq!(
            manager
                .bind_queue_snapshot(snapshot_a.epoch)
                .expect_err("old managed snapshot must fail closed"),
            BridgeError::Superseded
        );
        watch_tx.send(()).expect("start bounded listener B watch");

        let captured_b = server_b.join().expect("listener B thread");
        assert_eq!(
            captured_b.len(),
            1,
            "replacement listener B must see only its client /list, never a POST"
        );
        assert_eq!(rate_test_path(&captured_b[0]), "/list");
        let captured_a = server_a.join().expect("listener A thread");
        assert_eq!(captured_a.len(), 2);
        assert!(captured_a
            .iter()
            .all(|request| request.request_line.starts_with("GET /list ")));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn switch_after_snapshot_capture_still_sends_to_old_listener_a() {
        let (base_a, server_a) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
            (
                "200 OK",
                r#"{"status":"pause_requested","id":"old-a"}"#.to_string(),
            ),
        ]);
        let (base_b, server_b, watch_tx) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);

        let manager = ConnectionManager::default();
        manager
            .connect(&base_a, "test-token")
            .await
            .expect("connect listener A");
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener A");
        let binding = manager
            .bind_queue_snapshot(snapshot_a.epoch)
            .expect("capture listener A binding");

        manager
            .connect(&base_b, "test-token")
            .await
            .expect("switch to listener B");
        assert_eq!(
            binding
                .client
                .control_download(ControlAction::Pause, "old-a")
                .await,
            Ok(()),
            "the captured old client is not cancelled by the switch"
        );
        assert_eq!(
            manager
                .bind_queue_snapshot(binding.epoch)
                .expect_err("post-switch revalidation must fail"),
            BridgeError::Superseded,
            "a successful old-daemon reply must not classify as current on B"
        );
        watch_tx.send(()).expect("start bounded listener B watch");

        let captured_a = server_a.join().expect("listener A thread");
        assert_eq!(captured_a.len(), 3);
        assert_eq!(rate_test_path(&captured_a[2]), "/pause?id=old-a");
        let captured_b = server_b.join().expect("listener B thread");
        assert_eq!(
            captured_b.len(),
            1,
            "listener B must not receive the old captured client's POST"
        );
        assert_eq!(rate_test_path(&captured_b[0]), "/list");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn switch_after_capture_preserves_ambiguous_old_listener_failure() {
        let (base_a, server_a) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("DROP", String::new()),
        ]);
        let (base_b, server_b, watch_tx) =
            rate_test_spawn_scripted_watching(vec![("200 OK", RATE_TEST_LIST.to_string())]);

        let manager = ConnectionManager::default();
        manager
            .connect(&base_a, "test-token")
            .await
            .expect("connect listener A");
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener A");
        let binding = manager
            .bind_queue_snapshot(snapshot_a.epoch)
            .expect("capture listener A binding");

        manager
            .connect(&base_b, "test-token")
            .await
            .expect("switch to listener B");
        let error = binding
            .client
            .control_download(ControlAction::Pause, "ambiguous-old-a")
            .await
            .expect_err("closed reply is an ambiguous transport failure");
        assert_eq!(error, ConnectError::Network);
        assert_eq!(
            BridgeError::from(error),
            BridgeError::Network,
            "a failure from the old daemon must stay ambiguous, not become Superseded"
        );
        assert_eq!(
            manager
                .bind_queue_snapshot(binding.epoch)
                .expect_err("binding is stale after switch"),
            BridgeError::Superseded
        );
        watch_tx.send(()).expect("start bounded listener B watch");

        let captured_a = server_a.join().expect("listener A thread");
        assert_eq!(captured_a.len(), 3);
        assert_eq!(rate_test_path(&captured_a[2]), "/pause?id=ambiguous-old-a");
        let captured_b = server_b.join().expect("listener B thread");
        assert_eq!(captured_b.len(), 1);
        assert_eq!(rate_test_path(&captured_b[0]), "/list");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn snapshot_binding_uses_backend_epoch_not_frontend_subscription_counter() {
        let (base, server) = rate_test_spawn_scripted(vec![
            ("200 OK", RATE_TEST_LIST.to_string()),
            ("200 OK", RATE_TEST_LIST.to_string()),
        ]);
        let manager = ConnectionManager::default();
        manager
            .connect(&base, "test-token")
            .await
            .expect("connect listener");
        let snapshot = manager.list_downloads_snapshot().await.expect("snapshot");
        let backend_epoch = manager.state.lock().expect("state lock").epoch;
        assert_eq!(
            snapshot.epoch, backend_epoch,
            "QueueSnapshotDto.epoch must be the Rust connection epoch"
        );
        let binding = manager
            .bind_queue_snapshot(snapshot.epoch)
            .expect("backend snapshot epoch binds");
        assert_eq!(binding.epoch, backend_epoch);
        let debug = format!("{binding:?}");
        assert!(!debug.contains("test-token"), "binding Debug leaked token");
        assert!(!debug.contains(&base), "binding Debug leaked endpoint");

        let frontend_subscription_epoch = snapshot.epoch.wrapping_add(1);
        assert_eq!(
            manager
                .bind_queue_snapshot(frontend_subscription_epoch)
                .expect_err("frontend subscription epoch is not a backend epoch"),
            BridgeError::Superseded
        );

        let captured = server.join().expect("server thread");
        assert_eq!(captured.len(), 2);
        assert!(captured
            .iter()
            .all(|request| request.request_line.starts_with("GET /list ")));
        manager.disconnect();
    }

    // Dedicated loopback helper for queue-pause binding tests. It is kept
    // separate from the older shared scripted helpers so their existing test
    // behavior is not changed, while every read/write/accept/watch here is
    // bounded by a total deadline and a byte cap, and cleanup is panic-safe.
    use std::sync::atomic::AtomicBool;
    #[cfg(target_os = "linux")]
    use std::sync::atomic::AtomicUsize;

    const PAUSE_TEST_IO_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
    const PAUSE_TEST_WATCH_WINDOW: std::time::Duration = std::time::Duration::from_millis(300);
    const PAUSE_TEST_HEAD_CAP: usize = 64 * 1024;
    const PAUSE_TEST_BODY_CAP: usize = 1024 * 1024;
    const PAUSE_TEST_POLL: std::time::Duration = std::time::Duration::from_millis(20);

    enum PauseTestStep {
        Reply {
            status_line: &'static str,
            body: String,
        },
        #[cfg(target_os = "linux")]
        Gated {
            status_line: &'static str,
            body: String,
            observed: mpsc::SyncSender<()>,
            release: mpsc::Receiver<()>,
        },
    }

    fn pause_test_reply(status_line: &'static str, body: &str) -> PauseTestStep {
        PauseTestStep::Reply {
            status_line,
            body: body.to_string(),
        }
    }

    fn pause_test_remaining(
        deadline: std::time::Instant,
        context: &str,
    ) -> Result<std::time::Duration, String> {
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            Err(format!("{context} exceeded its total deadline"))
        } else {
            Ok(remaining)
        }
    }

    fn pause_test_is_stopped(stop: &AtomicBool) -> bool {
        stop.load(Ordering::SeqCst)
    }

    fn pause_test_accept(
        listener: &TcpListener,
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<Option<TcpStream>, String> {
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("nonblocking listener failed: {error}"))?;
        loop {
            if pause_test_is_stopped(stop) {
                return Ok(None);
            }
            let remaining = pause_test_remaining(deadline, "listener accept")?;
            match listener.accept() {
                Ok((stream, _)) => {
                    stream
                        .set_nonblocking(false)
                        .map_err(|error| format!("blocking stream failed: {error}"))?;
                    return Ok(Some(stream));
                }
                Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::cmp::min(PAUSE_TEST_POLL, remaining));
                }
                Err(error) => return Err(format!("accept failed: {error}")),
            }
        }
    }

    fn pause_test_accept_watch(
        listener: &TcpListener,
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<Option<TcpStream>, String> {
        listener
            .set_nonblocking(true)
            .map_err(|error| format!("nonblocking listener failed: {error}"))?;
        loop {
            if pause_test_is_stopped(stop) {
                return Ok(None);
            }
            if std::time::Instant::now() >= deadline {
                return Ok(None);
            }
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            match listener.accept() {
                Ok((stream, _)) => {
                    stream
                        .set_nonblocking(false)
                        .map_err(|error| format!("blocking stream failed: {error}"))?;
                    return Ok(Some(stream));
                }
                Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(std::cmp::min(PAUSE_TEST_POLL, remaining));
                }
                Err(error) => return Err(format!("accept failed: {error}")),
            }
        }
    }

    fn pause_test_read(
        stream: &mut TcpStream,
        buffer: &mut [u8],
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<Option<usize>, String> {
        loop {
            if pause_test_is_stopped(stop) {
                return Err("listener stopped while reading".to_string());
            }
            let remaining = pause_test_remaining(deadline, "listener read")?;
            stream
                .set_read_timeout(Some(std::cmp::min(remaining, PAUSE_TEST_POLL)))
                .map_err(|error| format!("set read timeout failed: {error}"))?;
            match stream.read(buffer) {
                Ok(0) => return Ok(None),
                Ok(count) => return Ok(Some(count)),
                Err(ref error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(error) => return Err(format!("listener read failed: {error}")),
            }
        }
    }

    fn pause_test_capture(
        stream: &mut TcpStream,
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<RateTestCaptured, String> {
        let mut head = Vec::new();
        let mut buffer = [0u8; 4096];
        while !head.windows(4).any(|window| window == b"\r\n\r\n") {
            let Some(count) = pause_test_read(stream, &mut buffer, deadline, stop)? else {
                break;
            };
            if head.len() + count > PAUSE_TEST_HEAD_CAP {
                return Err("listener request head exceeded byte cap".to_string());
            }
            head.extend_from_slice(&buffer[..count]);
        }
        let head_text = String::from_utf8_lossy(&head).to_string();
        let head_end = head_text
            .find("\r\n\r\n")
            .map(|index| index + 4)
            .unwrap_or(head_text.len());
        let content_length: usize = head_text
            .get(..head_end)
            .unwrap_or_default()
            .split("\r\n")
            .skip(1)
            .filter_map(|line| line.split_once(':'))
            .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
            .and_then(|(_, value)| value.trim().parse().ok())
            .unwrap_or(0);
        if content_length > PAUSE_TEST_BODY_CAP {
            return Err("listener request body exceeded byte cap".to_string());
        }
        let mut remaining = content_length.saturating_sub(head_text.len().saturating_sub(head_end));
        let mut body_bytes = head
            .get(head_end..)
            .map(|tail| tail.to_vec())
            .unwrap_or_default();
        while remaining > 0 {
            let Some(count) = pause_test_read(stream, &mut buffer, deadline, stop)? else {
                break;
            };
            if body_bytes.len() + count > PAUSE_TEST_BODY_CAP {
                return Err("listener request body exceeded byte cap".to_string());
            }
            body_bytes.extend_from_slice(&buffer[..count]);
            remaining = remaining.saturating_sub(count);
        }
        let request_line = head_text
            .get(..head_end)
            .unwrap_or_default()
            .split("\r\n")
            .next()
            .unwrap_or_default()
            .trim()
            .to_string();
        Ok(RateTestCaptured {
            request_line,
            body: String::from_utf8_lossy(&body_bytes).to_string(),
        })
    }

    fn pause_test_write_response(
        stream: &mut TcpStream,
        status_line: &str,
        body: &str,
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        let response = format!(
            "HTTP/1.1 {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
            status_line,
            body.len(),
            body
        );
        let bytes = response.as_bytes();
        let mut written = 0;
        while written < bytes.len() {
            if pause_test_is_stopped(stop) {
                return Err("listener stopped while writing".to_string());
            }
            let remaining = pause_test_remaining(deadline, "listener write")?;
            stream
                .set_write_timeout(Some(std::cmp::min(remaining, PAUSE_TEST_POLL)))
                .map_err(|error| format!("set write timeout failed: {error}"))?;
            match stream.write(&bytes[written..]) {
                Ok(0) => return Err("listener write made no progress".to_string()),
                Ok(count) => written += count,
                Err(ref error)
                    if error.kind() == std::io::ErrorKind::WouldBlock
                        || error.kind() == std::io::ErrorKind::TimedOut =>
                {
                    continue;
                }
                Err(error) => return Err(format!("listener write failed: {error}")),
            }
        }
        stream
            .flush()
            .map_err(|error| format!("listener flush failed: {error}"))
    }

    fn pause_test_wait_signal(
        receiver: &mpsc::Receiver<()>,
        deadline: std::time::Instant,
        stop: &AtomicBool,
    ) -> Result<bool, String> {
        loop {
            if pause_test_is_stopped(stop) {
                return Ok(false);
            }
            let remaining = pause_test_remaining(deadline, "listener signal wait")?;
            match receiver.recv_timeout(std::cmp::min(remaining, PAUSE_TEST_POLL)) {
                Ok(()) => return Ok(true),
                Err(mpsc::RecvTimeoutError::Timeout) => {}
                Err(mpsc::RecvTimeoutError::Disconnected) => {
                    return Err("listener signal sender was dropped".to_string());
                }
            }
        }
    }

    fn pause_test_watch_bounded(
        listener: &TcpListener,
        captured: &mut Vec<RateTestCaptured>,
        stop: &AtomicBool,
    ) -> Result<(), String> {
        let deadline = std::time::Instant::now() + PAUSE_TEST_WATCH_WINDOW;
        loop {
            if pause_test_is_stopped(stop) {
                break;
            }
            let Some(mut stream) = pause_test_accept_watch(listener, deadline, stop)? else {
                break;
            };
            match pause_test_capture(&mut stream, deadline, stop) {
                Ok(request) => captured.push(request),
                Err(error) => {
                    if pause_test_is_stopped(stop) {
                        break;
                    }
                    return Err(error);
                }
            }
            let _ = pause_test_write_response(
                &mut stream,
                "500 Internal Server Error",
                "{}",
                deadline,
                stop,
            );
        }
        Ok(())
    }

    struct PauseTestServer {
        base: String,
        stop: Arc<AtomicBool>,
        watch_tx: Option<mpsc::SyncSender<()>>,
        completion: mpsc::Receiver<Result<Vec<RateTestCaptured>, String>>,
        worker: Option<thread::JoinHandle<()>>,
        #[cfg(target_os = "linux")]
        captured_count: Arc<AtomicUsize>,
    }

    fn pause_test_spawn_scripted(steps: Vec<PauseTestStep>) -> PauseTestServer {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let (watch_tx, watch_rx) = mpsc::sync_channel(1);
        let (completion_tx, completion_rx) = mpsc::sync_channel(1);
        let stop = Arc::new(AtomicBool::new(false));
        #[cfg(target_os = "linux")]
        let captured_count = Arc::new(AtomicUsize::new(0));
        let stop_worker = Arc::clone(&stop);
        #[cfg(target_os = "linux")]
        let count_worker = Arc::clone(&captured_count);
        let worker = thread::spawn(move || {
            let result = (|| -> Result<Vec<RateTestCaptured>, String> {
                let mut captured = Vec::with_capacity(steps.len() + 1);
                let io_deadline = std::time::Instant::now() + PAUSE_TEST_IO_DEADLINE;
                for step in steps {
                    let Some(mut stream) = pause_test_accept(&listener, io_deadline, &stop_worker)?
                    else {
                        return Ok(captured);
                    };
                    captured.push(pause_test_capture(&mut stream, io_deadline, &stop_worker)?);
                    #[cfg(target_os = "linux")]
                    count_worker.fetch_add(1, Ordering::SeqCst);
                    match step {
                        PauseTestStep::Reply { status_line, body } => {
                            if status_line != "DROP" {
                                pause_test_write_response(
                                    &mut stream,
                                    status_line,
                                    &body,
                                    io_deadline,
                                    &stop_worker,
                                )?;
                            }
                        }
                        #[cfg(target_os = "linux")]
                        PauseTestStep::Gated {
                            status_line,
                            body,
                            observed,
                            release,
                        } => {
                            observed
                                .try_send(())
                                .map_err(|_| "gated reply observer dropped".to_string())?;
                            if !pause_test_wait_signal(&release, io_deadline, &stop_worker)? {
                                return Ok(captured);
                            }
                            if status_line != "DROP" {
                                pause_test_write_response(
                                    &mut stream,
                                    status_line,
                                    &body,
                                    io_deadline,
                                    &stop_worker,
                                )?;
                            }
                        }
                    }
                }
                let watch_deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                if !pause_test_wait_signal(&watch_rx, watch_deadline, &stop_worker)? {
                    return Ok(captured);
                }
                pause_test_watch_bounded(&listener, &mut captured, &stop_worker)?;
                Ok(captured)
            })();
            let _ = completion_tx.try_send(result);
        });
        PauseTestServer {
            base: format!("http://{addr}"),
            stop,
            watch_tx: Some(watch_tx),
            completion: completion_rx,
            worker: Some(worker),
            #[cfg(target_os = "linux")]
            captured_count,
        }
    }

    impl PauseTestServer {
        fn base(&self) -> &str {
            &self.base
        }

        #[cfg(target_os = "linux")]
        fn captured_count(&self) -> usize {
            self.captured_count.load(Ordering::SeqCst)
        }

        fn join_after_completion(&mut self, context: &str) {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while self
                .worker
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
                && std::time::Instant::now() < deadline
            {
                thread::sleep(std::time::Duration::from_millis(5));
            }
            let Some(worker) = self.worker.take() else {
                return;
            };
            if worker.is_finished() {
                if worker.join().is_err() {
                    panic!("listener worker panicked during {context}");
                }
            } else {
                drop(worker);
                panic!("listener worker did not finish; refusing unbounded join during {context}");
            }
        }

        fn finish(mut self) -> Vec<RateTestCaptured> {
            assert!(
                self.watch_tx
                    .take()
                    .is_some_and(|watch| watch.try_send(()).is_ok()),
                "failed to start bounded listener watch"
            );
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            let result = loop {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    panic!("listener worker completion timed out");
                }
                match self
                    .completion
                    .recv_timeout(std::cmp::min(remaining, PAUSE_TEST_POLL))
                {
                    Ok(result) => break result,
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        panic!("listener worker exited without completion")
                    }
                }
            };
            self.join_after_completion("finish");
            result.unwrap_or_else(|error| panic!("listener worker failed: {error}"))
        }
    }

    impl Drop for PauseTestServer {
        fn drop(&mut self) {
            self.stop.store(true, Ordering::SeqCst);
            self.watch_tx.take();
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            while self
                .worker
                .as_ref()
                .is_some_and(|worker| !worker.is_finished())
                && std::time::Instant::now() < deadline
            {
                thread::sleep(std::time::Duration::from_millis(5));
            }
            if let Some(worker) = self.worker.take() {
                if worker.is_finished() {
                    let _ = worker.join();
                } else {
                    drop(worker);
                }
            }
        }
    }

    fn pause_test_is_list_only(captured: &RateTestCaptured) -> bool {
        captured.request_line.starts_with("GET /list ")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pause_from_queue_snapshot_acknowledges_exact_pause_id_on_current_epoch() {
        let server = pause_test_spawn_scripted(vec![
            pause_test_reply("200 OK", RATE_TEST_LIST),
            pause_test_reply("200 OK", RATE_TEST_LIST),
            pause_test_reply(
                "200 OK",
                r#"{"status":"pause_requested","id":"selected-a"}"#,
            ),
        ]);
        let manager = ConnectionManager::default();
        manager
            .connect(server.base(), "test-token")
            .await
            .expect("connect listener");
        let snapshot = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener");
        manager
            .pause_from_queue_snapshot(snapshot.epoch, "selected-a")
            .await
            .expect("current epoch exact pause ack must succeed");

        let captured = server.finish();
        assert_eq!(
            captured.len(),
            3,
            "exact success must send connect, snapshot, and pause"
        );
        assert!(
            pause_test_is_list_only(&captured[0]),
            "first request must be GET /list"
        );
        assert!(
            pause_test_is_list_only(&captured[1]),
            "second request must be GET /list"
        );
        assert!(
            captured[2].request_line.starts_with("POST "),
            "third request must be POST"
        );
        assert!(
            rate_test_path(&captured[2]) == "/pause?id=selected-a",
            "pause POST target must carry exactly the acknowledged id"
        );
        manager.disconnect();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pause_from_queue_snapshot_stale_before_capture_sends_no_post_to_either_listener() {
        let server_a = pause_test_spawn_scripted(vec![
            pause_test_reply("200 OK", RATE_TEST_LIST),
            pause_test_reply("200 OK", RATE_TEST_LIST),
        ]);
        let server_b = pause_test_spawn_scripted(vec![pause_test_reply("200 OK", RATE_TEST_LIST)]);
        let manager = ConnectionManager::default();
        manager
            .connect(server_a.base(), "test-token")
            .await
            .expect("connect listener A");
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener A");
        manager
            .connect(server_b.base(), "test-token")
            .await
            .expect("reconnect listener B");

        assert_eq!(
            manager
                .pause_from_queue_snapshot(snapshot_a.epoch, "stale-a")
                .await,
            Err(BridgeError::Superseded),
            "an epoch-only snapshot from listener A is stale after reconnect to B"
        );
        let captured_a = server_a.finish();
        let captured_b = server_b.finish();
        assert_eq!(
            captured_a.len(),
            2,
            "listener A saw only connect and snapshot /list"
        );
        assert!(
            captured_a.iter().all(pause_test_is_list_only),
            "stale snapshot must not send a POST to listener A"
        );
        assert_eq!(
            captured_b.len(),
            1,
            "listener B saw only its reconnect /list"
        );
        assert!(
            pause_test_is_list_only(&captured_b[0]),
            "reconnect listener B must not receive the stale POST"
        );
        manager.disconnect();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pause_from_queue_snapshot_capture_then_reconnect_posts_only_to_old_listener() {
        let server_a = pause_test_spawn_scripted(vec![
            pause_test_reply("200 OK", RATE_TEST_LIST),
            pause_test_reply("200 OK", RATE_TEST_LIST),
            pause_test_reply(
                "200 OK",
                r#"{"status":"pause_requested","id":"captured-a"}"#,
            ),
        ]);
        let server_b = pause_test_spawn_scripted(vec![pause_test_reply("200 OK", RATE_TEST_LIST)]);
        let manager = Arc::new(ConnectionManager::default());
        manager
            .connect(server_a.base(), "test-token")
            .await
            .expect("connect listener A");
        let snapshot_a = manager
            .list_downloads_snapshot()
            .await
            .expect("snapshot on listener A");
        let (entered_rx, release_tx) = manager.queue_pause_send_pause.arm();
        let pause = tokio::spawn({
            let manager = Arc::clone(&manager);
            async move {
                // Epoch-only binding: it fences the connection epoch but does
                // not generate or protect download ids across a reconnect.
                manager
                    .pause_from_queue_snapshot(snapshot_a.epoch, "captured-a")
                    .await
            }
        });
        entered_rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("future pause implementation must call queue_pause_send_pause after bind");
        assert_eq!(
            server_a.captured_count(),
            2,
            "seam must be reached after bind and before the POST; reaching it after POST would permit false ordering"
        );
        assert!(
            !pause.is_finished(),
            "pause must remain blocked at the seam until explicitly released"
        );

        manager
            .connect(server_b.base(), "test-token")
            .await
            .expect("reconnect listener B acknowledgement");
        assert_eq!(
            server_b.captured_count(),
            1,
            "reconnect acknowledgement must follow listener B's /list capture"
        );
        release_tx.send(()).expect("explicitly release pause send");
        let result = tokio::time::timeout(std::time::Duration::from_secs(15), pause)
            .await
            .expect("pause task must finish within bounded window")
            .expect("pause task");
        manager.queue_pause_send_pause.clear();

        assert_eq!(
            result,
            Err(BridgeError::Superseded),
            "listener A's success must not surface on listener B's epoch"
        );
        let captured_a = server_a.finish();
        let captured_b = server_b.finish();
        assert_eq!(
            captured_a.len(),
            3,
            "listener A must capture the old POST exactly once"
        );
        assert!(
            pause_test_is_list_only(&captured_a[0]),
            "listener A first request must be GET /list"
        );
        assert!(
            pause_test_is_list_only(&captured_a[1]),
            "listener A second request must be GET /list"
        );
        assert!(
            captured_a[2].request_line.starts_with("POST "),
            "listener A third request must be POST"
        );
        assert!(
            rate_test_path(&captured_a[2]) == "/pause?id=captured-a",
            "captured old client must send the exact selected pause id"
        );
        assert_eq!(
            captured_b.len(),
            1,
            "listener B must see only its reconnect /list"
        );
        assert!(
            pause_test_is_list_only(&captured_b[0]),
            "listener B must not receive the old captured client's POST"
        );
        manager.disconnect();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_after_actual_reservation_cannot_retarget_operation_to_replacement() {
        // The worker reserves the QueueSnapshotBinding atomically before
        // invoking this operation. Reconnecting after the reservation must not
        // substitute the replacement client for the captured old client; this
        // proves local binding, not physical daemon pinning or server effects.
        struct ReleaseOnSuccessOnly {
            sender: Option<tokio::sync::oneshot::Sender<()>>,
        }

        impl ReleaseOnSuccessOnly {
            fn new(sender: tokio::sync::oneshot::Sender<()>) -> Self {
                Self {
                    sender: Some(sender),
                }
            }

            fn release(&mut self, context: &str) {
                let sender = self
                    .sender
                    .take()
                    .unwrap_or_else(|| panic!("{context}: release already signalled"));
                sender
                    .send(())
                    .unwrap_or_else(|_| panic!("{context}: release receiver was dropped"));
            }
        }

        impl Drop for ReleaseOnSuccessOnly {
            fn drop(&mut self) {
                // Failure/cleanup while the release is still held closes the
                // channel without releasing the operation, so it must not
                // dispatch. This cannot undo a release already signalled, a
                // request that was already sent before cleanup began, or any
                // network activity after a panic; abort/Drop are best effort
                // and a bounded test-process timeout remains required.
                let _ = self.sender.take();
            }
        }

        struct WorkerGuard {
            worker: Option<QueueMutationWorker>,
        }

        impl WorkerGuard {
            fn new(worker: QueueMutationWorker) -> Self {
                Self {
                    worker: Some(worker),
                }
            }

            fn abort(&mut self) {
                if let Some(worker) = self.worker.as_ref() {
                    worker.abort();
                }
            }

            async fn abort_and_join_bounded(&mut self, deadline: Instant, context: &str) {
                self.abort();
                let waited = match self.worker.as_mut() {
                    Some(worker) => {
                        tokio::time::timeout_at(
                            tokio::time::Instant::from_std(deadline),
                            worker.join(),
                        )
                        .await
                    }
                    None => return,
                };
                self.worker.take();
                if waited.is_err() {
                    panic!(
                        "{context}: aborted worker did not join within the shared bounded scenario deadline; \
                         Tokio abort is best effort, does not undo a request already sent, cannot guarantee \
                         no network after panic, and may not stop stuck blocking work; a bounded \
                         test-process timeout remains required"
                    );
                }
            }

            async fn join_bounded(
                &mut self,
                deadline: Instant,
                context: &str,
            ) -> Result<(), tokio::task::JoinError> {
                let waited = {
                    let worker = self.worker.as_mut().expect("worker already joined");
                    tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), worker.join())
                        .await
                };
                match waited {
                    Ok(result) => {
                        self.worker.take();
                        result
                    }
                    Err(_) => {
                        self.abort();
                        panic!(
                            "{context}: worker join exceeded the shared bounded scenario deadline; \
                             Tokio abort is best effort, does not undo a request already sent, cannot \
                             guarantee no network after panic, and a bounded test-process timeout \
                             remains required for stuck blocking work"
                        );
                    }
                }
            }
        }

        impl Drop for WorkerGuard {
            fn drop(&mut self) {
                // During panic/unwind Drop cannot await a bounded join. Abort
                // is best-effort cancellation of future polling only: it does
                // not undo a request already sent, cannot guarantee no network
                // after panic, and it cannot forcibly stop a task stuck in
                // blocking work. A bounded test-process timeout remains the
                // required process-level outer bound.
                self.abort();
            }
        }

        fn scenario_remaining(deadline: Instant, context: &str) -> Result<Duration, String> {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                Err(format!(
                    "{context} exceeded the shared bounded scenario deadline"
                ))
            } else {
                Ok(remaining)
            }
        }

        fn scenario_trim_ascii(mut bytes: &[u8]) -> &[u8] {
            while let Some((first, rest)) = bytes.split_first() {
                if first.is_ascii_whitespace() {
                    bytes = rest;
                } else {
                    break;
                }
            }
            while let Some((last, rest)) = bytes.split_last() {
                if last.is_ascii_whitespace() {
                    bytes = rest;
                } else {
                    break;
                }
            }
            bytes
        }

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum ScenarioRequestKind {
            List,
            Pause,
            Other,
        }

        impl ScenarioRequestKind {
            const COUNT: usize = 3;

            fn index(self) -> usize {
                match self {
                    Self::List => 0,
                    Self::Pause => 1,
                    Self::Other => 2,
                }
            }

            fn label(self) -> &'static str {
                match self {
                    Self::List => "list",
                    Self::Pause => "pause",
                    Self::Other => "other",
                }
            }
        }

        #[derive(Clone, Copy, Default)]
        struct ScenarioCounts {
            counts: [usize; ScenarioRequestKind::COUNT],
            overflow: bool,
        }

        impl ScenarioCounts {
            fn count(&self, kind: ScenarioRequestKind) -> usize {
                self.counts[kind.index()]
            }

            fn total(&self) -> usize {
                self.counts.iter().sum()
            }

            fn summary(&self) -> String {
                format!(
                    "{}={} {}={} {}={} overflow={}",
                    ScenarioRequestKind::List.label(),
                    self.count(ScenarioRequestKind::List),
                    ScenarioRequestKind::Pause.label(),
                    self.count(ScenarioRequestKind::Pause),
                    ScenarioRequestKind::Other.label(),
                    self.count(ScenarioRequestKind::Other),
                    self.overflow
                )
            }

            fn assert_matches(&self, list: usize, pause: usize, other: usize, context: &str) {
                let summary = self.summary();
                assert_eq!(
                    self.count(ScenarioRequestKind::List),
                    list,
                    "{context}: {} count mismatch; {summary}",
                    ScenarioRequestKind::List.label()
                );
                assert_eq!(
                    self.count(ScenarioRequestKind::Pause),
                    pause,
                    "{context}: {} count mismatch; {summary}",
                    ScenarioRequestKind::Pause.label()
                );
                assert_eq!(
                    self.count(ScenarioRequestKind::Other),
                    other,
                    "{context}: {} count mismatch; {summary}",
                    ScenarioRequestKind::Other.label()
                );
                assert!(
                    !self.overflow,
                    "{context}: fixed request capture overflow is sticky; {summary}"
                );
            }
        }

        struct ScenarioCaptureState {
            counts: ScenarioCounts,
            recorded: usize,
        }

        impl ScenarioCaptureState {
            const CAPTURE_LIMIT: usize = 16;

            fn new() -> Self {
                Self {
                    counts: ScenarioCounts::default(),
                    recorded: 0,
                }
            }

            fn record(&mut self, kind: ScenarioRequestKind) -> Result<(), String> {
                if self.recorded >= Self::CAPTURE_LIMIT {
                    self.counts.overflow = true;
                    return Err(
                        "listener request capture overflowed its fixed capacity".to_string()
                    );
                }
                self.recorded += 1;
                let slot = &mut self.counts.counts[kind.index()];
                *slot = slot.saturating_add(1);
                Ok(())
            }

            fn snapshot(&self) -> ScenarioCounts {
                self.counts
            }
        }

        fn scenario_accept(
            listener: &TcpListener,
            deadline: Instant,
            stop: &AtomicBool,
        ) -> Result<Option<TcpStream>, String> {
            listener.set_nonblocking(true).map_err(|error| {
                format!("listener nonblocking setup failed: {:?}", error.kind())
            })?;
            loop {
                if pause_test_is_stopped(stop) {
                    return Ok(None);
                }
                let remaining = scenario_remaining(deadline, "listener accept")?;
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).map_err(|error| {
                            format!("listener blocking setup failed: {:?}", error.kind())
                        })?;
                        return Ok(Some(stream));
                    }
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(std::cmp::min(remaining, PAUSE_TEST_POLL));
                    }
                    Err(error) => {
                        return Err(format!("listener accept failed: {:?}", error.kind()))
                    }
                }
            }
        }

        fn scenario_read(
            stream: &mut TcpStream,
            buffer: &mut [u8],
            deadline: Instant,
            stop: &AtomicBool,
        ) -> Result<Option<usize>, String> {
            loop {
                if pause_test_is_stopped(stop) {
                    return Err("listener stopped while reading".to_string());
                }
                let remaining = scenario_remaining(deadline, "listener read")?;
                stream
                    .set_read_timeout(Some(std::cmp::min(remaining, PAUSE_TEST_POLL)))
                    .map_err(|error| {
                        format!("listener read timeout setup failed: {:?}", error.kind())
                    })?;
                match stream.read(buffer) {
                    Ok(0) => return Ok(None),
                    Ok(count) => return Ok(Some(count)),
                    Err(ref error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            || error.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(error) => return Err(format!("listener read failed: {:?}", error.kind())),
                }
            }
        }

        fn scenario_classify_request_line(line: &[u8]) -> Result<ScenarioRequestKind, String> {
            const REQUEST_LINE_CAP: usize = 512;
            if line.len() > REQUEST_LINE_CAP {
                return Err("listener request line exceeded fixed cap".to_string());
            }
            let mut fields = line.split(|byte| *byte == b' ');
            let method = fields.next().unwrap_or(b"");
            let target = fields.next().unwrap_or(b"");
            let version = fields.next().unwrap_or(b"");
            if fields.next().is_some() {
                return Ok(ScenarioRequestKind::Other);
            }
            if method == &b"GET"[..] && target == &b"/list"[..] && version == &b"HTTP/1.1"[..] {
                Ok(ScenarioRequestKind::List)
            } else if method == &b"POST"[..]
                && target == &b"/pause?id=reserved-a"[..]
                && version == &b"HTTP/1.1"[..]
            {
                Ok(ScenarioRequestKind::Pause)
            } else {
                Ok(ScenarioRequestKind::Other)
            }
        }

        fn scenario_content_length(head: &[u8], head_end: usize) -> Result<usize, String> {
            const REQUEST_BODY_CAP: usize = 16 * 1024;
            let head = head
                .get(..head_end)
                .ok_or_else(|| "invalid listener request head span".to_string())?;
            let mut lines = head.split(|byte| *byte == b'\n');
            let _ = lines.next();
            let mut content_length = 0usize;
            for raw_line in lines {
                let line = if raw_line.last() == Some(&b'\r') {
                    &raw_line[..raw_line.len() - 1]
                } else {
                    raw_line
                };
                if line.is_empty() {
                    break;
                }
                let Some(colon) = line.iter().position(|byte| *byte == b':') else {
                    continue;
                };
                let name = &line[..colon];
                if !name.eq_ignore_ascii_case(b"content-length") {
                    continue;
                }
                let value = scenario_trim_ascii(&line[colon + 1..]);
                if value.is_empty() || !value.iter().all(|byte| byte.is_ascii_digit()) {
                    return Err("invalid listener request content-length".to_string());
                }
                let mut parsed = 0usize;
                for digit in value {
                    parsed = parsed
                        .checked_mul(10)
                        .and_then(|current| current.checked_add(usize::from(*digit - b'0')))
                        .ok_or_else(|| "listener content-length overflow".to_string())?;
                    if parsed > REQUEST_BODY_CAP {
                        return Err("listener request body exceeded fixed cap".to_string());
                    }
                }
                content_length = parsed;
            }
            Ok(content_length)
        }

        fn scenario_read_request_kind(
            stream: &mut TcpStream,
            deadline: Instant,
            stop: &AtomicBool,
        ) -> Result<ScenarioRequestKind, String> {
            const REQUEST_HEAD_CAP: usize = 8 * 1024;
            const REQUEST_BODY_CAP: usize = 16 * 1024;
            let mut head = [0u8; REQUEST_HEAD_CAP];
            let mut filled = 0usize;
            let head_end = loop {
                if pause_test_is_stopped(stop) {
                    return Err("listener stopped while reading".to_string());
                }
                let remaining = scenario_remaining(deadline, "listener request head read")?;
                stream
                    .set_read_timeout(Some(std::cmp::min(remaining, PAUSE_TEST_POLL)))
                    .map_err(|error| {
                        format!("listener read timeout setup failed: {:?}", error.kind())
                    })?;
                let mut chunk = [0u8; 512];
                match stream.read(&mut chunk) {
                    Ok(0) => {
                        return Err(
                            "listener connection closed before complete request head".to_string()
                        )
                    }
                    Ok(count) => {
                        if filled + count > REQUEST_HEAD_CAP {
                            return Err("listener request head exceeded fixed cap".to_string());
                        }
                        head[filled..filled + count].copy_from_slice(&chunk[..count]);
                        filled += count;
                        if let Some(position) = head[..filled]
                            .windows(4)
                            .position(|window| window == b"\r\n\r\n")
                        {
                            break position + 4;
                        }
                    }
                    Err(ref error)
                        if error.kind() == std::io::ErrorKind::WouldBlock
                            || error.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(error) => {
                        return Err(format!("listener request read failed: {:?}", error.kind()))
                    }
                }
            };
            let line_end = head[..head_end]
                .windows(2)
                .position(|window| window == b"\r\n")
                .ok_or_else(|| {
                    "listener request head lacked request line terminator".to_string()
                })?;
            let kind = scenario_classify_request_line(&head[..line_end])?;
            let content_length = scenario_content_length(&head, head_end)?;
            let body_already_read = filled.saturating_sub(head_end);
            if body_already_read > REQUEST_BODY_CAP {
                return Err("listener request body exceeded fixed cap".to_string());
            }
            let mut remaining_body = content_length.saturating_sub(body_already_read);
            let mut discard = [0u8; 512];
            while remaining_body > 0 {
                let chunk_len = std::cmp::min(remaining_body, discard.len());
                let Some(count) = scenario_read(stream, &mut discard[..chunk_len], deadline, stop)?
                else {
                    return Err(
                        "listener connection closed before complete request body".to_string()
                    );
                };
                remaining_body -= count;
            }
            Ok(kind)
        }

        enum GuardedWaitError {
            ListenerFailure(String),
            ScenarioDeadlineExceeded,
        }

        enum GuardedWaitEvent<T> {
            Ready(T),
            Changed { closed: bool },
            Deadline,
        }

        async fn wait_guarded<F, T>(
            future: F,
            failure_rx: &mut tokio::sync::watch::Receiver<Option<String>>,
            deadline: Instant,
            context: &str,
        ) -> Result<T, GuardedWaitError>
        where
            F: Future<Output = T>,
        {
            tokio::pin!(future);
            let deadline_future =
                tokio::time::sleep_until(tokio::time::Instant::from_std(deadline));
            tokio::pin!(deadline_future);
            loop {
                if let Some(error) = failure_rx.borrow().clone() {
                    return Err(GuardedWaitError::ListenerFailure(error));
                }
                let event = tokio::select! {
                    biased;
                    result = &mut future => GuardedWaitEvent::Ready(result),
                    changed = failure_rx.changed() => GuardedWaitEvent::Changed {
                        closed: changed.is_err(),
                    },
                    _ = &mut deadline_future => GuardedWaitEvent::Deadline,
                };
                match event {
                    GuardedWaitEvent::Ready(result) => {
                        if let Some(error) = failure_rx.borrow().clone() {
                            return Err(GuardedWaitError::ListenerFailure(error));
                        }
                        return Ok(result);
                    }
                    GuardedWaitEvent::Changed { closed } => {
                        if let Some(error) = failure_rx.borrow().clone() {
                            return Err(GuardedWaitError::ListenerFailure(error));
                        }
                        if closed {
                            return Err(GuardedWaitError::ListenerFailure(format!(
                                "{context}: listener failure signal closed before explicit stop"
                            )));
                        }
                    }
                    GuardedWaitEvent::Deadline => {
                        if let Some(error) = failure_rx.borrow().clone() {
                            return Err(GuardedWaitError::ListenerFailure(error));
                        }
                        return Err(GuardedWaitError::ScenarioDeadlineExceeded);
                    }
                }
            }
        }

        struct ScenarioListener {
            base: String,
            stop: Arc<AtomicBool>,
            capture: Arc<Mutex<ScenarioCaptureState>>,
            worker: Option<thread::JoinHandle<Result<(), String>>>,
            deadline: Instant,
        }

        struct ScenarioListenerStop {
            counts: ScenarioCounts,
            joined: bool,
            worker_error: Option<String>,
        }

        impl ScenarioListener {
            fn start(
                label: &'static str,
                deadline: Instant,
                failure_tx: tokio::sync::watch::Sender<Option<String>>,
            ) -> Self {
                let listener = TcpListener::bind("127.0.0.1:0")
                    .expect("bind independent loopback scenario listener");
                listener
                    .set_nonblocking(true)
                    .expect("nonblocking independent loopback scenario listener");
                let addr = listener
                    .local_addr()
                    .expect("independent loopback scenario listener local addr");
                let stop = Arc::new(AtomicBool::new(false));
                let capture = Arc::new(Mutex::new(ScenarioCaptureState::new()));
                let stop_worker = Arc::clone(&stop);
                let capture_worker = Arc::clone(&capture);
                let worker = thread::spawn(move || -> Result<(), String> {
                    let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        (|| -> Result<(), String> {
                            loop {
                                if pause_test_is_stopped(&stop_worker) {
                                    return Ok(());
                                }
                                let Some(mut stream) =
                                    scenario_accept(&listener, deadline, &stop_worker)?
                                else {
                                    return Ok(());
                                };
                                let kind = match scenario_read_request_kind(
                                    &mut stream,
                                    deadline,
                                    &stop_worker,
                                ) {
                                    Ok(kind) => kind,
                                    Err(_) if pause_test_is_stopped(&stop_worker) => {
                                        return Ok(());
                                    }
                                    Err(error) => return Err(error),
                                };
                                {
                                    let mut guard = capture_worker
                                        .lock()
                                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                                    guard.record(kind)?;
                                }
                                let (status_line, body) = match kind {
                                    ScenarioRequestKind::List => ("200 OK", RATE_TEST_LIST),
                                    ScenarioRequestKind::Pause => (
                                        "200 OK",
                                        r#"{"status":"pause_requested","id":"reserved-a"}"#,
                                    ),
                                    ScenarioRequestKind::Other => ("400 Bad Request", "{}"),
                                };
                                if let Err(error) = pause_test_write_response(
                                    &mut stream,
                                    status_line,
                                    body,
                                    deadline,
                                    &stop_worker,
                                ) {
                                    if pause_test_is_stopped(&stop_worker) {
                                        return Ok(());
                                    }
                                    return Err(error);
                                }
                            }
                        })()
                    }))
                    .unwrap_or_else(|_| Err("listener loop panicked".to_string()));
                    let outcome = match outcome {
                        Ok(()) if !pause_test_is_stopped(&stop_worker) => {
                            Err("listener loop exited before explicit stop".to_string())
                        }
                        other => other,
                    };
                    if let Err(error) = &outcome {
                        let _ = failure_tx.send(Some(format!("{label}: {error}")));
                    }
                    outcome
                });
                Self {
                    base: format!("http://{addr}"),
                    stop,
                    capture,
                    worker: Some(worker),
                    deadline,
                }
            }

            fn base(&self) -> &str {
                &self.base
            }

            fn captured_count(&self) -> usize {
                self.counts().total()
            }

            fn counts(&self) -> ScenarioCounts {
                let guard = self
                    .capture
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.snapshot()
            }

            fn assert_alive(
                &self,
                context: &str,
                failure_rx: &tokio::sync::watch::Receiver<Option<String>>,
            ) {
                if let Some(error) = failure_rx.borrow().clone() {
                    panic!("{context}: listener reported failure: {error}");
                }
                let worker = self
                    .worker
                    .as_ref()
                    .unwrap_or_else(|| panic!("{context}: listener worker already joined"));
                assert!(
                    !worker.is_finished(),
                    "{context}: listener worker exited before explicit stop; continuous coverage is not claimed"
                );
            }

            fn assert_alive_before_release(
                &self,
                context: &str,
                failure_rx: &tokio::sync::watch::Receiver<Option<String>>,
            ) {
                if let Some(error) = failure_rx.borrow().clone() {
                    panic!("{context}: listener reported failure before release: {error}");
                }
                let alive = self
                    .worker
                    .as_ref()
                    .is_some_and(|worker| !worker.is_finished());
                assert!(
                    alive,
                    "{context}: listener must be positively alive before release; an exited worker would invalidate capture"
                );
            }

            fn stop_and_join_bounded(mut self, context: &str) -> ScenarioListenerStop {
                self.stop.store(true, Ordering::SeqCst);
                while self
                    .worker
                    .as_ref()
                    .is_some_and(|worker| !worker.is_finished())
                {
                    let remaining = self.deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    thread::sleep(std::cmp::min(remaining, Duration::from_millis(5)));
                }
                let Some(worker) = self.worker.take() else {
                    panic!("{context}: listener worker handle already joined");
                };
                let (joined, worker_error) = if worker.is_finished() {
                    match worker.join() {
                        Ok(result) => (true, result.err()),
                        Err(_) => (true, Some("listener worker panicked".to_string())),
                    }
                } else {
                    drop(worker);
                    (false, None)
                };
                let counts = self
                    .capture
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .snapshot();
                ScenarioListenerStop {
                    counts,
                    joined,
                    worker_error,
                }
            }
        }

        impl Drop for ScenarioListener {
            fn drop(&mut self) {
                // Cooperative cancellation is best effort. Dropping an
                // unfinished JoinHandle cannot cancel a blocked OS thread, and
                // it cannot guarantee no network after panic; a bounded
                // test-process timeout remains the required outer bound.
                self.stop.store(true, Ordering::SeqCst);
                while self
                    .worker
                    .as_ref()
                    .is_some_and(|worker| !worker.is_finished())
                {
                    let remaining = self.deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    thread::sleep(std::cmp::min(remaining, Duration::from_millis(5)));
                }
                if let Some(worker) = self.worker.take() {
                    if worker.is_finished() {
                        let _ = worker.join();
                    } else {
                        drop(worker);
                    }
                }
            }
        }

        const SCENARIO_WAIT: Duration = Duration::from_secs(60);
        let scenario_deadline = Instant::now() + SCENARIO_WAIT;
        let (failure_tx, mut failure_rx) = tokio::sync::watch::channel::<Option<String>>(None);
        let server_a = ScenarioListener::start("listener A", scenario_deadline, failure_tx.clone());
        let manager = Arc::new(ConnectionManager::default());
        match wait_guarded(
            manager.connect(server_a.base(), "test-token"),
            &mut failure_rx,
            scenario_deadline,
            "connect listener A",
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => panic!("connect listener A failed: {error:?}"),
            Err(GuardedWaitError::ListenerFailure(error)) => {
                panic!("connect listener A aborted: {error}")
            }
            Err(GuardedWaitError::ScenarioDeadlineExceeded) => {
                panic!(
                    "connect listener A must complete within the shared bounded scenario deadline"
                )
            }
        }
        server_a.assert_alive("after connect listener A", &failure_rx);
        server_a
            .counts()
            .assert_matches(1, 0, 0, "listener A after real connect");
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("queue mutation snapshot on listener A");
        let (expected_mode_a, expected_client_a, expected_epoch_a) = manager
            .acquire_active_with_mode()
            .expect("capture active listener A manager mode, client, and epoch before reconnect");
        assert!(
            expected_mode_a == ActiveConnection::Manual,
            "listener A connect must be the real manager Manual connection"
        );
        assert_eq!(
            expected_epoch_a, snapshot.epoch,
            "queue mutation snapshot epoch must equal the active listener A manager epoch"
        );
        let (reserved_tx, reserved_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let expected_client_for_binding = Arc::clone(&expected_client_a);
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |binding: QueueSnapshotBinding| async move {
                assert!(
                    binding.mode == expected_mode_a,
                    "reservation must bind the captured listener A manager mode before the hook"
                );
                assert_eq!(
                    binding.epoch, expected_epoch_a,
                    "reservation must bind the captured listener A manager epoch before the hook"
                );
                assert!(
                    Arc::ptr_eq(&binding.client, &expected_client_for_binding),
                    "reservation must capture the exact listener A client Arc obtained from manager state before reconnect, not merely matching wire behavior"
                );
                let _ = reserved_tx.send(());
                let released = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(scenario_deadline),
                    release_rx,
                )
                .await;
                match released {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) | Err(_) => {
                        // Release was dropped/closed or the shared scenario
                        // deadline elapsed during cleanup: do not dispatch.
                        return QueueMutationCompletion::RequestResult(Err(
                            BridgeError::Superseded,
                        ));
                    }
                }
                let control = tokio::time::timeout_at(
                    tokio::time::Instant::from_std(scenario_deadline),
                    binding
                        .client
                        .control_download(ControlAction::Pause, "reserved-a"),
                )
                .await;
                let result = match control {
                    Ok(result) => result.map_err(BridgeError::from),
                    Err(_) => Err(BridgeError::Network),
                };
                QueueMutationCompletion::RequestResult(result)
            },
        );
        let mut release = ReleaseOnSuccessOnly::new(release_tx);
        let mut worker_guard = WorkerGuard::new(worker);
        match wait_guarded(
            reserved_rx,
            &mut failure_rx,
            scenario_deadline,
            "reservation hook wait",
        )
        .await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                worker_guard
                    .abort_and_join_bounded(
                        scenario_deadline,
                        "reservation hook dropped before binding",
                    )
                    .await;
                panic!("reservation hook sender must not drop before binding");
            }
            Err(GuardedWaitError::ListenerFailure(error)) => {
                worker_guard
                    .abort_and_join_bounded(scenario_deadline, "reservation hook listener failure")
                    .await;
                panic!("reservation hook wait aborted: {error}");
            }
            Err(GuardedWaitError::ScenarioDeadlineExceeded) => {
                worker_guard
                    .abort_and_join_bounded(scenario_deadline, "reservation hook timeout")
                    .await;
                panic!("reservation hook must signal within the shared bounded scenario deadline");
            }
        }
        server_a.assert_alive("after reservation hook before listener B", &failure_rx);
        server_a.counts().assert_matches(
            1,
            0,
            0,
            "listener A after reservation hook before listener B",
        );

        // Listener B is an independent continuously accepting loopback server
        // with the same absolute bounded scenario deadline as listener A and
        // every await below. It starts before reconnect and runs until
        // explicitly stopped after A settles; failures and early exits are
        // reported immediately through the shared failure signal.
        let server_b = ScenarioListener::start("listener B", scenario_deadline, failure_tx.clone());
        drop(failure_tx);

        match wait_guarded(
            manager.connect(server_b.base(), "test-token"),
            &mut failure_rx,
            scenario_deadline,
            "reconnect listener B",
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                worker_guard
                    .abort_and_join_bounded(scenario_deadline, "reconnect listener B failure")
                    .await;
                panic!("reconnect listener B acknowledgement failed: {error:?}");
            }
            Err(GuardedWaitError::ListenerFailure(error)) => {
                worker_guard
                    .abort_and_join_bounded(
                        scenario_deadline,
                        "reconnect listener B listener failure",
                    )
                    .await;
                panic!("reconnect listener B aborted: {error}");
            }
            Err(GuardedWaitError::ScenarioDeadlineExceeded) => {
                worker_guard
                    .abort_and_join_bounded(scenario_deadline, "reconnect listener B timeout")
                    .await;
                panic!(
                    "reconnect listener B acknowledgement must complete within the shared bounded scenario deadline"
                );
            }
        }
        server_b.assert_alive("after reconnect acknowledgement", &failure_rx);
        server_b
            .counts()
            .assert_matches(1, 0, 0, "listener B after reconnect acknowledgement");
        assert_eq!(
            server_b.captured_count(),
            1,
            "reconnect acknowledgement must follow listener B's real connect list request"
        );
        let (expected_mode_b, expected_client_b, expected_epoch_b) = manager
            .acquire_active_with_mode()
            .expect("capture replacement listener B manager state after reconnect");
        assert!(
            expected_mode_b == ActiveConnection::Manual,
            "reconnect to listener B must install a Manual replacement connection"
        );
        assert_ne!(
            expected_epoch_b, expected_epoch_a,
            "reconnect must advance to a distinct manager epoch"
        );
        assert!(
            !Arc::ptr_eq(&expected_client_b, &expected_client_a),
            "reconnect must install a distinct replacement client Arc"
        );
        assert_eq!(
            server_a.captured_count(),
            1,
            "reconnect to B must not send the reserved control request before release"
        );
        server_a
            .counts()
            .assert_matches(1, 0, 0, "listener A after reconnect before release");
        server_b
            .counts()
            .assert_matches(1, 0, 0, "listener B after reconnect before release");
        server_b.assert_alive_before_release(
            "before explicit release of reserved operation",
            &failure_rx,
        );
        server_a.assert_alive_before_release(
            "before explicit release of reserved operation",
            &failure_rx,
        );

        release.release("explicitly release reserved operation");
        let result = match wait_guarded(
            caller.wait(),
            &mut failure_rx,
            scenario_deadline,
            "reserved operation caller wait",
        )
        .await
        {
            Ok(result) => result,
            Err(GuardedWaitError::ListenerFailure(error)) => {
                worker_guard
                    .abort_and_join_bounded(
                        scenario_deadline,
                        "reserved operation listener failure",
                    )
                    .await;
                panic!("reserved operation caller aborted: {error}");
            }
            Err(GuardedWaitError::ScenarioDeadlineExceeded) => {
                worker_guard
                    .abort_and_join_bounded(scenario_deadline, "reserved operation caller timeout")
                    .await;
                panic!(
                    "reserved operation caller must finish within the shared bounded scenario deadline; abort on timeout is best effort, cannot undo a request already sent or guarantee no network after panic, and a bounded test-process timeout remains required for stuck blocking work"
                );
            }
        };
        worker_guard
            .join_bounded(scenario_deadline, "reserved operation worker")
            .await
            .expect("reserved operation worker");

        let stopped_a = server_a.stop_and_join_bounded(
            "listener A explicit bounded stop after reserved operation settled",
        );
        assert!(
            stopped_a.joined,
            "listener A must be explicitly joined after stop; dropping an unfinished handle is best effort, cannot cancel a blocked OS thread or guarantee no network after panic, and a bounded test-process timeout remains required"
        );
        assert!(
            stopped_a.worker_error.is_none(),
            "listener A worker must not have failed: {:?}",
            stopped_a.worker_error
        );
        stopped_a
            .counts
            .assert_matches(1, 1, 0, "listener A after reserved operation settled");
        assert_eq!(
            stopped_a.counts.total(),
            2,
            "listener A must capture the real connect list request and exactly one reserved control request; {}",
            stopped_a.counts.summary()
        );
        server_b.assert_alive(
            "after listener A settled before listener B stop",
            &failure_rx,
        );
        server_b.counts().assert_matches(
            1,
            0,
            0,
            "listener B after listener A settled before listener B stop",
        );
        assert_eq!(
            server_b.captured_count(),
            1,
            "listener B must still have only its reconnect list request after listener A settled and before listener B explicit stop"
        );
        let stopped_b = server_b
            .stop_and_join_bounded("listener B explicit bounded stop after listener A settled");
        assert!(
            stopped_b.joined,
            "listener B must be explicitly joined after stop; dropping an unfinished handle is best effort, cannot cancel a blocked OS thread or guarantee no network after panic, and a bounded test-process timeout remains required"
        );
        assert!(
            stopped_b.worker_error.is_none(),
            "listener B worker must not have failed: {:?}",
            stopped_b.worker_error
        );
        stopped_b.counts.assert_matches(
            1,
            0,
            0,
            "listener B across the observed interval before reconnect until explicit stop after listener A settled",
        );
        assert_eq!(
            stopped_b.counts.total(),
            1,
            "listener B must see exactly its reconnect list request across the observed interval before reconnect until explicit stop after listener A settled; {}",
            stopped_b.counts.summary()
        );
        assert!(
            failure_rx.borrow().is_none(),
            "no listener may report an early exit or failure before explicit stop"
        );
        assert_eq!(
            result,
            Err(BridgeError::BulkUnconfirmed),
            "every production RequestResult is classified ambiguous as BulkUnconfirmed even without reconnect; this assertion does not prove a reconnect-specific fence"
        );
        let disconnect_manager = Arc::clone(&manager);
        // `tokio::time::timeout_at` only bounds this test's wait for the
        // blocking join handle. It does not cancel or stop `disconnect()` once
        // the spawn_blocking task is running; abort/Drop are best effort,
        // cannot undo an already sent request or guarantee no network after a
        // panic, and a stuck blocking teardown still requires a bounded
        // test-process timeout.
        match tokio::time::timeout_at(
            tokio::time::Instant::from_std(scenario_deadline),
            tokio::task::spawn_blocking(move || disconnect_manager.disconnect()),
        )
        .await
        {
            Ok(joined) => {
                joined.expect("manager teardown blocking task panicked");
            }
            Err(_) => panic!(
                "manager teardown did not complete within the shared bounded scenario deadline; Tokio timeout does not stop an already-running spawn_blocking task, abort/Drop are best effort, cannot undo an already sent request or guarantee no network after panic, and a bounded test-process timeout remains required"
            ),
        }
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pause_from_queue_snapshot_lost_or_malformed_old_reply_after_reconnect_stays_ambiguous()
    {
        let cases = [
            ("lost", "DROP", "", BridgeError::Network),
            (
                "malformed",
                "200 OK",
                "not-json",
                BridgeError::InvalidResponse,
            ),
        ];
        for (case, status_line, body, expected) in cases {
            let (observed_tx, observed_rx) = mpsc::sync_channel(1);
            let (release_tx, release_rx) = mpsc::sync_channel(1);
            let server_a = pause_test_spawn_scripted(vec![
                pause_test_reply("200 OK", RATE_TEST_LIST),
                pause_test_reply("200 OK", RATE_TEST_LIST),
                PauseTestStep::Gated {
                    status_line,
                    body: body.to_string(),
                    observed: observed_tx,
                    release: release_rx,
                },
            ]);
            let server_b =
                pause_test_spawn_scripted(vec![pause_test_reply("200 OK", RATE_TEST_LIST)]);
            let manager = Arc::new(ConnectionManager::default());
            manager
                .connect(server_a.base(), "test-token")
                .await
                .expect("connect listener A");
            let snapshot_a = manager
                .list_downloads_snapshot()
                .await
                .expect("snapshot on listener A");
            let (entered_rx, seam_release) = manager.queue_pause_send_pause.arm();
            let pause = tokio::spawn({
                let manager = Arc::clone(&manager);
                async move {
                    manager
                        .pause_from_queue_snapshot(snapshot_a.epoch, "late-ambiguous")
                        .await
                }
            });
            entered_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("future pause implementation must reach queue_pause_send_pause");
            assert_eq!(
                server_a.captured_count(),
                2,
                "case {case}: seam must be reached after connect/snapshot and before POST"
            );
            seam_release
                .send(())
                .expect("release seam so the old listener captures the POST");
            observed_rx
                .recv_timeout(std::time::Duration::from_secs(5))
                .expect("old listener must acknowledge capture of the in-flight pause POST");
            assert_eq!(
                server_a.captured_count(),
                3,
                "case {case}: old listener must capture the pause POST before reconnect"
            );

            manager
                .connect(server_b.base(), "test-token")
                .await
                .expect("reconnect listener B acknowledgement");
            assert_eq!(
                server_b.captured_count(),
                1,
                "case {case}: reconnect acknowledgement must follow listener B /list capture"
            );
            release_tx
                .send(())
                .expect("release the old reply after reconnect");
            let result = tokio::time::timeout(std::time::Duration::from_secs(15), pause)
                .await
                .expect("pause task must finish within bounded window")
                .expect("pause task");
            manager.queue_pause_send_pause.clear();

            assert_eq!(
                result,
                Err(expected),
                "case {case}: a late old reply failure after reconnect must stay ambiguous, not become Superseded"
            );
            assert!(
                matches!(
                    result,
                    Err(BridgeError::Network | BridgeError::InvalidResponse)
                ),
                "case {case}: late old failure must not be reported as a definite local non-send"
            );
            let captured_a = server_a.finish();
            let captured_b = server_b.finish();
            assert_eq!(
                captured_a.len(),
                3,
                "case {case}: ambiguous pause must not be retried on listener A"
            );
            assert!(
                pause_test_is_list_only(&captured_a[0]),
                "case {case}: first A request must be GET /list"
            );
            assert!(
                pause_test_is_list_only(&captured_a[1]),
                "case {case}: second A request must be GET /list"
            );
            assert!(
                captured_a[2].request_line.starts_with("POST "),
                "case {case}: third A request must be POST"
            );
            assert!(
                rate_test_path(&captured_a[2]) == "/pause?id=late-ambiguous",
                "case {case}: pause POST target must carry exactly the requested id"
            );
            assert_eq!(
                captured_b.len(),
                1,
                "case {case}: listener B must see only its reconnect /list"
            );
            assert!(
                pause_test_is_list_only(&captured_b[0]),
                "case {case}: listener B must not receive the late old POST"
            );
            manager.disconnect();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pause_from_queue_snapshot_dropped_or_malformed_reply_stays_ambiguous() {
        let cases = [
            ("dropped", "DROP", String::new(), BridgeError::Network),
            (
                "invalid json",
                "200 OK",
                "not-json".to_string(),
                BridgeError::InvalidResponse,
            ),
            (
                "wrong id ack",
                "200 OK",
                r#"{"status":"pause_requested","id":"other"}"#.to_string(),
                BridgeError::InvalidResponse,
            ),
            (
                "wrong action ack",
                "200 OK",
                r#"{"status":"resume_requested","id":"exact-id"}"#.to_string(),
                BridgeError::InvalidResponse,
            ),
        ];
        for (case, status_line, body, expected) in cases {
            let server = pause_test_spawn_scripted(vec![
                pause_test_reply("200 OK", RATE_TEST_LIST),
                pause_test_reply("200 OK", RATE_TEST_LIST),
                PauseTestStep::Reply { status_line, body },
            ]);
            let manager = ConnectionManager::default();
            manager
                .connect(server.base(), "test-token")
                .await
                .expect("connect listener");
            let snapshot = manager
                .list_downloads_snapshot()
                .await
                .expect("snapshot on listener");

            let error = manager
                .pause_from_queue_snapshot(snapshot.epoch, "exact-id")
                .await
                .expect_err("bad pause reply must not be reported as success");
            assert_eq!(error, expected, "case {case} must stay ambiguous");
            assert!(
                matches!(error, BridgeError::Network | BridgeError::InvalidResponse),
                "case {case} must not be treated as a definite local non-send"
            );
            let captured = server.finish();
            assert_eq!(
                captured.len(),
                3,
                "case {case} must send connect, snapshot, and one pause POST without retry"
            );
            assert!(
                pause_test_is_list_only(&captured[0]),
                "case {case}: first request must be GET /list"
            );
            assert!(
                pause_test_is_list_only(&captured[1]),
                "case {case}: second request must be GET /list"
            );
            assert!(
                captured[2].request_line.starts_with("POST "),
                "case {case}: third request must be POST"
            );
            assert!(
                rate_test_path(&captured[2]) == "/pause?id=exact-id",
                "case {case}: pause POST target must carry exactly the requested id"
            );
            manager.disconnect();
        }
    }
}

/// Contract tests for the planned manager-owned queue mutation gate.
///
/// These tests intentionally target the first-milestone primitive and its
/// private detached-worker harness, not any mutator wiring, UI, route, or
/// fake local simulator. The production API they require is:
///
/// - `ConnectionManager::queue_mutation_snapshot(&self)
///   -> Result<QueueMutationSnapshot, BridgeError>`
/// - `ConnectionManager::queue_mutation_poisoned(&self) -> bool`
/// - `ConnectionManager::spawn_detached_queue_mutation<T, F, Fut>(
///       self: &Arc<Self>,
///       snapshot: QueueMutationSnapshot,
///       operation: F,
///   ) -> (QueueMutationCaller<T>, QueueMutationWorker)`
///   where `T: Send + 'static`,
///   `F: FnOnce(QueueSnapshotBinding) -> Fut + Send + 'static`, and
///   `Fut: Future<Output = QueueMutationCompletion<T>> + Send + 'static`.
///   Admission is bounded (a small fixed per-manager capacity) and
///   nonblocking before any worker task or lifecycle ticket is created. The
///   admission permit is owned by the worker across completion, panic, and
///   abort and released on every exit. Excess requests fail closed with the
///   stable sanitized existing `BridgeError::BulkUnconfirmed`, create no
///   worker task/lifecycle ticket/gate permit, and invoke no closure; their
///   returned worker has no task handle and joins immediately.
/// - HARD INVARIANT (still unwired): this gate MUST remain unwired (no UI,
///   routes, commands, or real mutators). After the queue permit is acquired,
///   the worker reserves the snapshot epoch atomically against lifecycle
///   shutdown and connection state and passes the captured
///   `QueueSnapshotBinding` (mode, exact client Arc, epoch) to the operation.
///   Passing that binding is not compiler/runtime enforcement: the operation
///   closure can IGNORE the passed binding and capture the manager or
///   otherwise re-read a live client, so no-retarget is an UNENFORCED CALLER
///   CONTRACT. Real queue actions remain unwired until a hardened capability
///   prevents manager relookup on the operation path or call-site proof is
///   provided. A reservation that wins may still send against its old captured
///   client after reconnect; this does not pin the physical daemon/listener or
///   prove server-side effects terminal.
/// - `QueueMutationCaller<T>::wait(self)
///   -> impl Future<Output = Result<T, BridgeError>> + Send + 'static`
///   where `T: Send + 'static`.
/// - `QueueMutationWorker::join(&mut self)
///   -> impl Future<Output = Result<(), tokio::task::JoinError>> + '_`
/// - `#[cfg(test)] QueueMutationWorker::abort(&self)`
/// - `#[cfg(test)] QueueMutationWorker::worker_id(&self) -> u64`: a unique,
///   stable identity for this detached worker, distinct from every other
///   concurrently spawned worker (including an already-queued B).
/// - `#[cfg(test)] QueueMutationWorker::wait_until_waiting_at_gate(&self)
///   -> impl Future<Output = ()>`: resolves only AFTER this worker has actually
///   polled its gate lock-acquisition future and observed it return `Pending`
///   (the waiter is registered while the gate holder still owns the gate). It
///   must not signal merely when the worker task starts or after a scheduler
///   yield before attempting the lock.
/// - `#[cfg(test)] QueueMutationWorker::arm_before_unlock_barrier(&self)`,
///   `wait_until_at_before_unlock_barrier(&self)`, and
///   `release_before_unlock_barrier(&self)`: test-only ASYNC barrier for
///   ordinary worker completion only, immediately before gate unlock/release,
///   after classification and any required poison. The test arms it before the
///   worker can reach unlock. The wait future resolves only once that worker is
///   paused at the barrier while still holding the gate; on a normally returned
///   ambiguous classification poison must already be committed and observable
///   before it resolves. The release method lets the worker proceed. It must
///   NOT be awaited on panic, abort, or cancellation paths: an unwinding or
///   cancelled task cannot await inside `Drop`. Panic/abort tests use the
///   synchronous guard event recorder below. These methods exist only under
///   `#[cfg(test)]`.
/// - `#[cfg(test)] QueueMutationGuardEvent` (`Copy + Clone + Debug + PartialEq
///   + Eq`) and `#[cfg(test)] QueueMutationGuardEventRecorder` (`Send + Sync`),
///   installed via `#[cfg(test)]
///     ConnectionManager::set_queue_mutation_guard_event_recorder(
///     &self, recorder: Arc<QueueMutationGuardEventRecorder>)`: a
///   synchronous, nonblocking event recorder emitted by the ACTUAL guard
///   boundary, never by a fake simulator or test closure. Events carry the
///   worker's `worker_id`:
///   - `PoisonCommitted { worker_id }`: emitted when the actual guard commits
///     poison and before it drops its owned permit;
///   - `BeforePermitDrop { worker_id }`: emitted by the actual guard
///     immediately before dropping its owned permit;
///   - `AfterPermitDrop { worker_id }`: emitted by the actual guard
///     immediately after dropping its owned permit.
///     `QueueMutationGuardEventRecorder::new() -> Self` creates a recorder with
///     fixed, preallocated, lock-free atomic slots and
///     `snapshot(&self) -> Vec<QueueMutationGuardEvent>` returns recorded events
///     in order. Guard hooks append synchronously without locking, waiting,
///     `.await`, condition waits, allocation, panics, or spawned/deferred tasks,
///     including while unwinding on panic and during abort cancellation. Overflow
///     is sticky and makes `snapshot` fail deterministically; no blocking mutex
///     is held in `Drop`. Tests read the recorder by snapshot after joining, not
///     by waiting on a condition.
/// - Event observation is only evidence of the actual guard events observed in
///   that execution; it cannot prove all schedules, thread interleavings, or
///   timing windows. Stress/schedule exploration remains required when the real
///   primitive lands.
/// - `QueueMutationCompletion<T>` (production closure result contract):
///   - `RequestResult(Result<T, BridgeError>)`: the ONLY result a production
///     operation closure may return. It is an ordinary request/response
///     outcome. Even `Ok` is only request acknowledgement, never proof that the
///     daemon's queue effect is terminal.
///   - Production builds MUST NOT expose any other variant or constructor that
///     lets an operation closure manufacture explicit/proven terminality.
/// - `#[cfg(test)]` synthetic completion/classification seam, compiled out of
///   production and NOT part of the production closure contract:
///   - `#[cfg(test)] QueueMutationCompletion::ExplicitProvenTerminal(
///       Result<T, BridgeError>)`: fake explicit terminal classification used
///     only by these tests through `fake_explicit_proven_terminal`. No real
///     endpoint in this milestone guarantees daemon-side queue terminality from
///     an HTTP acknowledgement; real adapters must use `RequestResult`.
///   - `#[cfg(test)] QueueMutationTerminal::ExplicitProvenTerminal`: synthetic
///     worker classification matching that test-only fake. Production worker
///     classification uses `NotDispatched` and `Ambiguous`; `NotDispatched` is
///     produced only by the manager/backend-owned revalidation before the
///     dispatch boundary and is not representable in the operation closure's
///     return type.
///
/// `QueueMutationSnapshot` is an opaque, `Copy` manager generation snapshot.
/// The gate is per `ConnectionManager`, app-lifetime, and never cleared by a
/// connection transition.
///
/// Ownership and poison contract:
///
/// - The manager registers the lifecycle ticket, waits for the owned gate,
///   revalidates the snapshot after that wait, and hands the owned permit +
///   lifecycle ticket + armed poison guard into the detached worker.
/// - The detached worker ALONE owns that permit and armed poison guard through
///   invoking and parsing the operation closure and through classification and
///   poison-before-release. The closure receives no permit or other owning
///   token and therefore cannot drop or transfer the permit early.
/// - The dispatch boundary is backend-owned. Crossing it occurs when the worker
///   invokes the closure after the atomic reservation succeeds. A reconnect or
///   shutdown that wins before reservation rejects on the ordinary rejection
///   path as `NotDispatched` without poison; separately, the armed guard exists
///   before the test seam and reservation, so a panic or abort after the guard
///   is armed poisons even before reservation, with the closure never invoked
///   and nothing sent. Do not claim all unsent paths avoid poison. A
///   reservation that wins hands the closure its captured old client binding
///   and never substitutes a later replacement. The connection-state and
///   lifecycle locks are released before the closure is invoked or any network
///   work runs. After that boundary, any `RequestResult` (acknowledged `Ok` or
///   any `Err`, including `Superseded`) is `Ambiguous` and poisons before
///   releasing the gate. An arbitrary closure result can never be
///   `NotDispatched`, and the closure cannot forge `NotDispatched` after a
///   send.
/// - Only the `#[cfg(test)]` synthetic `ExplicitProvenTerminal(Ok(_))` result
///   releases the gate unpoisoned. These tests fake that classification
///   explicitly; production `RequestResult` never does, so ordinary HTTP
///   acknowledgement must be `Ambiguous`/poison for queue mutations because it
///   does not prove the daemon effect is terminal.
/// - Panic or abort of an armed worker poisons before releasing (dropping) its
///   owned permit; the actual guard emits its synchronous poison-commit and
///   before/after permit-drop events along that path. This includes a panic or
///   abort after the guard is armed but before reservation, even though the
///   closure was never invoked and nothing was sent.
///
/// Test-harness notes:
///
/// - All async waits are bounded. Guards release oneshot waiters in `Drop`
///   (finally-style during unwind) and best-effort abort tasks on drop. `Drop`
///   only aborts tasks; it does NOT async-join them on panic/unwind. Explicit
///   joins use bounded waits in async guard methods, and failure paths attempt
///   abort/join before panicking. If a guard is dropped during unwind, aborted
///   worker/caller tasks are not awaited to completion and their poison/unlock
///   cleanup may not be observed.
/// - A synchronous deadlock inside a blocking call, lock, or test-only barrier
///   cannot be interrupted by an in-process async timeout, and a panicking test
///   cannot async-join aborted tasks in `Drop`; a bounded process-level CI
///   timeout remains required as the last-resort limit and must stay configured.
///   Panic and abort tests therefore observe the actual guard's synchronous
///   event recorder and join after task termination instead of awaiting the
///   ordinary-completion async barrier.
/// - Event observation records only the actual guard events seen on that run;
///   it cannot prove all schedules, thread interleavings, or timing windows.
///   Proving all schedules requires later stress/schedule exploration against
///   the real primitive.
/// - All test-only seams (the waiting-at-gate signal, ordinary-completion
///   before-unlock barrier, synchronous guard event recorder, abort, fake
///   completion/synthetic explicit-terminal variant, and simulated local state
///   mutation) are models/fakes only. They MUST later be verified against the
///   real queue gate primitive and real task/lock behaviour; no model or fake
///   seam may pass as real-primitive verification.
/// - Mutating `ConnectionState` directly is only a simulated stale local state
///   change, NOT a real reconnect. Real reconnect behaviour must be required
///   and tested separately with real listeners when available. The focused
///   pre-reservation tests arm the actual `queue_mutation_reservation_seam`
///   before reservation and use real disconnect/reconnect/shutdown transitions;
///   the synchronous shutdown call runs on a bounded dedicated thread with
///   release guards so cleanup cannot hang. The reservation seam wait itself is
///   async and bounded, so it does not block a Tokio runtime worker thread.
///
/// The queue gate tests exercise the real task/lock reservation path,
/// deterministic reservation-seam wins by real connection/shutdown transitions,
/// and the test-only synthetic terminal seam where explicitly named. They still
/// do not wire any GUI, command, route, or public IPC surface.
#[cfg(test)]
mod queue_gate_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::oneshot;

    const QUEUE_GATE_TEST_WAIT: Duration = Duration::from_secs(5);

    #[derive(Clone, Copy)]
    enum CallerDropMode {
        Drop,
        Abort,
    }

    fn arm_queue_mutation_target(manager: &ConnectionManager, epoch: u64) {
        let mut state = manager.state.lock().expect("queue gate test state lock");
        state.epoch = epoch;
        state.manual = Some(Arc::new(SurgeClient::test_stub("http://127.0.0.1:0")));
        state.active = ActiveConnection::Manual;
        state.shutting_down = false;
    }

    fn simulate_stale_local_epoch_change(manager: &ConnectionManager) {
        let mut state = manager.state.lock().expect("queue gate test state lock");
        state.epoch = state.epoch.wrapping_add(1);
        if state.manual.is_none() {
            state.manual = Some(Arc::new(SurgeClient::test_stub("http://127.0.0.1:0")));
        }
        state.active = ActiveConnection::Manual;
        state.shutting_down = false;
    }

    #[cfg(test)]
    fn fake_explicit_proven_terminal<T>(
        result: Result<T, BridgeError>,
    ) -> QueueMutationCompletion<T> {
        // `#[cfg(test)]`-only synthetic completion/classification fake, NOT
        // part of the production closure contract. Production closures may
        // return only `RequestResult`, which poisons as ambiguous because no
        // real daemon endpoint currently proves queue terminality from an HTTP
        // acknowledgement. This fake seam must later be verified against the
        // real primitive rather than treated as real verification.
        QueueMutationCompletion::ExplicitProvenTerminal(result)
    }

    fn guard_event_worker_id(event: &QueueMutationGuardEvent) -> u64 {
        match event {
            QueueMutationGuardEvent::PoisonCommitted { worker_id }
            | QueueMutationGuardEvent::BeforePermitDrop { worker_id }
            | QueueMutationGuardEvent::AfterPermitDrop { worker_id } => *worker_id,
        }
    }

    fn assert_exact_poison_before_permit_release(
        recorder: &QueueMutationGuardEventRecorder,
        worker_id: u64,
        context: &str,
    ) {
        let observed: Vec<QueueMutationGuardEvent> = recorder
            .snapshot()
            .into_iter()
            .filter(|event| guard_event_worker_id(event) == worker_id)
            .collect();
        assert_eq!(
            observed,
            vec![
                QueueMutationGuardEvent::PoisonCommitted { worker_id },
                QueueMutationGuardEvent::BeforePermitDrop { worker_id },
                QueueMutationGuardEvent::AfterPermitDrop { worker_id },
            ],
            "{context}: actual guard must record poison commit before before/after owned-permit drop; event observation cannot prove all schedules"
        );
    }

    struct ReleaseGuard {
        sender: Option<oneshot::Sender<()>>,
    }

    impl ReleaseGuard {
        fn new(sender: oneshot::Sender<()>) -> Self {
            Self {
                sender: Some(sender),
            }
        }

        fn release(&mut self, context: &str) {
            let sender = self
                .sender
                .take()
                .unwrap_or_else(|| panic!("{context}: release already signalled"));
            sender
                .send(())
                .unwrap_or_else(|_| panic!("{context}: release receiver was dropped"));
        }
    }

    impl Drop for ReleaseGuard {
        fn drop(&mut self) {
            if let Some(sender) = self.sender.take() {
                let _ = sender.send(());
            }
        }
    }

    struct WorkerGuard {
        worker: Option<QueueMutationWorker>,
        barrier_armed: bool,
    }

    impl WorkerGuard {
        fn new(worker: QueueMutationWorker) -> Self {
            Self {
                worker: Some(worker),
                barrier_armed: false,
            }
        }

        fn get(&self) -> &QueueMutationWorker {
            self.worker.as_ref().expect("worker already joined")
        }

        fn arm_before_unlock_barrier(&mut self) {
            self.get().arm_before_unlock_barrier();
            self.barrier_armed = true;
        }

        fn release_before_unlock_barrier(&mut self) {
            if self.barrier_armed {
                if let Some(worker) = self.worker.as_ref() {
                    worker.release_before_unlock_barrier();
                }
                self.barrier_armed = false;
            }
        }

        fn request_abort(&mut self) {
            self.get().abort();
        }

        fn abort(&mut self) {
            self.release_before_unlock_barrier();
            if let Some(worker) = self.worker.as_ref() {
                worker.abort();
            }
        }

        async fn wait_at_gate(&mut self, context: &str) {
            let waited = {
                let worker = self.get();
                tokio::time::timeout(QUEUE_GATE_TEST_WAIT, worker.wait_until_waiting_at_gate())
                    .await
            };
            match waited {
                Ok(()) => {}
                Err(_) => {
                    self.abort();
                    let _ = self.join_after_abort(context).await;
                    panic!(
                        "{context}: worker did not signal after gate lock acquisition actually polled Pending"
                    );
                }
            }
        }

        async fn wait_at_before_unlock_barrier(&mut self, context: &str) {
            let waited = {
                let worker = self.get();
                tokio::time::timeout(
                    QUEUE_GATE_TEST_WAIT,
                    worker.wait_until_at_before_unlock_barrier(),
                )
                .await
            };
            match waited {
                Ok(()) => {}
                Err(_) => {
                    self.release_before_unlock_barrier();
                    self.abort();
                    let _ = self.join_after_abort(context).await;
                    panic!(
                        "{context}: worker did not reach the test-only poison/classification before-unlock barrier"
                    );
                }
            }
        }

        async fn join_after_abort(&mut self, context: &str) -> Result<(), tokio::task::JoinError> {
            self.release_before_unlock_barrier();
            let waited = {
                let worker = self.worker.as_mut().expect("worker already joined");
                tokio::time::timeout(QUEUE_GATE_TEST_WAIT, worker.join()).await
            };
            match waited {
                Ok(result) => {
                    self.worker.take();
                    result
                }
                Err(_) => {
                    self.worker.take();
                    panic!("{context}: aborted worker did not join within its bounded wait");
                }
            }
        }

        async fn join(&mut self, context: &str) -> Result<(), tokio::task::JoinError> {
            self.release_before_unlock_barrier();
            let waited = {
                let worker = self.worker.as_mut().expect("worker already joined");
                tokio::time::timeout(QUEUE_GATE_TEST_WAIT, worker.join()).await
            };
            match waited {
                Ok(result) => {
                    self.worker.take();
                    result
                }
                Err(_) => {
                    self.abort();
                    let _ = self.join_after_abort(context).await;
                    panic!("{context}: worker join exceeded its bounded wait");
                }
            }
        }
    }

    impl Drop for WorkerGuard {
        fn drop(&mut self) {
            self.release_before_unlock_barrier();
            if let Some(worker) = self.worker.as_ref() {
                worker.abort();
            }
        }
    }

    struct CallerTaskGuard<T> {
        handle: Option<tokio::task::JoinHandle<Result<T, BridgeError>>>,
    }

    impl<T> CallerTaskGuard<T> {
        fn spawn(caller: QueueMutationCaller<T>) -> Self
        where
            T: Send + 'static,
        {
            Self {
                handle: Some(tokio::spawn(caller.wait())),
            }
        }

        fn is_finished(&self) -> bool {
            self.handle
                .as_ref()
                .expect("caller already joined")
                .is_finished()
        }

        async fn abort_and_join(&mut self, context: &str) -> tokio::task::JoinError {
            if let Some(handle) = self.handle.as_ref() {
                handle.abort();
            }
            let waited = {
                let handle = self.handle.as_mut().expect("caller already joined");
                tokio::time::timeout(QUEUE_GATE_TEST_WAIT, handle).await
            };
            self.handle.take();
            match waited {
                Ok(Err(error)) => error,
                Ok(Ok(_)) => panic!("{context}: aborted caller task unexpectedly completed"),
                Err(_) => panic!("{context}: aborted caller task did not finish within its bound"),
            }
        }

        async fn wait(&mut self, context: &str) -> Result<T, BridgeError> {
            let waited = {
                let handle = self.handle.as_mut().expect("caller already joined");
                tokio::time::timeout(QUEUE_GATE_TEST_WAIT, handle).await
            };
            match waited {
                Ok(joined) => {
                    self.handle.take();
                    joined.unwrap_or_else(|error| panic!("{context}: caller task failed: {error}"))
                }
                Err(_) => {
                    if let Some(handle) = self.handle.as_ref() {
                        handle.abort();
                    }
                    let _ = {
                        let handle = self.handle.as_mut().expect("caller already joined");
                        tokio::time::timeout(QUEUE_GATE_TEST_WAIT, handle).await
                    };
                    self.handle.take();
                    panic!("{context}: caller exceeded its bounded wait");
                }
            }
        }
    }

    impl<T> Drop for CallerTaskGuard<T> {
        fn drop(&mut self) {
            if let Some(handle) = self.handle.as_ref() {
                handle.abort();
            }
        }
    }

    async fn signal_bounded(signal: oneshot::Receiver<()>, context: &str) {
        tokio::time::timeout(QUEUE_GATE_TEST_WAIT, signal)
            .await
            .unwrap_or_else(|_| panic!("{context} exceeded its bounded wait"))
            .unwrap_or_else(|_| panic!("{context} sender was dropped"));
    }

    fn assert_no_poison_before_permit_release(
        recorder: &QueueMutationGuardEventRecorder,
        worker_id: u64,
        context: &str,
    ) {
        let observed: Vec<QueueMutationGuardEvent> = recorder
            .snapshot()
            .into_iter()
            .filter(|event| guard_event_worker_id(event) == worker_id)
            .collect();
        assert_eq!(
            observed,
            vec![
                QueueMutationGuardEvent::BeforePermitDrop { worker_id },
                QueueMutationGuardEvent::AfterPermitDrop { worker_id },
            ],
            "{context}: NotDispatched/no-poison path must record only permit-drop events for the actual guard; event observation cannot prove all schedules"
        );
    }

    #[cfg(target_os = "linux")]
    struct FenceReleaseGuard {
        sender: Option<std::sync::mpsc::Sender<()>>,
    }

    #[cfg(target_os = "linux")]
    impl FenceReleaseGuard {
        fn new(sender: std::sync::mpsc::Sender<()>) -> Self {
            Self {
                sender: Some(sender),
            }
        }

        fn release(&mut self, context: &str) {
            let sender = self
                .sender
                .take()
                .unwrap_or_else(|| panic!("{context}: release already signalled"));
            sender
                .send(())
                .unwrap_or_else(|_| panic!("{context}: release receiver was dropped"));
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for FenceReleaseGuard {
        fn drop(&mut self) {
            if let Some(sender) = self.sender.take() {
                let _ = sender.send(());
            }
        }
    }

    fn spawn_single_list_listener() -> (String, std::thread::JoinHandle<String>) {
        use std::io::{Read, Write};
        use std::net::TcpListener;

        const BODY: &str = r#"[{"id":"reconnect-1","url":"https://dl.example.test/reconnect.bin","filename":"reconnect.bin","total_size":10,"downloaded":1,"progress":10.0,"speed":0.0,"status":"downloading","eta":1}]"#;

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback reconnect listener");
        listener
            .set_nonblocking(true)
            .expect("nonblocking reconnect listener");
        let addr = listener
            .local_addr()
            .expect("reconnect listener local addr");
        let handle = std::thread::spawn(move || {
            let deadline = Instant::now() + QUEUE_GATE_TEST_WAIT;
            let (mut stream, _) = loop {
                match listener.accept() {
                    Ok(accepted) => break accepted,
                    Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        assert!(
                            Instant::now() < deadline,
                            "reconnect listener did not accept within bounded window"
                        );
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(error) => panic!("reconnect listener accept failed: {error}"),
                }
            };
            stream.set_nonblocking(false).expect("blocking stream");
            stream
                .set_read_timeout(Some(QUEUE_GATE_TEST_WAIT))
                .expect("reconnect read timeout");
            let mut buffer = [0u8; 4096];
            let mut head = Vec::new();
            while !head.windows(4).any(|window| window == b"\r\n\r\n") {
                match stream.read(&mut buffer) {
                    Ok(0) => break,
                    Ok(count) => head.extend_from_slice(&buffer[..count]),
                    Err(error) => panic!("reconnect listener read failed: {error}"),
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
                BODY.len(),
                BODY
            );
            stream
                .write_all(response.as_bytes())
                .expect("write reconnect response");
            stream.flush().expect("flush reconnect response");
            String::from_utf8_lossy(&head)
                .lines()
                .next()
                .unwrap_or_default()
                .trim()
                .to_string()
        });
        (format!("http://{addr}"), handle)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn disconnect_while_permit_held_before_reservation_is_not_dispatched_without_poison() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 130);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");
        let guard_events = Arc::new(QueueMutationGuardEventRecorder::new());
        manager.set_queue_mutation_guard_event_recorder(Arc::clone(&guard_events));

        let (entered_rx, release_tx) = manager.queue_mutation_reservation_seam.arm();
        let mut seam_release = ReleaseGuard::new(release_tx);
        let closure_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&closure_calls);
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok::<&'static str, BridgeError>("unexpected"))
            },
        );
        let mut worker = WorkerGuard::new(worker);
        let worker_id = worker.get().worker_id();
        let mut caller_task = CallerTaskGuard::spawn(caller);
        signal_bounded(
            entered_rx,
            "worker reached reservation seam while holding permit before disconnect",
        )
        .await;
        assert_eq!(
            manager.queue_mutation_gate.semaphore.available_permits(),
            0,
            "the worker must still hold the queue gate permit while paused before reservation"
        );
        assert_eq!(closure_calls.load(Ordering::SeqCst), 0);

        manager.disconnect();
        seam_release.release("release reservation seam after disconnect");
        manager.queue_mutation_reservation_seam.clear();
        let result = caller_task.wait("disconnect pre-reservation caller").await;
        assert_eq!(
            result,
            Err(BridgeError::Superseded),
            "actual reservation binding must reject the stale snapshot after a real disconnect"
        );
        assert_eq!(
            closure_calls.load(Ordering::SeqCst),
            0,
            "disconnect winning before reservation must NotDispatched without invoking the closure"
        );
        worker
            .join("disconnect pre-reservation worker")
            .await
            .expect("disconnect pre-reservation worker");
        assert!(
            !manager.queue_mutation_poisoned(),
            "ordinary pre-reservation rejection after disconnect must not poison"
        );
        assert_no_poison_before_permit_release(&guard_events, worker_id, "disconnect winner");
        assert_eq!(
            manager.queue_mutation_gate.semaphore.available_permits(),
            1,
            "the rejected worker must release the queue gate permit"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn reconnect_while_permit_held_before_reservation_is_not_dispatched_without_poison() {
        let (base, server) = spawn_single_list_listener();
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 135);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");
        let guard_events = Arc::new(QueueMutationGuardEventRecorder::new());
        manager.set_queue_mutation_guard_event_recorder(Arc::clone(&guard_events));

        let (entered_rx, release_tx) = manager.queue_mutation_reservation_seam.arm();
        let mut seam_release = ReleaseGuard::new(release_tx);
        let closure_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&closure_calls);
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok::<&'static str, BridgeError>("unexpected"))
            },
        );
        let mut worker = WorkerGuard::new(worker);
        let worker_id = worker.get().worker_id();
        let mut caller_task = CallerTaskGuard::spawn(caller);
        signal_bounded(
            entered_rx,
            "worker reached reservation seam while holding permit before reconnect",
        )
        .await;
        assert_eq!(
            manager.queue_mutation_gate.semaphore.available_permits(),
            0,
            "the worker must still hold the queue gate permit while paused before reservation"
        );
        assert_eq!(closure_calls.load(Ordering::SeqCst), 0);

        let items =
            tokio::time::timeout(QUEUE_GATE_TEST_WAIT, manager.connect(&base, "test-token"))
                .await
                .expect("real reconnect must complete within its bounded wait")
                .expect("real reconnect listener acknowledgement");
        assert_eq!(
            items.len(),
            1,
            "the replacement listener must acknowledge /list"
        );
        let request_line = server.join().expect("reconnect listener thread");
        assert!(
            request_line.starts_with("GET "),
            "reconnect listener must receive the real /list request, got {request_line}"
        );

        seam_release.release("release reservation seam after reconnect");
        manager.queue_mutation_reservation_seam.clear();
        let result = caller_task.wait("reconnect pre-reservation caller").await;
        assert_eq!(
            result,
            Err(BridgeError::Superseded),
            "actual reservation binding must reject the stale snapshot after a real reconnect"
        );
        assert_eq!(
            closure_calls.load(Ordering::SeqCst),
            0,
            "reconnect winning before reservation must NotDispatched without invoking the closure"
        );
        worker
            .join("reconnect pre-reservation worker")
            .await
            .expect("reconnect pre-reservation worker");
        assert!(
            !manager.queue_mutation_poisoned(),
            "ordinary pre-reservation rejection after reconnect must not poison"
        );
        assert_no_poison_before_permit_release(&guard_events, worker_id, "reconnect winner");
        assert_eq!(
            manager.queue_mutation_gate.semaphore.available_permits(),
            1,
            "the rejected worker must release the queue gate permit"
        );
        manager.disconnect();
    }

    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_fence_while_permit_held_before_reservation_is_not_dispatched_without_poison()
    {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 140);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");
        let guard_events = Arc::new(QueueMutationGuardEventRecorder::new());
        manager.set_queue_mutation_guard_event_recorder(Arc::clone(&guard_events));

        let (entered_rx, release_tx) = manager.queue_mutation_reservation_seam.arm();
        let mut seam_release = ReleaseGuard::new(release_tx);
        let closure_calls = Arc::new(AtomicUsize::new(0));
        let calls = Arc::clone(&closure_calls);
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok::<&'static str, BridgeError>("unexpected"))
            },
        );
        let mut worker = WorkerGuard::new(worker);
        let worker_id = worker.get().worker_id();
        let mut caller_task = CallerTaskGuard::spawn(caller);
        signal_bounded(
            entered_rx,
            "worker reached reservation seam while holding permit before shutdown",
        )
        .await;
        assert_eq!(
            manager.queue_mutation_gate.semaphore.available_permits(),
            0,
            "the worker must still hold the queue gate permit while paused before reservation"
        );
        assert_eq!(closure_calls.load(Ordering::SeqCst), 0);

        let (fence_entered_rx, fence_release_tx) = manager.lifecycle_fence_pause.arm();
        let mut fence_release = FenceReleaseGuard::new(fence_release_tx);
        let (shutdown_done_tx, shutdown_done_rx) = std::sync::mpsc::channel();
        let shutdown_manager = Arc::clone(&manager);
        let shutdown_thread = std::thread::spawn(move || {
            let drained = shutdown_manager.shutdown_managed();
            let _ = shutdown_done_tx.send(drained);
        });
        fence_entered_rx
            .recv_timeout(QUEUE_GATE_TEST_WAIT)
            .expect("actual shutdown must reach the lifecycle fence within its bounded wait");
        assert!(
            manager.lifecycle.is_shutting_down(),
            "the actual shutdown fence must be published before the reservation is released"
        );
        assert!(
            !manager
                .state
                .lock()
                .expect("queue gate test state lock")
                .shutting_down,
            "shutdown must be paused at the lifecycle fence before publishing state.shutting_down"
        );

        seam_release.release("release reservation seam after actual shutdown fence");
        manager.queue_mutation_reservation_seam.clear();
        let result = caller_task.wait("shutdown pre-reservation caller").await;
        assert_eq!(
            result,
            Err(BridgeError::Superseded),
            "actual reservation binding must reject once the actual shutdown fence wins"
        );
        assert_eq!(
            closure_calls.load(Ordering::SeqCst),
            0,
            "shutdown winning before reservation must NotDispatched without invoking the closure"
        );
        worker
            .join("shutdown pre-reservation worker")
            .await
            .expect("shutdown pre-reservation worker");
        assert!(
            !manager.queue_mutation_poisoned(),
            "ordinary pre-reservation rejection after the shutdown fence must not poison"
        );
        assert_no_poison_before_permit_release(&guard_events, worker_id, "shutdown fence winner");

        fence_release.release("release actual shutdown fence after worker rejection");
        let drained = shutdown_done_rx
            .recv_timeout(QUEUE_GATE_TEST_WAIT)
            .expect("shutdown cleanup must finish within its bounded wait");
        assert!(
            drained,
            "actual shutdown cleanup must report drained after the rejected worker exits"
        );
        shutdown_thread.join().expect("shutdown thread");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn caller_abort_or_drop_after_dispatch_does_not_release_until_worker_terminal() {
        for mode in [CallerDropMode::Drop, CallerDropMode::Abort] {
            let mode_name = match mode {
                CallerDropMode::Drop => "drop",
                CallerDropMode::Abort => "abort",
            };
            let manager = Arc::new(ConnectionManager::default());
            arm_queue_mutation_target(&manager, 10);
            let snapshot = manager
                .queue_mutation_snapshot()
                .expect("initial queue mutation snapshot");

            let transport_calls = Arc::new(AtomicUsize::new(0));
            let (a_entered_tx, a_entered_rx) = oneshot::channel();
            let (a_release_tx, a_release_rx) = oneshot::channel();
            let mut a_release = ReleaseGuard::new(a_release_tx);
            let a_transport = Arc::clone(&transport_calls);
            let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
                snapshot,
                move |_binding: QueueSnapshotBinding| async move {
                    a_transport.fetch_add(1, Ordering::SeqCst);
                    let _ = a_entered_tx.send(());
                    let _ = a_release_rx.await;
                    fake_explicit_proven_terminal(Ok("a"))
                },
            );
            let mut a_worker = WorkerGuard::new(a_worker);
            let (mut dropped_caller, mut a_caller_task) = match mode {
                CallerDropMode::Drop => (Some(a_caller), None),
                CallerDropMode::Abort => (None, Some(CallerTaskGuard::spawn(a_caller))),
            };
            signal_bounded(a_entered_rx, "A entering dispatch").await;

            let b_transport = Arc::clone(&transport_calls);
            let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
                snapshot,
                move |_binding: QueueSnapshotBinding| async move {
                    b_transport.fetch_add(1, Ordering::SeqCst);
                    fake_explicit_proven_terminal(Ok("b"))
                },
            );
            let mut b_worker = WorkerGuard::new(b_worker);
            let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
            b_worker
                .wait_at_gate(&format!("{mode_name}: B waiting behind A"))
                .await;

            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "{mode_name}: B must not invoke transport while A holds the gate"
            );
            assert!(
                !b_caller_task.is_finished(),
                "{mode_name}: B must still be waiting for A's explicit terminal result"
            );

            match mode {
                CallerDropMode::Drop => {
                    drop(dropped_caller.take());
                }
                CallerDropMode::Abort => {
                    let joined = a_caller_task
                        .as_mut()
                        .expect("aborted caller task must exist")
                        .abort_and_join(&format!("{mode_name}: aborted caller task"))
                        .await;
                    assert!(
                        joined.is_cancelled(),
                        "{mode_name}: caller task must be cancelled, got {joined}"
                    );
                }
            }
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "{mode_name}: B must still not invoke transport after caller loss"
            );
            assert!(
                !b_caller_task.is_finished(),
                "{mode_name}: B stays blocked until A's worker terminal"
            );

            a_worker.arm_before_unlock_barrier();
            a_release.release(&format!("{mode_name}: release A"));
            a_worker
                .wait_at_before_unlock_barrier(&format!(
                    "{mode_name}: A blocked at before-unlock barrier"
                ))
                .await;
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "{mode_name}: B must not invoke transport while A is blocked at the before-unlock barrier"
            );
            assert!(
                !b_caller_task.is_finished(),
                "{mode_name}: B must remain waiting while A is blocked before unlock"
            );
            assert!(
                !manager.queue_mutation_poisoned(),
                "{mode_name}: fake explicit proven terminal classification must not poison before unlock"
            );
            a_worker.release_before_unlock_barrier();
            let a_join = a_worker.join("A worker after caller loss").await;
            assert!(
                a_join.is_ok(),
                "{mode_name}: A detached worker must finish after caller loss: {a_join:?}"
            );

            let b_value = b_caller_task
                .wait("B caller after A explicit proven terminal")
                .await
                .expect("B must be admitted only after A's fake explicit proven terminal result");
            assert_eq!(b_value, "b");
            b_worker.join("B worker").await.expect("B worker");
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                2,
                "{mode_name}: B must invoke transport only after A is terminal"
            );
            assert!(
                !manager.queue_mutation_poisoned(),
                "{mode_name}: fake explicit proven terminal result must not poison the gate"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ambiguous_outcomes_poison_before_unlock_and_simulated_state_change_does_not_clear() {
        let cases = [
            ("timeout", BridgeError::Timeout),
            ("malformed", BridgeError::InvalidResponse),
            ("unconfirmed", BridgeError::BulkUnconfirmed),
        ];
        for (case_name, error) in cases {
            let manager = Arc::new(ConnectionManager::default());
            arm_queue_mutation_target(&manager, 20);
            let snapshot = manager
                .queue_mutation_snapshot()
                .expect("initial queue mutation snapshot");

            let transport_calls = Arc::new(AtomicUsize::new(0));
            let (a_entered_tx, a_entered_rx) = oneshot::channel();
            let (a_release_tx, a_release_rx) = oneshot::channel();
            let mut a_release = ReleaseGuard::new(a_release_tx);
            let a_transport = Arc::clone(&transport_calls);
            let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
                snapshot,
                move |_binding: QueueSnapshotBinding| async move {
                    a_transport.fetch_add(1, Ordering::SeqCst);
                    let _ = a_entered_tx.send(());
                    let _ = a_release_rx.await;
                    QueueMutationCompletion::RequestResult(Err::<&'static str, BridgeError>(error))
                },
            );
            let mut a_worker = WorkerGuard::new(a_worker);
            let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
            signal_bounded(a_entered_rx, "ambiguous A entering dispatch").await;

            let b_transport = Arc::clone(&transport_calls);
            let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
                snapshot,
                move |_binding: QueueSnapshotBinding| async move {
                    b_transport.fetch_add(1, Ordering::SeqCst);
                    fake_explicit_proven_terminal(Ok(()))
                },
            );
            let mut b_worker = WorkerGuard::new(b_worker);
            let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
            b_worker
                .wait_at_gate(&format!("{case_name}: B waiting behind ambiguous A"))
                .await;
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "case {case_name}: B must not dispatch while A holds the gate"
            );
            assert!(
                !b_caller_task.is_finished(),
                "case {case_name}: B must be actively waiting, not finished"
            );

            a_worker.arm_before_unlock_barrier();
            a_release.release(&format!("{case_name}: release ambiguous A"));
            a_worker
                .wait_at_before_unlock_barrier(&format!(
                    "{case_name}: ambiguous A blocked at poison-before-unlock barrier"
                ))
                .await;
            assert!(
                manager.queue_mutation_poisoned(),
                "case {case_name}: ambiguous classification must commit poison before the before-unlock barrier"
            );
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "case {case_name}: B must not invoke transport while A is blocked at the poison-before-unlock barrier"
            );
            assert!(
                !b_caller_task.is_finished(),
                "case {case_name}: B must remain waiting while A is blocked at the poison-before-unlock barrier"
            );
            a_worker.release_before_unlock_barrier();
            let a_result = a_caller_task.wait("ambiguous A caller").await;
            assert_eq!(
                a_result,
                Err::<&'static str, BridgeError>(error),
                "case {case_name}: A's ambiguous failure must surface"
            );
            a_worker
                .join("ambiguous A worker")
                .await
                .expect("ambiguous A worker");
            assert!(
                manager.queue_mutation_poisoned(),
                "case {case_name}: ambiguous terminal outcome must poison before unlock"
            );

            let b_result = b_caller_task.wait("B caller after ambiguous A").await;
            assert!(
                b_result.is_err(),
                "case {case_name}: B must be rejected by poison, not admitted"
            );
            b_worker
                .join("B worker after poison")
                .await
                .expect("poisoned B worker");
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "case {case_name}: poisoned B must not invoke transport"
            );

            // This mutates local connection state only. It is a simulated stale
            // epoch change, NOT a real reconnect; real reconnect must be
            // covered separately with real listeners when available.
            simulate_stale_local_epoch_change(&manager);
            let simulated = manager
                .queue_mutation_snapshot()
                .expect("snapshot after simulated local epoch change");
            assert!(
                manager.queue_mutation_poisoned(),
                "case {case_name}: simulated local state change must not clear poison"
            );
            let c_transport = Arc::clone(&transport_calls);
            let (c_caller, c_worker) = manager.spawn_detached_queue_mutation(
                simulated,
                move |_binding: QueueSnapshotBinding| async move {
                    c_transport.fetch_add(1, Ordering::SeqCst);
                    fake_explicit_proven_terminal(Ok(()))
                },
            );
            let mut c_worker = WorkerGuard::new(c_worker);
            let mut c_caller_task = CallerTaskGuard::spawn(c_caller);
            let c_result = c_caller_task.wait("C after simulated state change").await;
            assert!(
                c_result.is_err(),
                "case {case_name}: poison must reject writes after simulated state change"
            );
            c_worker
                .join("C worker after simulated state change")
                .await
                .expect("C worker");
            assert_eq!(
                transport_calls.load(Ordering::SeqCst),
                1,
                "case {case_name}: simulated state change must not clear poison or invoke transport"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn post_dispatch_closure_superseded_is_ambiguous_and_poisons() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 30);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let transport_calls = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let a_transport = Arc::clone(&transport_calls);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                // The closure simulates a send and then returns an error that
                // looks like a local pre-dispatch refusal. The closure cannot
                // return NotDispatched; the backend-owned boundary already
                // crossed on invocation, so this must be Ambiguous and poison.
                a_transport.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                QueueMutationCompletion::RequestResult(Err::<(), BridgeError>(
                    BridgeError::Superseded,
                ))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "post-dispatch Superseded A entering dispatch").await;

        let b_transport = Arc::clone(&transport_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("b"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker
            .wait_at_gate("B waiting behind post-dispatch Superseded A")
            .await;
        assert_eq!(transport_calls.load(Ordering::SeqCst), 1);
        assert!(!b_caller_task.is_finished());

        a_worker.arm_before_unlock_barrier();
        a_release.release("release post-dispatch Superseded A");
        a_worker
            .wait_at_before_unlock_barrier(
                "post-dispatch Superseded A blocked at poison-before-unlock barrier",
            )
            .await;
        assert!(
            manager.queue_mutation_poisoned(),
            "post-dispatch Superseded must commit poison before the before-unlock barrier"
        );
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            1,
            "B must not invoke transport while post-dispatch Superseded A is blocked at the poison-before-unlock barrier"
        );
        assert!(
            !b_caller_task.is_finished(),
            "B must remain waiting while post-dispatch Superseded A is blocked at the poison-before-unlock barrier"
        );
        a_worker.release_before_unlock_barrier();
        let a_result = a_caller_task
            .wait("post-dispatch Superseded A caller")
            .await;
        assert!(
            a_result.is_err(),
            "post-dispatch Superseded must still fail the caller"
        );
        a_worker
            .join("post-dispatch Superseded A worker")
            .await
            .expect("post-dispatch Superseded A worker");
        assert!(
            manager.queue_mutation_poisoned(),
            "closure Superseded after dispatch must be Ambiguous and poison, never NotDispatched"
        );

        let b_result = b_caller_task
            .wait("B after post-dispatch Superseded A")
            .await;
        assert!(
            b_result.is_err(),
            "B must be rejected by poison, not admitted"
        );
        b_worker
            .join("B worker after poison")
            .await
            .expect("B worker");
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            1,
            "poisoned B must not invoke transport"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn simulated_stale_epoch_change_after_gate_wait_is_not_dispatched_without_poison() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 40);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                fake_explicit_proven_terminal(Ok("a"))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "A entering dispatch for stale-snapshot test").await;

        let transport_calls = Arc::new(AtomicUsize::new(0));
        let b_transport = Arc::clone(&transport_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("b"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker.wait_at_gate("stale B waiting behind A").await;
        assert_eq!(transport_calls.load(Ordering::SeqCst), 0);
        assert!(!b_caller_task.is_finished());

        // Simulated stale local epoch/state change only, NOT a real reconnect.
        simulate_stale_local_epoch_change(&manager);
        a_release.release("release A before stale B");
        let a_result = a_caller_task.wait("A caller before stale B").await;
        assert_eq!(a_result, Ok("a"));
        a_worker
            .join("A worker before stale B")
            .await
            .expect("A worker");

        let b_result = b_caller_task.wait("stale B caller").await;
        assert_eq!(
            b_result,
            Err(BridgeError::Superseded),
            "B's pre-wait snapshot must be rejected after the simulated stale epoch change instead of retargeting"
        );
        b_worker
            .join("stale B worker")
            .await
            .expect("stale B worker");
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            0,
            "pre-dispatch rejection must occur before the closure/dispatch boundary"
        );
        assert!(
            !manager.queue_mutation_poisoned(),
            "backend pre-dispatch validation must not poison the gate"
        );

        let current = manager
            .queue_mutation_snapshot()
            .expect("fresh snapshot after simulated stale epoch change");
        let c_transport = Arc::clone(&transport_calls);
        let (c_caller, c_worker) = manager.spawn_detached_queue_mutation(
            current,
            move |_binding: QueueSnapshotBinding| async move {
                c_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("c"))
            },
        );
        let mut c_worker = WorkerGuard::new(c_worker);
        let mut c_caller_task = CallerTaskGuard::spawn(c_caller);
        let c_result = c_caller_task
            .wait("fresh C after stale B")
            .await
            .expect("fresh snapshot must be admitted");
        assert_eq!(c_result, "c");
        c_worker
            .join("fresh C worker")
            .await
            .expect("fresh C worker");
        assert_eq!(transport_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn panicking_worker_poisons_gate_before_unlock() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 50);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");
        let guard_events = Arc::new(QueueMutationGuardEventRecorder::new());
        manager.set_queue_mutation_guard_event_recorder(Arc::clone(&guard_events));

        let (entered_tx, entered_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        let mut release = ReleaseGuard::new(release_tx);
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                let _ = entered_tx.send(());
                let _ = release_rx.await;
                panic!("queue mutation worker panic");
                #[allow(unreachable_code)]
                {
                    fake_explicit_proven_terminal(Ok::<(), BridgeError>(()))
                }
            },
        );
        let mut worker = WorkerGuard::new(worker);
        let a_worker_id = worker.get().worker_id();
        let mut caller_task = CallerTaskGuard::spawn(caller);
        signal_bounded(entered_rx, "panicking worker entering dispatch").await;

        let transport_calls = Arc::new(AtomicUsize::new(0));
        let b_transport = Arc::clone(&transport_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok(()))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let b_worker_id = b_worker.get().worker_id();
        assert_ne!(
            a_worker_id, b_worker_id,
            "guard events must identify unique worker identities for A and already-queued B"
        );
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker
            .wait_at_gate("B actively waiting before A panic")
            .await;
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            0,
            "B must not invoke transport while waiting before A panic"
        );
        assert!(!b_caller_task.is_finished());

        release.release("let A panic while B is waiting");
        let join = worker.join("panicking worker").await;
        let error = join.expect_err("panicking worker must not join successfully");
        assert!(error.is_panic(), "worker join error must be panic: {error}");
        assert_exact_poison_before_permit_release(&guard_events, a_worker_id, "panicking worker");
        let caller_result = caller_task.wait("panicking worker caller").await;
        assert!(
            caller_result.is_err(),
            "panicking worker must fail the caller instead of reporting success"
        );
        assert!(
            manager.queue_mutation_poisoned(),
            "panicking armed worker must poison the gate before permit release"
        );
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            0,
            "B must not run after A panics before poison/permit release"
        );

        let b_result = b_caller_task.wait("B after worker panic").await;
        assert!(b_result.is_err(), "poisoned gate must reject B after panic");
        b_worker
            .join("B worker after panic")
            .await
            .expect("B worker");
        assert_eq!(transport_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_worker_poisons_gate_before_unlock() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 60);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");
        let guard_events = Arc::new(QueueMutationGuardEventRecorder::new());
        manager.set_queue_mutation_guard_event_recorder(Arc::clone(&guard_events));

        let (entered_tx, entered_rx) = oneshot::channel();
        let (caller, worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                let _ = entered_tx.send(());
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                {
                    fake_explicit_proven_terminal(Ok::<(), BridgeError>(()))
                }
            },
        );
        let mut worker = WorkerGuard::new(worker);
        let a_worker_id = worker.get().worker_id();
        let mut caller_task = CallerTaskGuard::spawn(caller);
        signal_bounded(entered_rx, "aborted worker entering dispatch").await;

        let transport_calls = Arc::new(AtomicUsize::new(0));
        let b_transport = Arc::clone(&transport_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok(()))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let b_worker_id = b_worker.get().worker_id();
        assert_ne!(
            a_worker_id, b_worker_id,
            "guard events must identify unique worker identities for A and already-queued B"
        );
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker
            .wait_at_gate("B actively waiting before A abort")
            .await;
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            0,
            "B must not invoke transport while waiting before A abort"
        );
        assert!(!b_caller_task.is_finished());

        worker.request_abort();
        let join = worker.join("aborted worker").await;
        let error = join.expect_err("aborted worker must not join successfully");
        assert!(
            error.is_cancelled(),
            "worker join error must be cancellation: {error}"
        );
        assert_exact_poison_before_permit_release(&guard_events, a_worker_id, "aborted worker");
        let caller_result = caller_task.wait("aborted worker caller").await;
        assert!(
            caller_result.is_err(),
            "aborted worker must fail the caller instead of reporting success"
        );
        assert!(
            manager.queue_mutation_poisoned(),
            "aborted armed worker must poison the gate before permit release"
        );
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            0,
            "B must not run after A abort before poison/permit release"
        );

        let b_result = b_caller_task.wait("B after worker abort").await;
        assert!(b_result.is_err(), "poisoned gate must reject B after abort");
        b_worker
            .join("B worker after abort")
            .await
            .expect("B worker");
        assert_eq!(transport_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn queue_mutation_gates_are_isolated_per_manager() {
        let manager_a = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager_a, 70);
        let snapshot_a = manager_a
            .queue_mutation_snapshot()
            .expect("manager A snapshot");
        let manager_b = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager_b, 80);
        let snapshot_b = manager_b
            .queue_mutation_snapshot()
            .expect("manager B snapshot");

        let calls_a = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let a_calls = Arc::clone(&calls_a);
        let (a_caller, a_worker) = manager_a.spawn_detached_queue_mutation(
            snapshot_a,
            move |_binding: QueueSnapshotBinding| async move {
                a_calls.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                QueueMutationCompletion::RequestResult(Err::<&'static str, BridgeError>(
                    BridgeError::BulkUnconfirmed,
                ))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "manager A entering dispatch").await;

        let calls_b = Arc::new(AtomicUsize::new(0));
        let b_calls = Arc::clone(&calls_b);
        let (b_caller, b_worker) = manager_b.spawn_detached_queue_mutation(
            snapshot_b,
            move |_binding: QueueSnapshotBinding| async move {
                b_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("manager-b"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        let b_result = b_caller_task
            .wait("manager B while manager A blocked")
            .await
            .expect("manager B gate must not be blocked by manager A");
        assert_eq!(b_result, "manager-b");
        b_worker
            .join("manager B worker")
            .await
            .expect("manager B worker");
        assert_eq!(
            calls_a.load(Ordering::SeqCst),
            1,
            "manager A's worker must still be holding its own gate"
        );
        assert_eq!(calls_b.load(Ordering::SeqCst), 1);
        assert!(
            !a_caller_task.is_finished(),
            "manager A's caller must remain blocked while manager B completes"
        );

        a_release.release("release manager A");
        let a_result = a_caller_task.wait("manager A caller").await;
        assert!(a_result.is_err());
        a_worker
            .join("manager A worker")
            .await
            .expect("manager A worker");
        assert!(
            manager_a.queue_mutation_poisoned(),
            "ambiguous terminal must poison only manager A"
        );
        assert!(
            !manager_b.queue_mutation_poisoned(),
            "manager B must not inherit manager A's poison"
        );

        let rejected_calls = Arc::clone(&calls_a);
        let (rejected_caller, rejected_worker) = manager_a.spawn_detached_queue_mutation(
            snapshot_a,
            move |_binding: QueueSnapshotBinding| async move {
                rejected_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok(()))
            },
        );
        let mut rejected_worker = WorkerGuard::new(rejected_worker);
        let mut rejected_caller_task = CallerTaskGuard::spawn(rejected_caller);
        assert!(
            rejected_caller_task
                .wait("manager A after poison")
                .await
                .is_err(),
            "manager A must reject after its own poison"
        );
        rejected_worker
            .join("manager A rejected worker")
            .await
            .expect("manager A rejected worker");
        assert_eq!(calls_a.load(Ordering::SeqCst), 1);

        let next_calls = Arc::clone(&calls_b);
        let (next_caller, next_worker) = manager_b.spawn_detached_queue_mutation(
            snapshot_b,
            move |_binding: QueueSnapshotBinding| async move {
                next_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("still-open"))
            },
        );
        let mut next_worker = WorkerGuard::new(next_worker);
        let mut next_caller_task = CallerTaskGuard::spawn(next_caller);
        let next_result = next_caller_task
            .wait("manager B after manager A poison")
            .await
            .expect("manager B must remain usable after manager A is poisoned");
        assert_eq!(next_result, "still-open");
        next_worker
            .join("manager B next worker")
            .await
            .expect("manager B next worker");
        assert_eq!(calls_b.load(Ordering::SeqCst), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn acknowledged_but_unterminated_request_is_ambiguous_and_poisons() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 90);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let transport_calls = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let a_transport = Arc::clone(&transport_calls);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                a_transport.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                // An ordinary HTTP request acknowledgement is not proof that
                // the daemon's asynchronous queue mutation is terminal. It
                // must be classified Ambiguous and poison, never release.
                QueueMutationCompletion::RequestResult(Ok::<&'static str, BridgeError>("accepted"))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "acknowledged A entering dispatch").await;

        let b_transport = Arc::clone(&transport_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_transport.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("next"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker
            .wait_at_gate("B waiting behind acknowledged-but-unterminated A")
            .await;
        assert_eq!(transport_calls.load(Ordering::SeqCst), 1);
        assert!(!b_caller_task.is_finished());

        a_worker.arm_before_unlock_barrier();
        a_release.release("release acknowledged-but-unterminated A");
        a_worker
            .wait_at_before_unlock_barrier("acknowledged A blocked at poison-before-unlock barrier")
            .await;
        assert!(
            manager.queue_mutation_poisoned(),
            "acknowledged-but-unterminated A must commit poison before the before-unlock barrier"
        );
        assert_eq!(
            transport_calls.load(Ordering::SeqCst),
            1,
            "B must not invoke transport while acknowledged A is blocked at the poison-before-unlock barrier"
        );
        assert!(
            !b_caller_task.is_finished(),
            "B must remain waiting while acknowledged A is blocked at the poison-before-unlock barrier"
        );
        a_worker.release_before_unlock_barrier();
        let a_result = a_caller_task.wait("acknowledged A caller").await;
        assert!(
            a_result.is_err(),
            "ordinary request acknowledgement must not surface as a terminal success"
        );
        assert!(
            !matches!(a_result, Err(BridgeError::Superseded)),
            "acknowledged request is ambiguous after dispatch, not a pre-dispatch Superseded refusal"
        );
        a_worker
            .join("acknowledged A worker")
            .await
            .expect("acknowledged A worker");
        assert!(
            manager.queue_mutation_poisoned(),
            "acknowledged-but-unterminated queue mutation must poison before unlock"
        );

        let b_result = b_caller_task
            .wait("B after acknowledged-but-unterminated A")
            .await;
        assert!(
            b_result.is_err(),
            "poison must reject B instead of admitting it after an ordinary ack"
        );
        b_worker
            .join("B after acknowledged-but-unterminated A")
            .await
            .expect("B worker");
        assert_eq!(transport_calls.load(Ordering::SeqCst), 1);
        assert!(manager.queue_mutation_poisoned());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn bounded_admission_rejects_excess_before_spawn_and_releases_on_completion() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 100);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let dispatch_calls = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let a_calls = Arc::clone(&dispatch_calls);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                a_calls.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                fake_explicit_proven_terminal(Ok("a"))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "bounded admission A entering dispatch").await;

        let b_calls = Arc::clone(&dispatch_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("b"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker.wait_at_gate("bounded admission B waiting").await;

        let c_calls = Arc::clone(&dispatch_calls);
        let (c_caller, c_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                c_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("c"))
            },
        );
        let mut c_worker = WorkerGuard::new(c_worker);
        let mut c_caller_task = CallerTaskGuard::spawn(c_caller);
        c_worker.wait_at_gate("bounded admission C waiting").await;

        let d_calls = Arc::clone(&dispatch_calls);
        let (d_caller, d_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                d_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("d"))
            },
        );
        let mut d_worker = WorkerGuard::new(d_worker);
        let mut d_caller_task = CallerTaskGuard::spawn(d_caller);
        d_worker.wait_at_gate("bounded admission D waiting").await;

        assert_eq!(
            QUEUE_MUTATION_ADMISSION_LIMIT, 4,
            "this test asserts the exact fixed admission bound"
        );
        let excess_calls = Arc::clone(&dispatch_calls);
        let (excess_caller, mut excess_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                excess_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("excess"))
            },
        );
        assert!(
            !excess_worker.has_worker_task(),
            "excess request must create no detached worker task"
        );
        let excess_join = tokio::time::timeout(QUEUE_GATE_TEST_WAIT, excess_worker.join())
            .await
            .expect("excess worker join must be immediately ready");
        assert!(
            excess_join.is_ok(),
            "excess request has no task to join and must join cleanly"
        );
        let excess_result = tokio::time::timeout(QUEUE_GATE_TEST_WAIT, excess_caller.wait())
            .await
            .expect("excess caller result must be immediately ready");
        assert_eq!(
            excess_result,
            Err(BridgeError::BulkUnconfirmed),
            "excess admission must fail closed with the stable sanitized existing error"
        );
        assert_eq!(
            dispatch_calls.load(Ordering::SeqCst),
            1,
            "only the gate holder may dispatch while all admission slots are occupied"
        );

        a_release.release("release bounded admission A");
        let a_result = a_caller_task.wait("bounded admission A caller").await;
        assert_eq!(a_result, Ok("a"));
        a_worker
            .join("bounded admission A worker")
            .await
            .expect("bounded admission A worker");

        let b_result = b_caller_task.wait("bounded admission B caller").await;
        assert_eq!(b_result, Ok("b"));
        b_worker
            .join("bounded admission B worker")
            .await
            .expect("bounded admission B worker");
        let c_result = c_caller_task.wait("bounded admission C caller").await;
        assert_eq!(c_result, Ok("c"));
        c_worker
            .join("bounded admission C worker")
            .await
            .expect("bounded admission C worker");
        let d_result = d_caller_task.wait("bounded admission D caller").await;
        assert_eq!(d_result, Ok("d"));
        d_worker
            .join("bounded admission D worker")
            .await
            .expect("bounded admission D worker");
        assert_eq!(
            dispatch_calls.load(Ordering::SeqCst),
            4,
            "all four admitted requests complete and the excess request never dispatches"
        );

        let next_calls = Arc::clone(&dispatch_calls);
        let (next_caller, next_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                next_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("next"))
            },
        );
        assert!(
            next_worker.has_worker_task(),
            "admission must be released after all admitted completions"
        );
        let mut next_worker = WorkerGuard::new(next_worker);
        let mut next_caller_task = CallerTaskGuard::spawn(next_caller);
        let next_result = next_caller_task
            .wait("bounded admission next caller")
            .await
            .expect("admission must be reusable after completion");
        assert_eq!(next_result, "next");
        next_worker
            .join("bounded admission next worker")
            .await
            .expect("bounded admission next worker");
        assert_eq!(dispatch_calls.load(Ordering::SeqCst), 5);
        assert!(
            !manager.queue_mutation_poisoned(),
            "admission rejection and explicit terminals must not poison the gate"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_admitted_worker_releases_admission_without_poison() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 110);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let dispatch_calls = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let (a_release_tx, a_release_rx) = oneshot::channel();
        let mut a_release = ReleaseGuard::new(a_release_tx);
        let a_calls = Arc::clone(&dispatch_calls);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                a_calls.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                let _ = a_release_rx.await;
                fake_explicit_proven_terminal(Ok("a"))
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "abort admission A entering dispatch").await;

        let b_calls = Arc::clone(&dispatch_calls);
        let (b_caller, b_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                b_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("b"))
            },
        );
        let mut b_worker = WorkerGuard::new(b_worker);
        let mut b_caller_task = CallerTaskGuard::spawn(b_caller);
        b_worker.wait_at_gate("abort admission B waiting").await;

        let c_calls = Arc::clone(&dispatch_calls);
        let (c_caller, c_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                c_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("c"))
            },
        );
        let mut c_worker = WorkerGuard::new(c_worker);
        let mut c_caller_task = CallerTaskGuard::spawn(c_caller);
        c_worker.wait_at_gate("abort admission C waiting").await;

        let d_calls = Arc::clone(&dispatch_calls);
        let (d_caller, d_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                d_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("d"))
            },
        );
        let mut d_worker = WorkerGuard::new(d_worker);
        let mut d_caller_task = CallerTaskGuard::spawn(d_caller);
        d_worker.wait_at_gate("abort admission D waiting").await;

        let excess_calls = Arc::clone(&dispatch_calls);
        let (excess_caller, mut excess_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                excess_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("excess"))
            },
        );
        assert!(!excess_worker.has_worker_task());
        let excess_join = tokio::time::timeout(QUEUE_GATE_TEST_WAIT, excess_worker.join())
            .await
            .expect("excess worker join must be immediately ready");
        assert!(excess_join.is_ok());
        let excess_result = tokio::time::timeout(QUEUE_GATE_TEST_WAIT, excess_caller.wait())
            .await
            .expect("excess caller result must be immediately ready");
        assert_eq!(excess_result, Err(BridgeError::BulkUnconfirmed));

        d_worker.request_abort();
        let d_join = d_worker.join("abort admission D waiting worker").await;
        assert!(
            d_join
                .expect_err("aborted waiting worker must be cancelled")
                .is_cancelled(),
            "aborted worker must report cancellation"
        );
        let d_caller_result = d_caller_task.wait("abort admission D caller").await;
        assert!(
            d_caller_result.is_err(),
            "aborted worker must fail its caller instead of reporting success"
        );
        assert!(
            !manager.queue_mutation_poisoned(),
            "aborting a worker before it owns the gate guard must not poison"
        );
        assert_eq!(dispatch_calls.load(Ordering::SeqCst), 1);

        let e_calls = Arc::clone(&dispatch_calls);
        let (e_caller, e_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                e_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("e"))
            },
        );
        assert!(
            e_worker.has_worker_task(),
            "aborting an admitted waiter must release its admission slot"
        );
        let mut e_worker = WorkerGuard::new(e_worker);
        let mut e_caller_task = CallerTaskGuard::spawn(e_caller);
        e_worker.wait_at_gate("abort admission E waiting").await;
        assert_eq!(dispatch_calls.load(Ordering::SeqCst), 1);

        a_release.release("release abort admission A");
        let a_result = a_caller_task.wait("abort admission A caller").await;
        assert_eq!(a_result, Ok("a"));
        a_worker
            .join("abort admission A worker")
            .await
            .expect("abort admission A worker");
        let b_result = b_caller_task.wait("abort admission B caller").await;
        assert_eq!(b_result, Ok("b"));
        b_worker
            .join("abort admission B worker")
            .await
            .expect("abort admission B worker");
        let c_result = c_caller_task.wait("abort admission C caller").await;
        assert_eq!(c_result, Ok("c"));
        c_worker
            .join("abort admission C worker")
            .await
            .expect("abort admission C worker");
        let e_result = e_caller_task.wait("abort admission E caller").await;
        assert_eq!(e_result, Ok("e"));
        e_worker
            .join("abort admission E worker")
            .await
            .expect("abort admission E worker");
        assert_eq!(
            dispatch_calls.load(Ordering::SeqCst),
            4,
            "excess and aborted-before-dispatch requests must never invoke transport"
        );
        assert!(
            !manager.queue_mutation_poisoned(),
            "clean completion and pre-dispatch abort must not poison"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn aborted_in_flight_worker_releases_admission_slot_and_poisons() {
        let manager = Arc::new(ConnectionManager::default());
        arm_queue_mutation_target(&manager, 120);
        let snapshot = manager
            .queue_mutation_snapshot()
            .expect("initial queue mutation snapshot");

        let dispatch_calls = Arc::new(AtomicUsize::new(0));
        let (a_entered_tx, a_entered_rx) = oneshot::channel();
        let a_calls = Arc::clone(&dispatch_calls);
        let (a_caller, a_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                a_calls.fetch_add(1, Ordering::SeqCst);
                let _ = a_entered_tx.send(());
                std::future::pending::<()>().await;
                #[allow(unreachable_code)]
                {
                    fake_explicit_proven_terminal(Ok::<(), BridgeError>(()))
                }
            },
        );
        let mut a_worker = WorkerGuard::new(a_worker);
        let mut a_caller_task = CallerTaskGuard::spawn(a_caller);
        signal_bounded(a_entered_rx, "in-flight abort A entering dispatch").await;
        assert_eq!(
            manager.queue_mutation_gate.admission.available_permits(),
            QUEUE_MUTATION_ADMISSION_LIMIT - 1,
            "an admitted in-flight worker must own exactly one admission permit"
        );

        a_worker.request_abort();
        let a_join = a_worker.join("in-flight abort A worker").await;
        assert!(a_join
            .expect_err("aborted in-flight worker must be cancelled")
            .is_cancelled());
        assert!(
            manager.queue_mutation_poisoned(),
            "aborting an armed in-flight guard must poison before permit release"
        );
        let a_result = a_caller_task.wait("in-flight abort A caller").await;
        assert!(a_result.is_err());
        assert_eq!(
            manager.queue_mutation_gate.admission.available_permits(),
            QUEUE_MUTATION_ADMISSION_LIMIT,
            "aborted in-flight worker must release its admission permit"
        );

        let e_calls = Arc::clone(&dispatch_calls);
        let (e_caller, e_worker) = manager.spawn_detached_queue_mutation(
            snapshot,
            move |_binding: QueueSnapshotBinding| async move {
                e_calls.fetch_add(1, Ordering::SeqCst);
                fake_explicit_proven_terminal(Ok("e"))
            },
        );
        assert!(
            e_worker.has_worker_task(),
            "admission must remain usable after an aborted in-flight worker"
        );
        let mut e_worker = WorkerGuard::new(e_worker);
        let mut e_caller_task = CallerTaskGuard::spawn(e_caller);
        let e_result = e_caller_task.wait("in-flight abort next caller").await;
        assert!(
            e_result.is_err(),
            "poison must reject the next admitted worker without dispatch"
        );
        e_worker
            .join("in-flight abort next worker")
            .await
            .expect("in-flight abort next worker");
        assert_eq!(
            dispatch_calls.load(Ordering::SeqCst),
            1,
            "only the aborted in-flight worker may have invoked transport"
        );
    }

    #[test]
    fn guard_event_recorder_overflow_fails_closed_without_panicking_record() {
        let recorder = QueueMutationGuardEventRecorder::new();
        for index in 0..QUEUE_MUTATION_GUARD_EVENT_CAPACITY {
            recorder.record(QueueMutationGuardEvent::PoisonCommitted {
                worker_id: index as u64,
            });
        }
        recorder.record(QueueMutationGuardEvent::AfterPermitDrop {
            worker_id: u64::MAX,
        });
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = recorder.snapshot();
        }));
        assert!(
            panic.is_err(),
            "recorder overflow must fail snapshot deterministically instead of returning partial events"
        );
    }
}
