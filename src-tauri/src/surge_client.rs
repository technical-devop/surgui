use std::collections::HashSet;
use std::fmt;
use std::time::Duration;

use reqwest::header::{ACCEPT, CONTENT_TYPE};
use reqwest::{redirect::Policy, Certificate, Client, StatusCode};
use serde::{Deserialize, Serialize};
use url::{Host, Url};

/// Upper bound for an untrusted `/list` JSON body (1 MiB).
const MAX_BODY_BYTES: u64 = 1024 * 1024;

/// Upper bound for a user-supplied download URL (8 KiB).
///
/// The exact query string is forwarded verbatim, so a bounded cap keeps a
/// hostile or malformed URL from being relayed to the daemon.
const MAX_URL_BYTES: usize = 8 * 1024;

/// Upper bound for per-item ids returned by a bulk control route. The `/list`
/// body is already capped at `MAX_BODY_BYTES`, so this is a second, explicit
/// guard against pathological ids.
const MAX_BULK_ID_BYTES: usize = 1024;

/// Fixed, display-safe replacement for every daemon per-item error string.
///
/// The daemon's raw text can contain a bearer token, signed URL, or local
/// path, so it never crosses IPC or reaches a log. Only the validated item id
/// and the success/failure bit are preserved.
const BULK_ITEM_ERROR_MESSAGE: &str = "Daemon reported an error for this item.";

/// Upper bound for the number of per-item results accepted from a bulk route.
const MAX_BULK_RESULT_ITEMS: usize = 100_000;

/// Fixed availability marker returned by the pinned `GET /collision-recovery`
/// route. The local contract always carries this marker, never a wire value.
const COLLISION_RECOVERY_STATUS: &str = "recovery_record_present";

/// Upper bound for a collision recovery job id, matching the pinned daemon
/// `validCollisionRecoveryJobID` contract.
const MAX_COLLISION_RECOVERY_ID_BYTES: usize = 512;

/// Upper bound for untrusted record incarnation/retirement reply bodies.
const MAX_RECORD_RETIREMENT_BODY_BYTES: u64 = 16 * 1024;

/// Canonical daemon-owned record incarnation token length (lowercase UUID).
const RECORD_INCARNATION_BYTES: usize = 36;

/// Upper bound for an untrusted `/collision-recovery` JSON body. The daemon's
/// response is a tiny flat object; a narrow cap keeps hostile responses from
/// forcing a large allocation.
const MAX_COLLISION_RECOVERY_BODY_BYTES: u64 = 16 * 1024;

/// UTF-8 byte bound for one structurally valid basename hint from a recovery
/// lookup. A bound is not a secrecy claim: arbitrary filenames can be
/// credential-like user content, and this module never treats a basename as
/// proven secret-free or ownership-verified.
const MAX_COLLISION_RECOVERY_NAME_BYTES: usize = 255;

/// Largest integer exactly representable as a JavaScript `Number`.
///
/// Rate values are kept within `[0, MAX_RATE_LIMIT_BPS]` so a global limit can
/// cross the Tauri/JS boundary without precision loss.
pub const MAX_RATE_LIMIT_BPS: i64 = 9_007_199_254_740_991;

/// Pinned `network.max_concurrent_downloads` contract from Surge v0.13.0.
pub const MAX_CONCURRENT_DOWNLOADS_MIN: i64 = 1;
pub const MAX_CONCURRENT_DOWNLOADS_MAX: i64 = 10;
pub const MAX_CONCURRENT_DOWNLOADS_DEFAULT: i64 = 3;

/// Pinned `general.default_download_dir` contract from Surge v0.13.0
/// (`internal/config/settings.go` `DefaultSettings`).
/// Empty means the daemon's current directory. A non-empty value must be an
/// existing directory on the daemon host (`os.Stat` + `IsDir`); the daemon
/// rejects anything else with 400. The setting needs no restart and only
/// affects downloads added after the save — already-queued records keep the
/// `DestPath` resolved at add time.
pub const MAX_DOWNLOAD_DIR_LEN: usize = 4096;

/// Exact duplicate-rejection message emitted by released Surge v0.13.0 when
/// headless mode refuses an already-queued download (`cmd/root_downloads.go`,
/// unchanged from v0.12.2). The 409 status alone does not prove a duplicate,
/// so the message is matched case-insensitively in addition to
/// `status == "error"`.
const DUPLICATE_MESSAGE: &str = "Download rejected: Duplicate download detected (Headless mode)";

/// Bounded round-trip for the authenticated `/list` probe.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
/// Bounded wait for the `/events` TCP+TLS+response-header handshake. Once the
/// headers arrive the established body may stay idle indefinitely.
const EVENT_STREAM_HANDSHAKE_TIMEOUT: Duration = CONNECT_TIMEOUT;

/// Pinned managed-mode origin.
///
/// Managed mode always talks to the locally spawned Surge daemon over TLS at
/// this exact origin. It takes no endpoint argument and never falls back to
/// plain HTTP or any other host/port.
pub const MANAGED_BASE_URL: &str = "https://127.0.0.1:1700";

/// Upper bound for the per-launch PEM CA bundle (64 KiB).
///
/// Rejects empty/oversized input before parsing so a hostile caller cannot
/// force a large allocation; the bytes themselves are never logged.
const MAX_CA_PEM_BYTES: usize = 64 * 1024;

/// One entry of the Surge `/list` payload (released Surge v0.13.0
/// `internal/types/models.go` `DownloadStatus`).
///
/// `total_size`, `downloaded` and `eta` are Go `int64` (`eta == -1` means
/// unknown), so they are `i64` here. `connections` is Go `int` (widened to
/// `i64` for 32/64-bit portability), `added_at`/`time_taken` are Go `int64`,
/// `avg_speed` is Go `float64`. `dest_path`/`error` are `omitempty` in Go and
/// `rate_limit`/`rate_limit_set` are only present when a cap is set, so all
/// four are `Option`. v0.13.0 adds optional forward-compatible fields
/// (`phase`, `max_connections`, `artifact`, `error_code`, `moving`,
/// `processing`, `processed`, `hook_error`, `file_missing`,
/// `category_override`, timestamps); unknown fields are ignored so a
/// server-side schema addition stays forward compatible. `moving`,
/// `processing`, `processed` and `file_missing` are Go `omitempty` booleans,
/// so absent means false. `hook_error` is retained only to detect failure; it
/// is never logged or projected because it can contain a command or secrets.
/// `/list` does not emit the progress stream's `completed_ranges`.
#[derive(Clone, Deserialize)]
pub struct Download {
    pub id: String,
    pub url: String,
    pub filename: String,
    pub total_size: i64,
    pub downloaded: i64,
    pub progress: f64,
    pub speed: f64,
    pub status: String,
    pub eta: i64,
    #[serde(default)]
    pub moving: bool,
    #[serde(default)]
    pub file_missing: bool,
    #[serde(default)]
    pub phase: Option<String>,
    /// Daemon-owned immutable identity from this same `/list` row snapshot.
    /// Absent on legacy rows and older daemons; never synthesized by a client.
    #[serde(default)]
    pub incarnation: Option<String>,
    #[serde(default)]
    pub category_override: Option<String>,
    #[serde(default)]
    pub processing: bool,
    #[serde(default)]
    pub processed: bool,
    #[serde(default)]
    pub hook_error: Option<String>,
    #[serde(default)]
    pub connections: i64,
    #[serde(default)]
    pub added_at: i64,
    #[serde(default)]
    pub time_taken: i64,
    #[serde(default)]
    pub avg_speed: f64,
    #[serde(default)]
    pub dest_path: Option<String>,
    #[serde(default)]
    pub error: Option<String>,
    #[serde(default)]
    pub rate_limit: Option<i64>,
    #[serde(default)]
    pub rate_limit_set: Option<bool>,
}

impl fmt::Debug for Download {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never emit id, url, filename, status, dest_path, error, or
        // response content (id can be user-provided and status is
        // server-controlled; the rest may carry signed secrets or
        // private paths). Numeric/bool metrics only.
        f.debug_struct("Download")
            .field("total_size", &self.total_size)
            .field("downloaded", &self.downloaded)
            .field("progress", &self.progress)
            .field("speed", &self.speed)
            .field("eta", &self.eta)
            .field("moving", &self.moving)
            .field("file_missing", &self.file_missing)
            .field("processing", &self.processing)
            .field("processed", &self.processed)
            .field("connections", &self.connections)
            .field("added_at", &self.added_at)
            .field("time_taken", &self.time_taken)
            .field("avg_speed", &self.avg_speed)
            .field("rate_limit", &self.rate_limit)
            .field("rate_limit_set", &self.rate_limit_set)
            .finish()
    }
}

/// Authenticated handle to a Surge instance.
///
/// Holds the bearer token in memory only (never persisted, never logged) so
/// future Tauri commands can re-query the instance.
pub struct SurgeClient {
    client: Client,
    admission_client: Client,
    /// Same security posture as `client`, but with no whole-request timeout so
    /// the indefinite `/events` SSE response is never cut at 10 seconds. Only
    /// connect/handshake is bounded.
    stream_client: Client,
    base_url: String,
    token: String,
    downloads: Vec<Download>,
}

impl fmt::Debug for SurgeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never print base_url (private tailnet hostname), download URLs
        // (they may carry signed secrets), the bearer token, or response
        // bodies. Only the count is safe to log.
        f.debug_struct("SurgeClient")
            .field("download_count", &self.downloads.len())
            .finish()
    }
}

/// Connection failure. Carries no bearer token and no response body, so both
/// `Display` and `Debug` are safe to log.
#[derive(Clone, PartialEq, Eq)]
pub enum ConnectError {
    InvalidEndpoint(String),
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
    /// Interactive approval is enabled on the daemon, which rejects the
    /// `collision_policy: "ask"` opt-in before admission. Retrying without the
    /// policy would drop collision protection, so the add fails closed instead.
    CollisionApprovalUnsupported,
    /// A collision decision request may have reached the daemon but its result
    /// could not be confirmed. The daemon consumes the decision on receipt, so
    /// the caller must not retry it.
    CollisionUnconfirmed,
    /// The daemon does not expose the conditional record-retirement contract
    /// (older/remote daemon or unsupported route). Nothing was removed and no
    /// legacy `/delete` fallback was attempted.
    RetireUnsupported,
    /// The selected row has no supported daemon-issued immutable identity
    /// (legacy record). Nothing was removed and no fallback was attempted.
    RetireLegacy,
    /// The captured identity no longer matches the current daemon record
    /// (row replaced, already retired, or no longer present). Nothing was
    /// retargeted or removed by this request.
    RetireStale,
    /// The request or daemon row carried a malformed identity/token; nothing
    /// was sent or removed.
    RetireMalformed,
    /// Conditional record retirement may have reached the daemon but its
    /// durable settlement could not be confirmed. It may settle later or after
    /// a daemon restart, so the caller must not retry automatically.
    RetireUnconfirmed,
}

impl fmt::Debug for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(reason) => {
                f.debug_tuple("InvalidEndpoint").field(reason).finish()
            }
            Self::EmptyToken => write!(f, "EmptyToken"),
            Self::Unauthorized => write!(f, "Unauthorized"),
            Self::Network => write!(f, "Network"),
            Self::Timeout => write!(f, "Timeout"),
            Self::BodyTooLarge => write!(f, "BodyTooLarge"),
            Self::InvalidResponse => write!(f, "InvalidResponse"),
            Self::RateUnconfirmed => write!(f, "RateUnconfirmed"),
            Self::SettingsConflict => write!(f, "SettingsConflict"),
            Self::SettingsUnconfirmed => write!(f, "SettingsUnconfirmed"),
            Self::BulkUnconfirmed => write!(f, "BulkUnconfirmed"),
            Self::CollisionApprovalUnsupported => write!(f, "CollisionApprovalUnsupported"),
            Self::CollisionUnconfirmed => write!(f, "CollisionUnconfirmed"),
            Self::RetireUnsupported => write!(f, "RetireUnsupported"),
            Self::RetireLegacy => write!(f, "RetireLegacy"),
            Self::RetireStale => write!(f, "RetireStale"),
            Self::RetireMalformed => write!(f, "RetireMalformed"),
            Self::RetireUnconfirmed => write!(f, "RetireUnconfirmed"),
        }
    }
}

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidEndpoint(reason) => write!(f, "invalid endpoint: {}", reason),
            Self::EmptyToken => write!(f, "missing bearer token"),
            Self::Unauthorized => write!(f, "unauthorized: invalid bearer token"),
            Self::Network => write!(f, "connection failed"),
            Self::Timeout => write!(f, "connection timed out"),
            Self::BodyTooLarge => write!(f, "response body too large"),
            Self::InvalidResponse => write!(f, "invalid response from server"),
            Self::RateUnconfirmed => write!(f, "rate limit state could not be confirmed"),
            Self::SettingsConflict => write!(f, "settings changed since editing began"),
            Self::SettingsUnconfirmed => write!(f, "settings change could not be confirmed"),
            Self::BulkUnconfirmed => write!(f, "bulk queue action could not be confirmed"),
            Self::CollisionApprovalUnsupported => {
                write!(
                    f,
                    "interactive approval and collision protection cannot be combined; nothing was queued"
                )
            }
            Self::CollisionUnconfirmed => {
                write!(f, "collision decision could not be confirmed")
            }
            Self::RetireUnsupported => {
                write!(f, "record retirement is not supported by this daemon")
            }
            Self::RetireLegacy => {
                write!(f, "selected record has no supported daemon-issued identity")
            }
            Self::RetireStale => {
                write!(f, "selected record no longer matches the captured identity")
            }
            Self::RetireMalformed => write!(f, "record identity is malformed"),
            Self::RetireUnconfirmed => {
                write!(
                    f,
                    "record retirement could not be confirmed; it may settle later or after restart"
                )
            }
        }
    }
}

impl std::error::Error for ConnectError {}

/// Single-step queue control actions (`cmd/http_api.go`).
///
/// `Pause` and `Resume` map to one authenticated `POST` route. Record
/// retirement is deliberately a distinct conditional operation
/// ([`SurgeClient::retire_record_only`]) that carries the immutable incarnation
/// captured from the authoritative row snapshot. The released ID-only
/// `/delete` route is preserved on the daemon for older clients but is never
/// used by this client, and the payload-deleting `/purge` route is never
/// reachable through this type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ControlAction {
    Pause,
    Resume,
}

impl ControlAction {
    /// Exact origin-form path for a released single-step control route.
    fn route(self) -> &'static str {
        match self {
            Self::Pause => "/pause",
            Self::Resume => "/resume",
        }
    }

    /// Canonical acknowledgment `status` the daemon echoes for a single-step
    /// control action. v0.12.2 `paused`/`resumed` strings remain accepted via
    /// [`Self::is_acknowledged`] for backward compatibility.
    fn acknowledged_status(self) -> &'static str {
        match self {
            Self::Pause => "pause_requested",
            Self::Resume => "resume_requested",
        }
    }

    /// True for the canonical v0.13.0 acknowledgment plus the legacy v0.12.2
    /// `paused`/`resumed` strings.
    fn is_acknowledged(self, status: &str) -> bool {
        if status == self.acknowledged_status() {
            return true;
        }
        match self {
            Self::Pause => status == "paused",
            Self::Resume => status == "resumed",
        }
    }
}

/// Released Surge v0.13.0 bulk queue actions (`cmd/http_api.go`).
///
/// Only the two all-queue routes exist here. The enum is the allowlist: there
/// is no arbitrary route string or user-supplied path, so `/purge` and every
/// other daemon route stay unreachable through this type.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BulkControlAction {
    PauseAll,
    ResumeAll,
}

/// Exact origin-form routes the bulk client is allowed to POST to.
const BULK_CONTROL_ROUTES: [&str; 2] = ["/pause-all", "/resume-all"];

impl BulkControlAction {
    /// Exact origin-form path for the released bulk route.
    fn route(self) -> &'static str {
        match self {
            Self::PauseAll => "/pause-all",
            Self::ResumeAll => "/resume-all",
        }
    }

    /// Count field the daemon echoes for this action.
    fn count_field(self) -> &'static str {
        match self {
            Self::PauseAll => "paused",
            Self::ResumeAll => "resumed",
        }
    }

    /// Route allowlist check. Kept explicit so a future variant cannot
    /// silently reach an unreviewed daemon route.
    fn is_allowlisted(self) -> bool {
        BULK_CONTROL_ROUTES.contains(&self.route())
    }
}

/// One sanitized per-item result from a bulk queue action.
///
/// `id` is the validated daemon row id. `error`, when present, is always the
/// fixed `BULK_ITEM_ERROR_MESSAGE`; the daemon's raw text is discarded so a
/// token, URL, or local path can never cross IPC. `Debug` never prints either
/// value because both are server-controlled.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkControlItemResult {
    pub id: String,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl fmt::Debug for BulkControlItemResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BulkControlItemResult")
            .field("ok", &self.ok)
            .field("has_error", &self.error.is_some())
            .finish()
    }
}

/// Validated `POST /pause-all` or `POST /resume-all` outcome.
///
/// `count` is the daemon's `paused`/`resumed` success count. It is verified to
/// equal the number of per-item results without an error, so the frontend can
/// show accepted/failed counts without trusting an inconsistent number.
#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkControlOutcome {
    pub status: String,
    pub count: u64,
    pub results: Vec<BulkControlItemResult>,
}

impl fmt::Debug for BulkControlOutcome {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BulkControlOutcome")
            .field("count", &self.count)
            .field("result_count", &self.results.len())
            .finish()
    }
}

/// Result of a released `POST /download` request.
///
/// `serde(rename_all = "camelCase")` makes Tauri return exactly `"queued"`,
/// `"pendingApproval"`, `"duplicate"` and `"collision"`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub enum AddOutcome {
    /// HTTP 200: accepted straight into the queue.
    Queued,
    /// HTTP 202: held for interactive approval (not queued yet).
    PendingApproval,
    /// HTTP 409: rejected as an already-known duplicate.
    Duplicate,
    /// HTTP 409 collision (opt-in `collision_policy: "ask"`): the destination
    /// already exists and the daemon is waiting for a one-use decision.
    Collision,
}

/// Opaque daemon decision handle returned with a collision response.
///
/// This value is a bearer-like one-use capability: it must never cross IPC or
/// be logged. It is retained only in the app process and rebound to a local
/// opaque handle before any UI sees the collision.
#[derive(Clone, PartialEq, Eq)]
pub struct CollisionChallenge {
    pub decision_id: String,
    pub filename: String,
}

impl fmt::Debug for CollisionChallenge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CollisionChallenge")
            .field("has_decision_id", &!self.decision_id.is_empty())
            .field("has_filename", &!self.filename.is_empty())
            .finish()
    }
}

/// Positive acknowledgment from `POST /download`, including the queued
/// download id the daemon assigned.
///
/// Only a confirmed HTTP 200 `queued` response carries `id`. A 202
/// `pending_approval` id is an approval-request id, not a download id, and a
/// 409 duplicate has no new id, so both keep `id == None`. The id is never
/// logged through `Debug`.
#[derive(Clone, PartialEq, Eq)]
pub struct AddReceipt {
    pub outcome: AddOutcome,
    pub id: Option<String>,
    /// Present only for [`AddOutcome::Collision`]. The decision id is a
    /// one-use daemon capability and is never logged or sent to the UI.
    pub collision: Option<CollisionChallenge>,
}

impl fmt::Debug for AddReceipt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AddReceipt")
            .field("outcome", &self.outcome)
            .field("has_id", &self.id.is_some())
            .field("has_collision", &self.collision.is_some())
            .finish()
    }
}

/// Result of an opt-in correlated admission. Only a queued receipt contains a
/// confirmed download id; admission markers are not download receipts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CorrelatedAddOutcome {
    Receipt(AddReceipt),
    AdmissionOutcomeUnknown,
    AdmissionCommittedNotScheduled,
}

/// No wire data or caller input is retained in these errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CorrelatedAddError {
    InvalidInput,
    CollisionApprovalUnsupported,
    Ambiguous,
}

impl fmt::Display for CorrelatedAddError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidInput => "Invalid admission input",
            Self::CollisionApprovalUnsupported => {
                "Collision protection is incompatible with interactive approval"
            }
            Self::Ambiguous => "Admission outcome is unconfirmed",
        })
    }
}

impl std::error::Error for CorrelatedAddError {}

/// An observation of a correlated admission, never permission to resubmit.
/// `Committed` observes the registry and managed row only: it does not prove
/// scheduling, file safety, or arbitrary integrity. `Inconclusive` does not
/// establish absence, including when the daemon reports `unavailable`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionLookupOutcome {
    Intent,
    Committed,
    Inconclusive,
}

/// Lookup errors retain neither the supplied id nor network or response data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionLookupError {
    InvalidId,
    Unauthorized,
}

impl fmt::Display for AdmissionLookupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidId => "Invalid admission id",
            Self::Unauthorized => "Admission lookup unauthorized",
        })
    }
}

impl std::error::Error for AdmissionLookupError {}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmissionLookupResponse {
    id: String,
    state: String,
}

#[derive(Serialize)]
struct RecordRetireRequest<'a> {
    incarnation: &'a str,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RecordRetireResponse {
    status: String,
    id: String,
}

pub(crate) fn valid_record_incarnation(value: &str) -> bool {
    value.len() == RECORD_INCARNATION_BYTES
        && value.bytes().enumerate().all(|(index, byte)| {
            if matches!(index, 8 | 13 | 18 | 23) {
                byte == b'-'
            } else {
                byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)
            }
        })
}

/// Classify only the patched daemon's fixed record-retirement error messages.
/// Raw response text is never returned or displayed; unrecognized failures are
/// conservative because a POST may already have reached the daemon.
fn classify_record_retire_failure(status: StatusCode, body: &str) -> ConnectError {
    match status {
        StatusCode::BAD_REQUEST => ConnectError::RetireMalformed,
        StatusCode::NOT_FOUND => {
            if body.contains("Download not found") {
                ConnectError::RetireStale
            } else {
                ConnectError::RetireUnsupported
            }
        }
        StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED => {
            ConnectError::RetireUnsupported
        }
        StatusCode::SERVICE_UNAVAILABLE => ConnectError::RetireUnsupported,
        StatusCode::CONFLICT => {
            if body.contains("Record identity is unsupported") {
                ConnectError::RetireLegacy
            } else if body.contains("Record identity does not match")
                || body.contains("Record is already retired")
            {
                ConnectError::RetireStale
            } else {
                ConnectError::RetireUnconfirmed
            }
        }
        _ => ConnectError::RetireUnconfirmed,
    }
}

pub(crate) fn valid_canonical_admission_id(id: &str) -> bool {
    id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                b == b'-'
            } else {
                b.is_ascii_digit() || (b'a'..=b'f').contains(&b)
            }
        })
}

#[derive(Deserialize)]
struct AdmissionFailureResponse {
    code: String,
    id: String,
}

/// Released `POST /download` request body.
///
/// The URL is sent verbatim, the approval check is preserved, and
/// `collision_policy: "ask"` is included only for the opt-in managed collision
/// path. No destination path, headers or credentials are ever sent. `Debug` is
/// intentionally not derived so the URL (which may carry signed secrets) cannot
/// leak.
#[derive(Serialize)]
struct AddRequest<'a> {
    url: &'a str,
    skip_approval: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    collision_policy: Option<&'a str>,
}

/// One conflict-safe `/settings` edit. `before` is the value the UI loaded;
/// the daemon rejects the patch with 409 if the current value differs.
#[derive(Serialize)]
struct SettingsPatchBody<'a> {
    changes: Vec<SettingsChangeBody<'a>>,
}

#[derive(Serialize)]
struct SettingsChangeBody<'a> {
    category: &'a str,
    key: &'a str,
    before: i64,
    value: i64,
}

/// One conflict-safe `/settings` string edit for
/// `general.default_download_dir`. `before` is the exact value the UI loaded;
/// the daemon returns 409 when its current value differs.
#[derive(Serialize)]
struct SettingsDirChangeBody<'a> {
    category: &'a str,
    key: &'a str,
    before: &'a str,
    value: &'a str,
}

#[derive(Serialize)]
struct SettingsDirPatchBody<'a> {
    changes: Vec<SettingsDirChangeBody<'a>>,
}

/// Released Surge v0.13.0 `POST /download` response body (unchanged from
/// v0.12.2).
///
/// Only the trusted routing fields are modeled: `status` (outcome
/// discriminator), `id` (queue identifier) and `message` (duplicate
/// rejection). `filename` and any unknown fields are ignored. `Debug` is
/// intentionally not derived so a server-controlled `id`, `status` or
/// `message` can never surface through this type.
#[derive(Deserialize)]
struct AddResponse {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    message: Option<String>,
    #[serde(default)]
    decision_id: Option<String>,
    #[serde(default)]
    filename: Option<String>,
}

/// One collision decision recognized by the pinned patched daemon
/// (`POST /collision-decision`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CollisionAction {
    Cancel,
    DownloadAnyway,
    Replace,
}

impl CollisionAction {
    fn action_str(self) -> &'static str {
        match self {
            Self::Cancel => "cancel",
            Self::DownloadAnyway => "download_anyway",
            Self::Replace => "replace",
        }
    }
}

#[derive(Serialize)]
struct CollisionDecisionRequest<'a> {
    decision_id: &'a str,
    action: &'a str,
}

#[derive(Deserialize)]
struct CollisionDecisionResponse {
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    filename: Option<String>,
}

/// Authoritative result of one collision decision. The daemon consumes the
/// decision id on receipt, so any outcome other than a verified one is
/// ambiguous and must never be retried automatically.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CollisionResolution {
    Cancelled,
    Queued {
        id: Option<String>,
        filename: Option<String>,
    },
    /// The replacement target changed before the decision was applied. The
    /// daemon kept both files and did not queue anything.
    TargetChanged,
    /// The daemon no longer recognizes the decision (expired, already used, or
    /// from another daemon). Nothing was queued or replaced.
    Stale,
}

/// Local, read-only collision recovery observation.
///
/// This is intentionally not the daemon wire shape: the daemon's flat JSON is
/// projected into this local contract, dropping raw paths, job ids, markers,
/// error bodies and credentials. `Observed` always carries the fixed
/// availability marker and `ownership_verified == false`; optional names are
/// structurally validated basenames or stripped. `Unavailable` is ambiguous
/// (for example a 404) and is never proof that no record or no route exists.
///
/// Recovery basenames (`destination_name`, `working_name`, `candidate_name`)
/// are intentionally sensitive user content and may themselves be secret-like.
/// No basename character heuristic can prove a name contains no credential, so
/// these names are never logged or printed by `Debug`. They are returned only
/// by an explicit user-initiated lookup (the current app has no UI/Tauri
/// wiring for this call). Serialization and display DO reveal these names:
/// any future renderer/IPC consumer MUST treat them as sensitive (no logs,
/// telemetry, crash reports, or background/automatic lookup; display only on
/// explicit user action).
///
/// Access to an `Observed` value is construction-restricted: its payload has
/// private fields and read-only accessors, so external callers cannot fabricate
/// `ownership_verified == true` or an arbitrary status.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub enum CollisionRecoveryLookup {
    Observed(CollisionRecoveryObservation),
    Unavailable,
}

/// Construction-restricted payload of [`CollisionRecoveryLookup::Observed`].
///
/// Fields are private and only constructed by the recovery response projection
/// in this module. The fixed status marker and `ownership_verified == false`
/// are invariants of every value. Names are sensitive user content: `Debug`
/// never includes them, while `Serialize` intentionally does; consumers that
/// serialize or display this value MUST treat those names as sensitive.
#[derive(Clone, PartialEq, Eq, Serialize)]
pub struct CollisionRecoveryObservation {
    status: String,
    manifest_present: bool,
    destination_present: bool,
    working_present: bool,
    candidate_present: bool,
    ownership_verified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    destination_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    working_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    candidate_name: Option<String>,
}

impl CollisionRecoveryObservation {
    pub fn status(&self) -> &str {
        &self.status
    }

    pub fn manifest_present(&self) -> bool {
        self.manifest_present
    }

    pub fn destination_present(&self) -> bool {
        self.destination_present
    }

    pub fn working_present(&self) -> bool {
        self.working_present
    }

    pub fn candidate_present(&self) -> bool {
        self.candidate_present
    }

    /// Always `false` for the local contract; retained as an observation field
    /// so callers can assert the daemon did not claim verified ownership.
    pub fn ownership_verified(&self) -> bool {
        self.ownership_verified
    }

    /// Sensitive user content: never log. Serialization/display reveals it.
    pub fn destination_name(&self) -> Option<&str> {
        self.destination_name.as_deref()
    }

    /// Sensitive user content: never log. Serialization/display reveals it.
    pub fn working_name(&self) -> Option<&str> {
        self.working_name.as_deref()
    }

    /// Sensitive user content: never log. Serialization/display reveals it.
    ///
    /// The pinned daemon names its replacement candidate with a
    /// `.surge-backup-<digest>` suffix, but this client deliberately keeps a
    /// generic unverified basename here: it neither requires that suffix nor
    /// infers ownership from it (`ownership_verified` stays false).
    pub fn candidate_name(&self) -> Option<&str> {
        self.candidate_name.as_deref()
    }
}

impl CollisionRecoveryLookup {
    pub fn as_observed(&self) -> Option<&CollisionRecoveryObservation> {
        match self {
            Self::Observed(observation) => Some(observation),
            Self::Unavailable => None,
        }
    }
}

impl fmt::Debug for CollisionRecoveryObservation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observed")
            .field("status", &self.status)
            .field("manifest_present", &self.manifest_present)
            .field("destination_present", &self.destination_present)
            .field("working_present", &self.working_present)
            .field("candidate_present", &self.candidate_present)
            .field("ownership_verified", &self.ownership_verified)
            .field("has_destination_name", &self.destination_name.is_some())
            .field("has_working_name", &self.working_name.is_some())
            .field("has_candidate_name", &self.candidate_name.is_some())
            .finish()
    }
}

impl fmt::Debug for CollisionRecoveryLookup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Observed(observation) => fmt::Debug::fmt(observation, f),
            Self::Unavailable => write!(f, "Unavailable"),
        }
    }
}

/// Pinned `GET /collision-recovery` wire shape.
///
/// Unknown fields are ignored for forward compatibility. The raw path,
/// marker, job id and error injection fields are never modeled. `Debug` is not
/// derived because optional basename fields must never be logged verbatim.
#[derive(Deserialize)]
struct CollisionRecoveryResponse {
    status: String,
    manifest_present: bool,
    destination_present: bool,
    working_present: bool,
    candidate_present: bool,
    ownership_verified: bool,
    #[serde(default)]
    destination_name: Option<String>,
    #[serde(default)]
    working_name: Option<String>,
    #[serde(default)]
    candidate_name: Option<String>,
}

/// Released control acknowledgment body: `{"status": ..., "id": ...}`.
///
/// Only the two fields whose values are verified are modeled; unknown fields
/// are ignored for forward compatibility. `Debug` is never derived so a
/// server-controlled `id` or `status` can never surface through this type.
#[derive(Deserialize)]
struct ControlAck {
    status: String,
    id: String,
}

fn invalid(reason: &str) -> ConnectError {
    ConnectError::InvalidEndpoint(reason.to_string())
}

/// Strict endpoint validation.
///
/// Accepts only a bare origin: http(s) scheme, no userinfo, no query, no
/// fragment, and no path beyond root. Plain HTTP is restricted to IP loopback
/// or `localhost`; anything else must use HTTPS so the bearer credential is
/// never sent in cleartext off-host.
fn validate_endpoint(endpoint: &str) -> Result<String, ConnectError> {
    let url = Url::parse(endpoint).map_err(|_| invalid("unparseable endpoint"))?;
    match url.scheme() {
        "https" => {}
        "http" => match url.host() {
            Some(Host::Ipv4(addr)) if addr.is_loopback() => {}
            Some(Host::Ipv6(addr)) if addr.is_loopback() => {}
            Some(Host::Domain(domain)) if domain.eq_ignore_ascii_case("localhost") => {}
            _ => {
                return Err(invalid(
                    "plain http is only allowed for IP loopback or localhost",
                ))
            }
        },
        _ => return Err(invalid("unsupported scheme")),
    }
    if url.host_str().is_none() {
        return Err(invalid("missing host"));
    }
    if !url.username().is_empty() || url.password().is_some() {
        return Err(invalid("userinfo is not allowed in endpoint"));
    }
    if url.query().is_some() {
        return Err(invalid("query is not allowed in endpoint"));
    }
    if url.fragment().is_some() {
        return Err(invalid("fragment is not allowed in endpoint"));
    }
    if !matches!(url.path(), "" | "/") {
        return Err(invalid("path beyond root is not allowed in endpoint"));
    }
    Ok(url.origin().ascii_serialization())
}

/// Strict local validation of a `POST /download` URL.
///
/// Only an absolute `http`/`https` URL with a host and no userinfo is accepted.
/// URL parsing is used solely to validate; the caller forwards the original
/// string verbatim so a signed query string is never normalized or dropped.
/// Empty, whitespace/control-bearing, oversized, userinfo-bearing and
/// non-HTTP(S) inputs are all rejected locally as a sanitized
/// [`ConnectError::InvalidResponse`] with no network request.
pub(crate) fn validate_download_url(url: &str) -> Result<(), ConnectError> {
    if url.is_empty() || url.len() > MAX_URL_BYTES {
        return Err(ConnectError::InvalidResponse);
    }
    if url
        .bytes()
        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err(ConnectError::InvalidResponse);
    }
    let parsed = Url::parse(url).map_err(|_| ConnectError::InvalidResponse)?;
    match parsed.scheme() {
        "http" | "https" => {}
        _ => return Err(ConnectError::InvalidResponse),
    }
    if parsed.host_str().is_none() {
        return Err(ConnectError::InvalidResponse);
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(())
}

/// True only for a present, non-empty queue identifier.
fn has_nonempty_id(id: &Option<String>) -> bool {
    id.as_deref().is_some_and(|value| !value.is_empty())
}

/// Bound and sanity-check the opaque daemon decision id before retaining it.
///
/// The pinned daemon emits 32 random bytes as unpadded base64url (43 chars).
/// This accepts that shape without hard-coding it so a compatible daemon can
/// lengthen the token, while rejecting control characters that could corrupt
/// logs or request framing.
fn valid_collision_decision_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 512
        && !value.chars().any(char::is_control)
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_' || byte == b'='
        })
}

/// A collision filename is display-only. It must be non-empty, bounded, and
/// free of control characters so it cannot break the UI or logs.
fn valid_collision_filename(value: &str) -> bool {
    !value.is_empty() && value.len() <= MAX_DOWNLOAD_DIR_LEN && !value.chars().any(char::is_control)
}

/// A collision decision POST is committed by the daemon on receipt. Any
/// transport failure therefore leaves the outcome unknown, never cleanly
/// failed, so it maps to a non-retryable "unconfirmed" error.
fn map_collision_send_error(_err: reqwest::Error) -> ConnectError {
    ConnectError::CollisionUnconfirmed
}

/// Recognize the daemon's pre-acceptance 501 for `collision_policy: "ask"`
/// when interactive approval is required.
///
/// In the pinned patch this check runs in `cmd/root_downloads.go` *before*
/// `maybeRequireDownloadApproval` and before `enqueueDownloadRequest`, so the
/// request was definitively not accepted. This exact marker still must fail
/// closed: retrying without the policy would lose the daemon's fail-on-exists
/// protection through interactive approval, and a target that appears after
/// filename resolution could then be overwritten at finalization.
fn collision_policy_needs_approval(message: &[u8]) -> bool {
    const MARKER: &[u8] = b"collision_policy is not supported with interactive approval";
    message.windows(MARKER.len()).any(|window| window == MARKER)
}

/// Parse a Surge rate string with the pinned `utils.ParseRateLimit` `float64`
/// semantics.
///
/// Go does `strconv.ParseFloat(num, 64)` then `value * multiplier` (`/ 8` for
/// bits) then `math.Round`. That behavior is matched for daemon strings in the
/// JavaScript-safe range: e.g. `0.49999999999999999 B/s` parses to `0.5` in
/// `float64` and rounds to `1`, while long all-zero fractions parse to zero
/// without denominator overflow. The canonical daemon persistence `"<N> B/s"`
/// keeps an exact integer fast path so every safe integer round-trips without
/// `float64` loss. Invalid, non-finite, overflowing, and sub-byte inputs
/// (`0 < bytes < 0.5` rounding to zero, matching Go's "too small" error)
/// return `None`.
fn parse_rate_limit_string(input: &str) -> Option<i64> {
    let trimmed = input.trim();
    let lower = trimmed.to_ascii_lowercase();
    if trimmed.is_empty() || lower == "0" || lower == "\u{221e}" || lower == "unlimited" {
        return Some(0);
    }

    let compact: String = trimmed.chars().filter(|ch| *ch != ' ').collect();
    let numeric_end = compact
        .bytes()
        .take_while(|byte| byte.is_ascii_digit() || *byte == b'.')
        .count();
    if numeric_end == 0 {
        return None;
    }
    let numeric = &compact[..numeric_end];
    let supplied_unit = &compact[numeric_end..];
    let unit = if supplied_unit.is_empty() {
        "MB"
    } else {
        supplied_unit
    };
    let (multiplier, is_bits) = parse_rate_limit_unit(unit)?;

    // Exact integer fast path for the canonical daemon output `"<N> B/s"`.
    // `fmt.Sprintf("%d B/s", rate)` never emits a fraction, so every
    // JavaScript-safe integer round-trips without `float64` loss. Longer digit
    // strings that overflow `u128` fall through to the `float64` path below so
    // Go's `ParseFloat` overflow (`+Inf` with `ErrRange`) still maps to `None`.
    if supplied_unit == "B/s"
        && !numeric.contains('.')
        && !numeric.is_empty()
        && numeric.bytes().all(|byte| byte.is_ascii_digit())
    {
        if let Ok(exact) = numeric.parse::<u128>() {
            if exact == 0 {
                return Some(0);
            }
            if exact > MAX_RATE_LIMIT_BPS as u128 {
                return None;
            }
            return Some(exact as i64);
        }
        // Overflowed `u128`: fall through to `float64` handling.
    }

    let value: f64 = numeric.parse().ok()?;
    if !value.is_finite() {
        return None;
    }
    // Every supported multiplier is below 2^53, so the `u128 as f64` cast is
    // exact.
    let mut bytes = value * (multiplier as f64);
    if !bytes.is_finite() {
        return None;
    }
    if is_bits {
        bytes /= 8.0;
        if !bytes.is_finite() {
            return None;
        }
    }
    if bytes <= 0.0 {
        return Some(0);
    }
    if bytes > MAX_RATE_LIMIT_BPS as f64 {
        return None;
    }
    let rounded = bytes.round();
    if rounded == 0.0 {
        return None;
    }
    if rounded > MAX_RATE_LIMIT_BPS as f64 {
        return None;
    }
    Some(rounded as i64)
}

fn parse_rate_limit_unit(unit: &str) -> Option<(u128, bool)> {
    let lower = unit.to_ascii_lowercase();
    let key = lower.strip_suffix("/s").unwrap_or(lower.as_str());
    let (multiplier, mut is_bits) = match key {
        "b" | "byte" | "bytes" => (1, false),
        "kb" => (1_000, false),
        "mb" => (1_000_000, false),
        "gb" => (1_000_000_000, false),
        "tb" => (1_000_000_000_000, false),
        "kib" => (1024, false),
        "mib" => (1024 * 1024, false),
        "gib" => (1024 * 1024 * 1024, false),
        "tib" => (1024 * 1024 * 1024 * 1024, false),
        "bps" => (1, true),
        "kbps" => (1_000, true),
        "mbps" => (1_000_000, true),
        "gbps" => (1_000_000_000, true),
        "tbps" => (1_000_000_000_000, true),
        "kbit" => (1_000, true),
        "mbit" => (1_000_000, true),
        "gbit" => (1_000_000_000, true),
        "tbit" => (1_000_000_000_000, true),
        _ => return None,
    };

    if unit.ends_with("Bps") && !unit.contains('/') {
        is_bits = false;
    }
    if unit.ends_with("bit/s")
        || unit.ends_with("bits/s")
        || (unit.ends_with("b/s") && !unit.ends_with("B/s"))
        || (lower == "b/s" && !unit.starts_with('B'))
    {
        is_bits = true;
    }

    Some((multiplier, is_bits))
}

/// Convert the JSON value exposed at `network.global_rate_limit` into bytes/s.
///
/// The pinned `Setting.MarshalJSON` emits only the primitive value. Matching
/// `utils.ParseRateLimitValue`, JSON `null` is unlimited (`0`), a nonnegative
/// float is rounded half away from zero, strings use the string parser, and
/// any other type is rejected. Nonfinite values and results outside the
/// JavaScript-safe integer range are rejected rather than clamped.
fn parse_rate_limit_json(value: &serde_json::Value) -> Result<i64, ConnectError> {
    use serde_json::Value;

    let rate = match value {
        Value::Null => return Ok(0),
        Value::String(text) => {
            parse_rate_limit_string(text).ok_or(ConnectError::InvalidResponse)?
        }
        Value::Number(number) => {
            if number.is_f64() {
                let float = number.as_f64().ok_or(ConnectError::InvalidResponse)?;
                if !float.is_finite() || float < 0.0 {
                    return Err(ConnectError::InvalidResponse);
                }
                // Fail closed for large JSON floats whose decimal text cannot
                // be recovered from `serde_json::Value` (stores only `f64`).
                // Observed `serde_json` parses `"9007199254740991.0"` as
                // `9007199254740990.0`, while the pinned Go `float64` decoder
                // keeps the exact value; returning the rounded `f64` would
                // silently report a wrong byte rate. At magnitudes `>= 2^52`
                // the `f64` spacing is `>= 1`, so integer `.0` and fractional
                // forms at `MAX_RATE_LIMIT_BPS` cannot be distinguished
                // exactly. Reject rather than report a wrong value; exact
                // integers and canonical `"N B/s"` strings still round-trip
                // via the integer/string paths.
                if float >= 4_503_599_627_370_496.0 {
                    return Err(ConnectError::InvalidResponse);
                }
                // `f64::round` rounds half away from zero, matching Go's
                // `math.Round`. The safe-range check below also covers values
                // beyond `i64::MAX`, so the cast is always in range.
                let rounded = float.round();
                if rounded > MAX_RATE_LIMIT_BPS as f64 {
                    return Err(ConnectError::InvalidResponse);
                }
                rounded as i64
            } else if let Some(integer) = number.as_i64() {
                integer
            } else if let Some(unsigned) = number.as_u64() {
                if unsigned > MAX_RATE_LIMIT_BPS as u64 {
                    return Err(ConnectError::InvalidResponse);
                }
                unsigned as i64
            } else {
                return Err(ConnectError::InvalidResponse);
            }
        }
        _ => return Err(ConnectError::InvalidResponse),
    };

    if !(0..=MAX_RATE_LIMIT_BPS).contains(&rate) {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(rate)
}

/// Parse the primitive `network.max_concurrent_downloads` value. The pinned
/// `Setting.MarshalJSON` emits only the value, so a number is expected.
/// Whole-valued floats are accepted for forward compatibility; anything
/// outside 1–10 is rejected rather than clamped.
fn parse_max_concurrent_json(value: &serde_json::Value) -> Result<i64, ConnectError> {
    use serde_json::Value;

    let parsed = match value {
        Value::Number(number) => {
            if let Some(integer) = number.as_i64() {
                integer
            } else if let Some(unsigned) = number.as_u64() {
                i64::try_from(unsigned).map_err(|_| ConnectError::InvalidResponse)?
            } else {
                let float = number.as_f64().ok_or(ConnectError::InvalidResponse)?;
                if !float.is_finite() || float.fract() != 0.0 {
                    return Err(ConnectError::InvalidResponse);
                }
                float as i64
            }
        }
        _ => return Err(ConnectError::InvalidResponse),
    };
    if !(MAX_CONCURRENT_DOWNLOADS_MIN..=MAX_CONCURRENT_DOWNLOADS_MAX).contains(&parsed) {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(parsed)
}

async fn get_settings_max_concurrent(
    client: &Client,
    base_url: &str,
    token: &str,
) -> Result<i64, ConnectError> {
    let response = client
        .get(format!("{}/settings", base_url))
        .bearer_auth(token)
        .send()
        .await
        .map_err(map_send_error)?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let bytes = read_bounded_body(response).await?;
    let settings: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
    let value = settings
        .get("network")
        .and_then(|network| network.get("max_concurrent_downloads"))
        .ok_or(ConnectError::InvalidResponse)?;
    parse_max_concurrent_json(value)
}

/// Parse the primitive `general.default_download_dir` value. The pinned
/// `Setting.MarshalJSON` emits only the string value. Empty means the
/// daemon's current directory. Non-empty values are bounded and must not
/// contain NUL; existence as a directory is checked by the daemon itself
/// (which alone sees the daemon filesystem), never asserted here.
fn parse_download_dir_json(value: &serde_json::Value) -> Result<String, ConnectError> {
    let text = value.as_str().ok_or(ConnectError::InvalidResponse)?;
    if text.len() > MAX_DOWNLOAD_DIR_LEN || text.contains('\0') {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(text.to_string())
}

/// Local pre-request validation for a download-folder save. Mirrors the
/// daemon's `ValidateFunc` shape without asserting daemon-filesystem state:
/// empty is allowed, otherwise bounded length and no NUL byte. Control
/// characters other than NUL are passed through for the daemon to judge, so a
/// local check can never disagree with the daemon about what exists.
fn validate_download_dir_local(value: &str) -> Result<(), ConnectError> {
    if value.len() > MAX_DOWNLOAD_DIR_LEN || value.contains('\0') {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(())
}

async fn get_settings_download_dir(
    client: &Client,
    base_url: &str,
    token: &str,
) -> Result<String, ConnectError> {
    let response = client
        .get(format!("{}/settings", base_url))
        .bearer_auth(token)
        .send()
        .await
        .map_err(map_send_error)?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let bytes = read_bounded_body(response).await?;
    let settings: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
    let value = settings
        .get("general")
        .and_then(|general| general.get("default_download_dir"))
        .ok_or(ConnectError::InvalidResponse)?;
    parse_download_dir_json(value)
}

async fn get_settings_rate_limit(
    client: &Client,
    base_url: &str,
    token: &str,
) -> Result<i64, ConnectError> {
    let response = client
        .get(format!("{}/settings", base_url))
        .bearer_auth(token)
        .send()
        .await
        .map_err(map_send_error)?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let bytes = read_bounded_body(response).await?;
    let settings: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
    let value = settings
        .get("network")
        .and_then(|network| network.get("global_rate_limit"))
        .ok_or(ConnectError::InvalidResponse)?;
    parse_rate_limit_json(value)
}

async fn get_post_download_hook_applies(
    client: &Client,
    base_url: &str,
    token: &str,
    filename: &str,
    category_override: Option<&str>,
) -> Result<bool, ConnectError> {
    let response = client
        .get(format!("{}/settings", base_url))
        .bearer_auth(token)
        .send()
        .await
        .map_err(map_send_error)?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let bytes = read_bounded_body(response).await?;
    let settings: serde_json::Value =
        serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
    post_download_hook_applies_from_settings(&settings, filename, category_override)
}

fn command_from_category(category: &serde_json::Value) -> Result<Option<&str>, ConnectError> {
    let object = category.as_object().ok_or(ConnectError::InvalidResponse)?;
    let Some(name) = object.get("name") else {
        return Err(ConnectError::InvalidResponse);
    };
    if !name.is_string() {
        return Err(ConnectError::InvalidResponse);
    }
    match object.get("post_download_command") {
        None => Ok(Some("")),
        Some(serde_json::Value::String(command)) => Ok(Some(command.as_str())),
        Some(_) => Err(ConnectError::InvalidResponse),
    }
}

fn post_download_hook_applies_from_settings(
    settings: &serde_json::Value,
    filename: &str,
    category_override: Option<&str>,
) -> Result<bool, ConnectError> {
    // An absent or malformed category container is not proof that no hook
    // exists. Fail closed instead of silently treating it as "no hook".
    let categories = settings
        .get("categories")
        .ok_or(ConnectError::InvalidResponse)?;
    let category_object = categories
        .as_object()
        .ok_or(ConnectError::InvalidResponse)?;
    let categories = category_object
        .get("categories")
        .and_then(|categories| categories.as_array())
        .ok_or(ConnectError::InvalidResponse)?;

    if let Some(override_name) = category_override {
        for category in categories {
            let object = category.as_object().ok_or(ConnectError::InvalidResponse)?;
            let name = object
                .get("name")
                .and_then(|name| name.as_str())
                .ok_or(ConnectError::InvalidResponse)?;
            if name != override_name {
                continue;
            }
            let command = command_from_category(category)?.unwrap_or_default();
            return Ok(!command.trim().is_empty());
        }
        // The daemon definitively selects no category for an unknown override.
        return Ok(false);
    }

    let enabled = match category_object
        .get("category_enabled")
        .ok_or(ConnectError::InvalidResponse)?
    {
        serde_json::Value::Bool(value) => *value,
        serde_json::Value::Number(value) => value.as_i64().is_some_and(|value| value != 0),
        _ => return Err(ConnectError::InvalidResponse),
    };
    if !enabled || filename.is_empty() {
        return Ok(false);
    }
    for category in categories {
        let object = category.as_object().ok_or(ConnectError::InvalidResponse)?;
        let name = object
            .get("name")
            .and_then(|name| name.as_str())
            .ok_or(ConnectError::InvalidResponse)?;
        let _ = name;
        let pattern = match object.get("pattern") {
            None => "",
            Some(serde_json::Value::String(pattern)) => pattern.as_str(),
            Some(_) => return Err(ConnectError::InvalidResponse),
        }
        .trim();
        if pattern.is_empty() {
            continue;
        }
        let regex = regex::Regex::new(pattern).map_err(|_| ConnectError::InvalidResponse)?;
        if regex.is_match(filename) {
            let command = command_from_category(category)?.unwrap_or_default();
            return Ok(!command.trim().is_empty());
        }
    }
    Ok(false)
}

/// Case-insensitive match against the exact released duplicate-rejection
/// message.
fn is_duplicate_message(message: &str) -> bool {
    message.trim().eq_ignore_ascii_case(DUPLICATE_MESSAGE)
}

fn map_send_error(err: reqwest::Error) -> ConnectError {
    if err.is_timeout() {
        ConnectError::Timeout
    } else {
        ConnectError::Network
    }
}

/// Build the manual-mode client. `streaming` keeps the same redirect policy but
/// replaces the whole-request timeout with a bounded connect/handshake timeout,
/// because an idle SSE response must be allowed to stay open indefinitely.
fn build_manual_client(streaming: bool) -> Result<Client, ConnectError> {
    build_manual_client_with_retry(streaming, false)
}

fn build_manual_client_with_retry(
    streaming: bool,
    never_retry: bool,
) -> Result<Client, ConnectError> {
    let mut builder = Client::builder()
        .redirect(Policy::none())
        .no_proxy()
        .connect_timeout(CONNECT_TIMEOUT);
    if never_retry {
        builder = builder.retry(reqwest::retry::never());
    }
    if !streaming {
        builder = builder.timeout(CONNECT_TIMEOUT);
    }
    builder.build().map_err(|_| ConnectError::Network)
}

/// Validate the released SSE response before any body is read.
fn validate_event_response(response: &reqwest::Response) -> Result<(), ConnectError> {
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let content_type = response
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(str::trim);
    if !content_type.is_some_and(|value| value.eq_ignore_ascii_case("text/event-stream")) {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(())
}

/// Read a response body in chunks, enforcing a byte cap even when the server
/// omits `Content-Length` (chunked transfer). `bytes().await` would buffer an
/// unbounded body first, so chunks are accumulated with a cap.
async fn read_bounded_body_with_limit(
    mut response: reqwest::Response,
    max_bytes: u64,
) -> Result<Vec<u8>, ConnectError> {
    if let Some(len) = response.content_length() {
        if len > max_bytes {
            return Err(ConnectError::BodyTooLarge);
        }
    }
    let mut buf = Vec::new();
    loop {
        match response.chunk().await.map_err(map_send_error)? {
            None => break,
            Some(chunk) => {
                let used = buf.len() as u64;
                if used.saturating_add(chunk.len() as u64) > max_bytes {
                    return Err(ConnectError::BodyTooLarge);
                }
                buf.extend_from_slice(&chunk);
            }
        }
    }
    Ok(buf)
}

/// Read a `/list` body in chunks, enforcing `MAX_BODY_BYTES`.
async fn read_bounded_body(response: reqwest::Response) -> Result<Vec<u8>, ConnectError> {
    read_bounded_body_with_limit(response, MAX_BODY_BYTES).await
}

/// Bound and sanity-check an opaque collision recovery job id before it is
/// placed in the query string. Mirrors the pinned daemon
/// `validCollisionRecoveryJobID`: non-empty, at most 512 bytes, no path
/// separators, no NUL and no ASCII control characters.
fn valid_collision_recovery_job_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= MAX_COLLISION_RECOVERY_ID_BYTES
        && !id.contains(['/', '\\', '\0'])
        && !id.chars().any(|ch| ch < '\u{20}' || ch == '\u{7f}')
}

/// Structural validation for an optional basename hint.
///
/// Recovery names are sensitive user content; a basename can itself be
/// credential-like, so this check makes no claim that a retained name is
/// secret-free and does not use an ASCII/dotted allowlist. It preserves valid
/// Unicode, spaces, extensionless names, and dotfiles while matching the pinned
/// daemon's single-component basename shape: non-empty, UTF-8 byte-bounded,
/// not "." or "..", no path separators (`/` or `\`), no NUL/control characters,
/// and no colon (Windows drive/UNC-adjacent path syntax; the daemon also strips
/// `:`). Leading slash/backslash, UNC prefixes, drive prefixes, and traversal
/// paths therefore fail as path syntax rather than becoming names. The daemon
/// candidate shape includes a `.surge-backup-<digest>` suffix, but this client
/// keeps a generic unverified basename and does not infer ownership.
fn valid_collision_recovery_basename(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_COLLISION_RECOVERY_NAME_BYTES
        && value != "."
        && value != ".."
        && !value.contains(['/', '\\', '\0', ':'])
        && !value.chars().any(char::is_control)
}

fn sanitize_collision_recovery_name(value: Option<String>) -> Option<String> {
    value.filter(|name| valid_collision_recovery_basename(name))
}

/// Strictly validate and project the daemon's flat recovery response into the
/// local basename-only contract. The raw daemon status is accepted only when
/// it is the fixed availability marker; the local status is always the fixed
/// marker. `ownership_verified` is always false in the local contract.
fn parse_collision_recovery(bytes: &[u8]) -> Result<CollisionRecoveryLookup, ConnectError> {
    let parsed: CollisionRecoveryResponse =
        serde_json::from_slice(bytes).map_err(|_| ConnectError::InvalidResponse)?;
    if parsed.status != COLLISION_RECOVERY_STATUS || parsed.ownership_verified {
        return Err(ConnectError::InvalidResponse);
    }
    Ok(CollisionRecoveryLookup::Observed(
        CollisionRecoveryObservation {
            status: COLLISION_RECOVERY_STATUS.to_string(),
            manifest_present: parsed.manifest_present,
            destination_present: parsed.destination_present,
            working_present: parsed.working_present,
            candidate_present: parsed.candidate_present,
            ownership_verified: false,
            destination_name: sanitize_collision_recovery_name(parsed.destination_name),
            working_name: sanitize_collision_recovery_name(parsed.working_name),
            candidate_name: sanitize_collision_recovery_name(parsed.candidate_name),
        },
    ))
}

/// Strictly validate a released bulk control body.
///
/// The released v0.13.0 shape is
/// `{"status":"done","paused"|"resumed":N,"results":[{"id":...,"error"?:...}]}`.
/// Anything unexpected is [`ConnectError::BulkUnconfirmed`] because the daemon
/// may already have applied part of the action: unknown/malformed outcomes are
/// never reported as a clean failure. Ids must be present, bounded, unique and
/// control-free; `error` must be a string when present, but its content is
/// discarded and replaced with [`BULK_ITEM_ERROR_MESSAGE`]; and the echoed
/// count must exactly match the per-item successes.
fn parse_bulk_response(
    action: BulkControlAction,
    bytes: &[u8],
) -> Result<BulkControlOutcome, ConnectError> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|_| ConnectError::BulkUnconfirmed)?;
    let object = value.as_object().ok_or(ConnectError::BulkUnconfirmed)?;
    if object.get("status").and_then(serde_json::Value::as_str) != Some("done") {
        return Err(ConnectError::BulkUnconfirmed);
    }
    let count = object
        .get(action.count_field())
        .and_then(serde_json::Value::as_u64)
        .ok_or(ConnectError::BulkUnconfirmed)?;
    let raw_results = object
        .get("results")
        .and_then(serde_json::Value::as_array)
        .ok_or(ConnectError::BulkUnconfirmed)?;
    if raw_results.len() > MAX_BULK_RESULT_ITEMS {
        return Err(ConnectError::BulkUnconfirmed);
    }
    let mut seen = HashSet::with_capacity(raw_results.len());
    let mut results = Vec::with_capacity(raw_results.len());
    for raw in raw_results {
        let item = raw.as_object().ok_or(ConnectError::BulkUnconfirmed)?;
        let id = item
            .get("id")
            .and_then(serde_json::Value::as_str)
            .ok_or(ConnectError::BulkUnconfirmed)?;
        if id.is_empty() || id.len() > MAX_BULK_ID_BYTES || id.chars().any(char::is_control) {
            return Err(ConnectError::BulkUnconfirmed);
        }
        if !seen.insert(id) {
            return Err(ConnectError::BulkUnconfirmed);
        }
        let error = match item.get("error") {
            None | Some(serde_json::Value::Null) => None,
            Some(serde_json::Value::String(_)) => Some(BULK_ITEM_ERROR_MESSAGE.to_string()),
            Some(_) => return Err(ConnectError::BulkUnconfirmed),
        };
        results.push(BulkControlItemResult {
            id: id.to_string(),
            ok: error.is_none(),
            error,
        });
    }
    let successes = results.iter().filter(|result| result.ok).count() as u64;
    if count != successes {
        return Err(ConnectError::BulkUnconfirmed);
    }
    Ok(BulkControlOutcome {
        status: "done".to_string(),
        count,
        results,
    })
}

/// Shared `GET <base>/list` probe used by both `connect` and `refresh`.
async fn get_list(
    client: &Client,
    base_url: &str,
    token: &str,
) -> Result<Vec<Download>, ConnectError> {
    let list_url = format!("{}/list", base_url);
    let response = client
        .get(list_url)
        .bearer_auth(token)
        .send()
        .await
        .map_err(map_send_error)?;
    let status = response.status();
    if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
        return Err(ConnectError::Unauthorized);
    }
    if status != StatusCode::OK {
        return Err(ConnectError::InvalidResponse);
    }
    let bytes = read_bounded_body(response).await?;
    // Fresh/empty daemon encodes an uninitialized Go slice as JSON `null`
    // (upstream v0.13.0 `List()` leaves `var statuses` nil). Accept ONLY
    // `null` or an array; any other JSON shape stays `InvalidResponse`.
    let downloads: Option<Vec<Download>> =
        serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
    Ok(downloads.unwrap_or_default())
}

impl SurgeClient {
    /// Verify bearer auth against `GET <endpoint>/list` and retain the client.
    ///
    /// `/health` is unauthenticated on Surge and proves nothing, so auth is
    /// verified with `/list`. Redirects are disabled so the `Authorization`
    /// header never follows a redirect off the validated origin.
    pub async fn connect(endpoint: &str, token: &str) -> Result<Self, ConnectError> {
        if token.is_empty() || token.trim().is_empty() {
            return Err(ConnectError::EmptyToken);
        }
        if token
            .bytes()
            .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
        {
            return Err(invalid("token contains invalid characters"));
        }
        let base = validate_endpoint(endpoint)?;
        let client = build_manual_client(false)?;
        let admission_client = build_manual_client_with_retry(false, true)?;
        let stream_client = build_manual_client(true)?;
        let downloads = get_list(&client, &base, token).await?;
        Ok(Self {
            client,
            admission_client,
            stream_client,
            base_url: base,
            token: token.to_string(),
            downloads,
        })
    }

    /// Downloads captured by the authenticated `/list` probe.
    pub fn list_downloads(&self) -> &[Download] {
        &self.downloads
    }

    /// Validated base origin (no trailing slash).
    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// Re-query `/list` with the retained bearer token.
    pub async fn refresh(&self) -> Result<Vec<Download>, ConnectError> {
        get_list(&self.client, &self.base_url, &self.token).await
    }

    /// Open the authenticated, indefinite `GET /events` SSE response.
    ///
    /// Uses the retained streaming client, which keeps the same pinned
    /// TLS/no-redirect/no-proxy posture as the normal client but has no
    /// whole-request timeout. Only the TCP/TLS/header handshake is bounded;
    /// once headers arrive the established body may stay idle indefinitely.
    /// The response status and `Content-Type: text/event-stream` are validated
    /// before the caller reads any body. The bearer token travels only in the
    /// `Authorization` header; no request URL, token or response content is
    /// carried in an error.
    pub async fn open_event_stream(&self) -> Result<reqwest::Response, ConnectError> {
        self.open_event_stream_with_timeout(EVENT_STREAM_HANDSHAKE_TIMEOUT)
            .await
    }

    async fn open_event_stream_with_timeout(
        &self,
        handshake_timeout: Duration,
    ) -> Result<reqwest::Response, ConnectError> {
        let request = self
            .stream_client
            .get(format!("{}/events", self.base_url))
            .bearer_auth(&self.token)
            .header(ACCEPT, "text/event-stream")
            .send();
        let response = match tokio::time::timeout(handshake_timeout, request).await {
            Ok(Ok(response)) => response,
            Ok(Err(err)) => return Err(map_send_error(err)),
            Err(_) => return Err(ConnectError::Timeout),
        };
        validate_event_response(&response)?;
        Ok(response)
    }

    /// Retire only the selected record metadata using the exact immutable
    /// incarnation captured from the authoritative row snapshot.
    ///
    /// This never performs a fresh incarnation lookup and never falls back to
    /// the ID-only `/delete` or payload-deleting `/purge` routes. The daemon
    /// validates the supplied token against the current record under its
    /// per-record authority. A definitive rejection is classified without
    /// exposing raw response text; any uncertain transport/timeout/5xx/ack
    /// failure is [`ConnectError::RetireUnconfirmed`] and is never retried.
    pub async fn retire_record_only(
        &self,
        id: &str,
        incarnation: &str,
    ) -> Result<(), ConnectError> {
        if id.is_empty() || !valid_record_incarnation(incarnation) {
            return Err(ConnectError::RetireMalformed);
        }
        let body = serde_json::to_vec(&RecordRetireRequest { incarnation })
            .map_err(|_| ConnectError::RetireMalformed)?;
        let mut retire_url =
            Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        retire_url.set_path("/download/retire");
        retire_url.query_pairs_mut().append_pair("id", id);
        let response = match self
            .client
            .post(retire_url)
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return Err(ConnectError::RetireUnconfirmed),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::OK {
            let response_body =
                read_bounded_body_with_limit(response, MAX_RECORD_RETIREMENT_BODY_BYTES).await;
            let bytes = match response_body {
                Ok(bytes) => bytes,
                Err(_) => return Err(ConnectError::RetireUnconfirmed),
            };
            let ack: RecordRetireResponse = match serde_json::from_slice(&bytes) {
                Ok(ack) => ack,
                Err(_) => return Err(ConnectError::RetireUnconfirmed),
            };
            if ack.status != "record_retired" || ack.id != id {
                return Err(ConnectError::RetireUnconfirmed);
            }
            return Ok(());
        }
        let error_body_response =
            read_bounded_body_with_limit(response, MAX_RECORD_RETIREMENT_BODY_BYTES).await;
        let error_body = error_body_response.unwrap_or_default();
        let fixed = String::from_utf8_lossy(&error_body);
        Err(classify_record_retire_failure(status, &fixed))
    }

    /// Apply a single-step control action to one queue record.
    ///
    /// Pause and resume use their existing single POST routes. The `id` is
    /// preserved verbatim as the URL query value via `query_pairs_mut` (never
    /// path interpolation or normalization), and an empty `id` is rejected
    /// locally without sending a request. The retained client already disables
    /// redirects and bounds each round trip. The bearer token travels in the
    /// `Authorization` header only, and no request URL, token, id, or body is
    /// ever included in an error. Record retirement is a separate conditional
    /// request via [`Self::retire_record_only`]; there is no ID-only remove
    /// action or legacy `/delete` fallback in this type.
    pub async fn control_download(
        &self,
        action: ControlAction,
        id: &str,
    ) -> Result<(), ConnectError> {
        if id.is_empty() {
            return Err(ConnectError::InvalidResponse);
        }
        let route = action.route();
        let mut url = Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        url.set_path(route);
        url.query_pairs_mut().append_pair("id", id);
        let response = self
            .client
            .post(url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(map_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::InvalidResponse);
        }
        let bytes = read_bounded_body(response).await?;
        let ack: ControlAck =
            serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
        if !action.is_acknowledged(&ack.status) || ack.id != id {
            return Err(ConnectError::InvalidResponse);
        }
        Ok(())
    }

    /// Apply a released bulk control action to the whole daemon queue.
    ///
    /// The route comes only from [`BulkControlAction`] and is checked against
    /// the explicit allowlist before any request is built. The retained client
    /// already disables redirects and bounds the round trip; the bearer token
    /// travels in the `Authorization` header only, the response body is bounded
    /// before validation, and no request URL, token, id or body appears in an
    /// error.
    ///
    /// A 401/403 response is a definitive rejection. A 500 is the released
    /// `service.List()` failure that returns before any item is touched, so it
    /// is a definitive non-application. Every other transport, status, body or
    /// validation failure is [`ConnectError::BulkUnconfirmed`] because some of
    /// the bulk action may already have taken effect.
    pub async fn bulk_control(
        &self,
        action: BulkControlAction,
    ) -> Result<BulkControlOutcome, ConnectError> {
        if !action.is_allowlisted() {
            return Err(ConnectError::InvalidResponse);
        }
        let mut url = Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        url.set_path(action.route());
        let response = match self.client.post(url).bearer_auth(&self.token).send().await {
            Ok(response) => response,
            Err(_) => return Err(ConnectError::BulkUnconfirmed),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::INTERNAL_SERVER_ERROR {
            // `handlePauseAll`/`handleResumeAll` call `service.List()` first
            // and return 500 before iterating, so nothing was applied.
            return Err(ConnectError::InvalidResponse);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::BulkUnconfirmed);
        }
        let bytes = match read_bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(_) => return Err(ConnectError::BulkUnconfirmed),
        };
        parse_bulk_response(action, &bytes)
    }

    /// Request a graceful shutdown of this managed daemon.
    ///
    /// Uses the same retained pinned-TLS `reqwest::Client` as every other
    /// managed call, so the bearer token travels only in the `Authorization`
    /// header to the already-verified managed origin. The daemon's released
    /// contract is `POST /shutdown` -> `202 Accepted` with
    /// `{"status":"shutting_down"}`. Redirects are already disabled and the
    /// response body is bounded before it is discarded. Request URL, token and
    /// body never appear in an error.
    pub async fn shutdown(&self) -> Result<(), ConnectError> {
        let response = self
            .client
            .post(format!("{}/shutdown", self.base_url))
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(map_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status != StatusCode::ACCEPTED {
            return Err(ConnectError::InvalidResponse);
        }
        let _ = read_bounded_body(response).await?;
        Ok(())
    }

    /// Enqueue a download through the released `POST /download` route.
    ///
    /// The URL is validated locally (no network on rejection) and forwarded
    /// verbatim as the JSON `url` field together with `skip_approval: false`;
    /// no path, headers or credentials are ever sent. The retained client
    /// already disables redirects and bounds the round trip, the bearer token
    /// travels in the `Authorization` header only, and the response body is
    /// bounded before the outcome is verified. Request URL, token, response
    /// body, `id`, `filename` and reqwest errors never appear in an error.
    pub async fn add_download(&self, url: &str) -> Result<AddOutcome, ConnectError> {
        self.add_download_receipt(url)
            .await
            .map(|receipt| receipt.outcome)
    }

    /// Enqueue a download and preserve the positively acknowledged id.
    ///
    /// The returned id is present only for a confirmed HTTP 200 `queued`
    /// acknowledgment. Pending-approval and duplicate responses stay
    /// unassociated so callers cannot bind a hash request to an id that is not
    /// a download id. No request is retried on an ambiguous response.
    pub async fn add_download_receipt(&self, url: &str) -> Result<AddReceipt, ConnectError> {
        self.add_download_receipt_inner(url, false).await
    }

    /// Enqueue a download while opting into the patched daemon's destination
    /// collision prompt (`collision_policy: "ask"`).
    ///
    /// A destination collision maps to [`AddOutcome::Collision`] with the
    /// opaque one-use decision handle retained in [`AddReceipt::collision`].
    /// The handle is loopback-only data for the caller and is never emitted by
    /// `Debug`. When interactive approval is required, the pinned daemon
    /// rejects the opt-in with a specific pre-acceptance `501`. That exact
    /// response fails closed with [`ConnectError::CollisionApprovalUnsupported`];
    /// it is never retried as a legacy add because doing so would drop the
    /// daemon's fail-on-exists protection. No other `501` is retried either.
    pub async fn add_download_collision_receipt(
        &self,
        url: &str,
    ) -> Result<AddReceipt, ConnectError> {
        self.add_download_receipt_inner(url, true).await
    }

    /// Read one correlated admission observation without retrying or mutating it.
    /// The caller must supply the exact canonical lowercase hyphenated UUID.
    /// Unknown, unsupported, unavailable, malformed, mismatched, and lost
    /// responses are inconclusive, not evidence of absence or permission to retry.
    /// Neither the id nor response data is retained in the returned value.
    pub async fn lookup_admission(
        &self,
        id: &str,
    ) -> Result<AdmissionLookupOutcome, AdmissionLookupError> {
        use AdmissionLookupOutcome::{Committed, Inconclusive, Intent};
        if !valid_canonical_admission_id(id) {
            return Err(AdmissionLookupError::InvalidId);
        }
        let mut endpoint = match Url::parse(&self.base_url) {
            Ok(endpoint) => endpoint,
            Err(_) => return Ok(Inconclusive),
        };
        endpoint.set_path("/download/admission");
        endpoint.query_pairs_mut().append_pair("id", id);
        let response = match self
            .admission_client
            .get(endpoint)
            .bearer_auth(&self.token)
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return Ok(Inconclusive),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(AdmissionLookupError::Unauthorized);
        }
        if status != StatusCode::OK {
            return Ok(Inconclusive);
        }
        let bytes = match read_bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(_) => return Ok(Inconclusive),
        };
        if bytes.iter().copied().find(|b| !b.is_ascii_whitespace()) != Some(b'{') {
            return Ok(Inconclusive);
        }
        let parsed: AdmissionLookupResponse = match serde_json::from_slice(&bytes) {
            Ok(parsed) => parsed,
            Err(_) => return Ok(Inconclusive),
        };
        if parsed.id != id {
            return Ok(Inconclusive);
        }
        Ok(match parsed.state.as_str() {
            "intent" => Intent,
            "committed" => Committed,
            _ => Inconclusive,
        })
    }

    /// Submit once with a caller-owned canonical UUID and collision protection.
    /// Unrecognized replies and transport or body failures are ambiguous, not
    /// rejections. No request or response data is included in errors.
    pub async fn add_download_correlated(
        &self,
        url: &str,
        id: &str,
    ) -> Result<CorrelatedAddOutcome, CorrelatedAddError> {
        use CorrelatedAddError::{Ambiguous, InvalidInput};
        if !valid_canonical_admission_id(id) || validate_download_url(url).is_err() {
            return Err(InvalidInput);
        }
        let body = serde_json::to_vec(&AddRequest {
            url,
            skip_approval: false,
            collision_policy: Some("ask"),
        })
        .map_err(|_| InvalidInput)?;
        let mut endpoint = Url::parse(&self.base_url).map_err(|_| InvalidInput)?;
        endpoint.set_path("/download");
        endpoint.query_pairs_mut().append_pair("id", id);
        let response = self
            .admission_client
            .post(endpoint)
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(|_| Ambiguous)?;
        let status = response.status();
        let bytes = read_bounded_body(response).await.map_err(|_| Ambiguous)?;
        // Approval may already exist, but a 202 does not establish that the
        // requested collision protection was applied. Never retry it.
        if status == StatusCode::ACCEPTED {
            return Err(Ambiguous);
        }
        if status == StatusCode::NOT_IMPLEMENTED && collision_policy_needs_approval(&bytes) {
            return Err(CorrelatedAddError::CollisionApprovalUnsupported);
        }
        if status == StatusCode::SERVICE_UNAVAILABLE {
            let failure: AdmissionFailureResponse =
                serde_json::from_slice(&bytes).map_err(|_| Ambiguous)?;
            if failure.id != id {
                return Err(Ambiguous);
            }
            return match failure.code.as_str() {
                "admission_outcome_unknown" => Ok(CorrelatedAddOutcome::AdmissionOutcomeUnknown),
                "admission_committed_not_scheduled" => {
                    Ok(CorrelatedAddOutcome::AdmissionCommittedNotScheduled)
                }
                _ => Err(Ambiguous),
            };
        }
        if !matches!(status, StatusCode::OK | StatusCode::CONFLICT) {
            return Err(Ambiguous);
        }
        let parsed: AddResponse = serde_json::from_slice(&bytes).map_err(|_| Ambiguous)?;
        let receipt = match status {
            StatusCode::OK
                if parsed.status.as_deref() == Some("queued")
                    && parsed.id.as_deref() == Some(id) =>
            {
                AddReceipt {
                    outcome: AddOutcome::Queued,
                    id: parsed.id,
                    collision: None,
                }
            }
            StatusCode::CONFLICT if parsed.status.as_deref() == Some("collision") => {
                let decision_id = parsed
                    .decision_id
                    .filter(|v| valid_collision_decision_id(v))
                    .ok_or(Ambiguous)?;
                let filename = parsed
                    .filename
                    .filter(|v| valid_collision_filename(v))
                    .ok_or(Ambiguous)?;
                AddReceipt {
                    outcome: AddOutcome::Collision,
                    id: None,
                    collision: Some(CollisionChallenge {
                        decision_id,
                        filename,
                    }),
                }
            }
            StatusCode::CONFLICT
                if parsed.status.as_deref() == Some("error")
                    && parsed.message.as_deref().is_some_and(is_duplicate_message) =>
            {
                AddReceipt {
                    outcome: AddOutcome::Duplicate,
                    id: None,
                    collision: None,
                }
            }
            _ => return Err(Ambiguous),
        };
        Ok(CorrelatedAddOutcome::Receipt(receipt))
    }

    async fn add_download_receipt_inner(
        &self,
        url: &str,
        ask_collision: bool,
    ) -> Result<AddReceipt, ConnectError> {
        validate_download_url(url)?;
        let body = serde_json::to_vec(&AddRequest {
            url,
            skip_approval: false,
            collision_policy: ask_collision.then_some("ask"),
        })
        .map_err(|_| ConnectError::InvalidResponse)?;
        let response = self
            .client
            .post(format!("{}/download", self.base_url))
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(map_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::NOT_IMPLEMENTED && ask_collision {
            let bytes = read_bounded_body(response)
                .await
                .map_err(|_| ConnectError::InvalidResponse)?;
            if collision_policy_needs_approval(&bytes) {
                // The daemon rejected the opt-in before approval/enqueue, but
                // retrying without collision_policy would let the interactive
                // approval path use its fail-open destination handling: a file
                // that appears after filename resolution could be overwritten
                // at finalization. Fail closed instead of dropping collision
                // protection. The response body is intentionally discarded.
                return Err(ConnectError::CollisionApprovalUnsupported);
            }
            return Err(ConnectError::InvalidResponse);
        }
        match status {
            StatusCode::OK | StatusCode::ACCEPTED | StatusCode::CONFLICT => {}
            _ => return Err(ConnectError::InvalidResponse),
        }
        let bytes = read_bounded_body(response).await?;
        let parsed: AddResponse =
            serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
        match status {
            StatusCode::OK => {
                if parsed.status.as_deref() == Some("queued") {
                    let id = parsed
                        .id
                        .filter(|id| !id.trim().is_empty())
                        .ok_or(ConnectError::InvalidResponse)?;
                    Ok(AddReceipt {
                        outcome: AddOutcome::Queued,
                        id: Some(id),
                        collision: None,
                    })
                } else {
                    Err(ConnectError::InvalidResponse)
                }
            }
            StatusCode::ACCEPTED => {
                if parsed.status.as_deref() == Some("pending_approval")
                    && has_nonempty_id(&parsed.id)
                {
                    Ok(AddReceipt {
                        outcome: AddOutcome::PendingApproval,
                        id: None,
                        collision: None,
                    })
                } else {
                    Err(ConnectError::InvalidResponse)
                }
            }
            _ => {
                if ask_collision && parsed.status.as_deref() == Some("collision") {
                    let decision_id = parsed
                        .decision_id
                        .filter(|value| valid_collision_decision_id(value.as_str()))
                        .ok_or(ConnectError::InvalidResponse)?;
                    let filename = parsed
                        .filename
                        .filter(|value| valid_collision_filename(value.as_str()))
                        .ok_or(ConnectError::InvalidResponse)?;
                    return Ok(AddReceipt {
                        outcome: AddOutcome::Collision,
                        id: None,
                        collision: Some(CollisionChallenge {
                            decision_id,
                            filename,
                        }),
                    });
                }
                if parsed.status.as_deref() == Some("error")
                    && parsed.message.as_deref().is_some_and(is_duplicate_message)
                {
                    Ok(AddReceipt {
                        outcome: AddOutcome::Duplicate,
                        id: None,
                        collision: None,
                    })
                } else {
                    Err(ConnectError::InvalidResponse)
                }
            }
        }
    }

    /// Apply one opaque collision decision to the exact daemon/client that
    /// produced it.
    ///
    /// The pinned patched daemon consumes the decision id on receipt, so this
    /// never retries. `404` means the decision is expired, already used, or
    /// belongs to another daemon; that is returned as [`CollisionResolution::Stale`]
    /// (definitively not applied). A `400` is a definitive rejection. Any
    /// `5xx`, transport failure, timeout, or undecodable success body is
    /// reported as [`ConnectError::CollisionUnconfirmed`] because the daemon
    /// may already have applied the decision. Once the request is on the wire
    /// it cannot be cancelled or recalled; callers must fence a late reply by
    /// connection epoch rather than assume the POST was aborted.
    pub async fn post_collision_decision(
        &self,
        decision_id: &str,
        action: CollisionAction,
    ) -> Result<CollisionResolution, ConnectError> {
        if !valid_collision_decision_id(decision_id) {
            return Err(ConnectError::InvalidResponse);
        }
        let body = serde_json::to_vec(&CollisionDecisionRequest {
            decision_id,
            action: action.action_str(),
        })
        .map_err(|_| ConnectError::CollisionUnconfirmed)?;
        let response = self
            .client
            .post(format!("{}/collision-decision", self.base_url))
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map_err(map_collision_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(CollisionResolution::Stale);
        }
        if status == StatusCode::BAD_REQUEST
            || status == StatusCode::PAYLOAD_TOO_LARGE
            || status == StatusCode::NOT_IMPLEMENTED
        {
            return Err(ConnectError::InvalidResponse);
        }
        if !status.is_success() && status != StatusCode::CONFLICT {
            return Err(ConnectError::CollisionUnconfirmed);
        }
        let bytes = read_bounded_body(response)
            .await
            .map_err(|_| ConnectError::CollisionUnconfirmed)?;
        let parsed: CollisionDecisionResponse =
            serde_json::from_slice(&bytes).map_err(|_| ConnectError::CollisionUnconfirmed)?;
        match status {
            StatusCode::CONFLICT => {
                if parsed.status.as_deref() == Some("target_changed") {
                    Ok(CollisionResolution::TargetChanged)
                } else {
                    Err(ConnectError::CollisionUnconfirmed)
                }
            }
            _ => match parsed.status.as_deref() {
                Some("cancelled") => Ok(CollisionResolution::Cancelled),
                Some("queued") => {
                    let id = parsed
                        .id
                        .filter(|id| !id.trim().is_empty())
                        .ok_or(ConnectError::CollisionUnconfirmed)?;
                    let filename = parsed
                        .filename
                        .filter(|value| valid_collision_filename(value.as_str()));
                    Ok(CollisionResolution::Queued {
                        id: Some(id),
                        filename,
                    })
                }
                _ => Err(ConnectError::CollisionUnconfirmed),
            },
        }
    }

    /// Look up one collision recovery record through the pinned authenticated,
    /// read-only `GET /collision-recovery?id=<job ID>` route.
    ///
    /// This is an explicit, future user-initiated lookup; there is currently no
    /// UI/Tauri wiring and nothing polls or calls it automatically. The job id
    /// is validated locally and serialized as the single `id` query parameter
    /// via reqwest's query serializer. The same retained client (pinned
    /// TLS/CA, no redirects, no proxy, existing timeout policy) and bearer token
    /// are used. The response body is capped in a streaming manner before
    /// strict projection into [`CollisionRecoveryLookup`]. `404` is ambiguous
    /// [`CollisionRecoveryLookup::Unavailable`]; auth failures stay
    /// [`ConnectError::Unauthorized`]; every other failure is a generic
    /// sanitized error. Request URL, token, id and response content never
    /// appear in an error or log.
    ///
    /// Returned `destination_name`/`working_name`/`candidate_name` values are
    /// sensitive user content (arbitrary filenames can be credential-like).
    /// They are never included in `Debug`, but serialization exposes them:
    /// any future renderer MUST treat them as sensitive and must not log,
    /// serialize off-device, or query automatically.
    pub async fn get_collision_recovery(
        &self,
        id: &str,
    ) -> Result<CollisionRecoveryLookup, ConnectError> {
        if !valid_collision_recovery_job_id(id) {
            return Err(ConnectError::InvalidResponse);
        }
        let mut url = Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        url.set_path("/collision-recovery");
        url.query_pairs_mut().append_pair("id", id);
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(map_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::NOT_FOUND {
            return Ok(CollisionRecoveryLookup::Unavailable);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::InvalidResponse);
        }
        let bytes =
            read_bounded_body_with_limit(response, MAX_COLLISION_RECOVERY_BODY_BYTES).await?;
        parse_collision_recovery(&bytes)
    }

    /// Read one authoritative queue record by its acknowledged id.
    ///
    /// This is the stable provenance source used when a hash intent is first
    /// bound: the daemon response carries the immutable `added_at` value that
    /// must still match when the worker later hashes the file. Only the
    /// authenticated origin is contacted and the body is bounded.
    pub async fn get_download(&self, id: &str) -> Result<Download, ConnectError> {
        if id.is_empty() || id.len() > 4 * 1024 || id.chars().any(char::is_control) {
            return Err(ConnectError::InvalidResponse);
        }
        let mut url = Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        url.set_path("/download");
        url.query_pairs_mut().append_pair("id", id);
        let response = self
            .client
            .get(url)
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(map_send_error)?;
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::InvalidResponse);
        }
        let bytes = read_bounded_body(response).await?;
        let download: Download =
            serde_json::from_slice(&bytes).map_err(|_| ConnectError::InvalidResponse)?;
        if download.id != id {
            return Err(ConnectError::InvalidResponse);
        }
        Ok(download)
    }

    /// Whether a post-download hook is configured for this filename.
    ///
    /// This mirrors the released v0.13.0 category selection used before a hook
    /// is started. Only a boolean leaves this method; category names, patterns,
    /// commands and raw settings are never returned or logged. A malformed
    /// settings document fails closed as an invalid response.
    pub async fn post_download_hook_applies(
        &self,
        filename: &str,
        category_override: Option<&str>,
    ) -> Result<bool, ConnectError> {
        get_post_download_hook_applies(
            &self.client,
            &self.base_url,
            &self.token,
            filename,
            category_override,
        )
        .await
    }

    /// Read the live global download limit from the pinned `/settings` route.
    ///
    /// Only the authenticated origin is contacted, the response body is
    /// bounded, and the returned value is the nonnegative integer bytes/sec in
    /// `[0, MAX_RATE_LIMIT_BPS]`. No response body, path, or credential is
    /// included in an error.
    pub async fn get_global_rate_limit(&self) -> Result<i64, ConnectError> {
        get_settings_rate_limit(&self.client, &self.base_url, &self.token).await
    }

    /// POST the exact integer rate. Every failure after the request is handed
    /// to the HTTP stack is ambiguous: the daemon may already have applied the
    /// setting even when the response is an error, malformed, or missing.
    async fn post_global_rate_limit(&self, rate: i64) -> Result<(), ConnectError> {
        let mut url = Url::parse(&self.base_url).map_err(|_| ConnectError::InvalidResponse)?;
        url.set_path("/rate-limit/global");
        url.query_pairs_mut().append_pair("rate", &rate.to_string());
        let response = match self.client.post(url).bearer_auth(&self.token).send().await {
            Ok(response) => response,
            Err(_) => return Err(ConnectError::RateUnconfirmed),
        };
        let status = response.status();
        if status != StatusCode::OK {
            return Err(ConnectError::RateUnconfirmed);
        }
        let bytes = match read_bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(_) => return Err(ConnectError::RateUnconfirmed),
        };
        let ack: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(ack) => ack,
            Err(_) => return Err(ConnectError::RateUnconfirmed),
        };
        let expected_status = if rate == 0 {
            "global_rate_unlimited"
        } else {
            "global_rate_limited"
        };
        let expected_rate = rate.to_string();
        if ack.get("status").and_then(serde_json::Value::as_str) != Some(expected_status)
            || ack.get("rate").and_then(serde_json::Value::as_str) != Some(expected_rate.as_str())
        {
            return Err(ConnectError::RateUnconfirmed);
        }
        Ok(())
    }

    /// Apply a global download limit and reconcile it with a fresh readback.
    ///
    /// Validation is local and bounded. Any `POST` failure after the request
    /// starts is reported as [`ConnectError::RateUnconfirmed`] immediately,
    /// without trusting a readback: a delayed request may still apply later.
    /// The connection manager must permanently fence its writer afterwards.
    /// Only a definitive success acknowledgement is read back; success is
    /// returned only when the live `/settings` value exactly matches `rate`.
    /// An unreadable/unparseable readback is also `RateUnconfirmed`; a
    /// definitively different value is `InvalidResponse`. Returns the
    /// confirmed bytes/sec.
    pub async fn set_global_rate_limit(&self, rate: i64) -> Result<i64, ConnectError> {
        if !(0..=MAX_RATE_LIMIT_BPS).contains(&rate) {
            return Err(ConnectError::InvalidResponse);
        }

        self.post_global_rate_limit(rate).await?;
        match get_settings_rate_limit(&self.client, &self.base_url, &self.token).await {
            Ok(confirmed) if confirmed == rate => Ok(confirmed),
            Ok(_) => Err(ConnectError::InvalidResponse),
            Err(_) => Err(ConnectError::RateUnconfirmed),
        }
    }

    /// Read the saved daemon `network.max_concurrent_downloads` value.
    ///
    /// This is the persisted settings value, not a claim about the running
    /// daemon's active concurrency; Surge applies it only after a restart.
    pub async fn get_max_concurrent_downloads(&self) -> Result<i64, ConnectError> {
        get_settings_max_concurrent(&self.client, &self.base_url, &self.token).await
    }

    /// Save `network.max_concurrent_downloads` through the conflict-safe
    /// `PATCH /settings` route.
    ///
    /// `before` is the value the caller loaded; the daemon returns 409 if its
    /// current value differs, so a concurrent change is never overwritten.
    /// Even when `before == value` the patch is sent, so an externally changed
    /// daemon value is reported as a conflict instead of being assumed
    /// unchanged. Only a 200 response whose body confirms the requested value is a
    /// success. A 400/409 is a definitive non-application; auth failures are
    /// definitive. Every other transport/status/body outcome is ambiguous:
    /// the daemon may have persisted the change, so returning
    /// [`ConnectError::SettingsUnconfirmed`] lets the manager fence later
    /// writes instead of retrying silently. The app never restarts the daemon.
    pub async fn set_max_concurrent_downloads(
        &self,
        before: i64,
        value: i64,
    ) -> Result<i64, ConnectError> {
        let range = MAX_CONCURRENT_DOWNLOADS_MIN..=MAX_CONCURRENT_DOWNLOADS_MAX;
        if !range.contains(&before) || !range.contains(&value) {
            return Err(ConnectError::InvalidResponse);
        }

        let body = serde_json::to_vec(&SettingsPatchBody {
            changes: vec![SettingsChangeBody {
                category: "Network",
                key: "max_concurrent_downloads",
                before,
                value,
            }],
        })
        .map_err(|_| ConnectError::InvalidResponse)?;
        let response = match self
            .client
            .patch(format!("{}/settings", self.base_url))
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::CONFLICT {
            return Err(ConnectError::SettingsConflict);
        }
        if status == StatusCode::BAD_REQUEST {
            return Err(ConnectError::InvalidResponse);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::SettingsUnconfirmed);
        }
        let bytes = match read_bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let settings: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(settings) => settings,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let confirmed = settings
            .get("network")
            .and_then(|network| network.get("max_concurrent_downloads"))
            .ok_or(ConnectError::SettingsUnconfirmed)
            .and_then(|value| {
                parse_max_concurrent_json(value).map_err(|_| ConnectError::SettingsUnconfirmed)
            })?;
        if confirmed != value {
            return Err(ConnectError::SettingsUnconfirmed);
        }
        Ok(confirmed)
    }

    /// Read the daemon's saved `general.default_download_dir` value.
    ///
    /// This is the persisted settings value. Empty means the daemon's current
    /// directory. It has no live effect on already-queued downloads: only
    /// downloads added after a save resolve against the new default.
    pub async fn get_default_download_dir(&self) -> Result<String, ConnectError> {
        get_settings_download_dir(&self.client, &self.base_url, &self.token).await
    }

    /// Save `general.default_download_dir` through the conflict-safe
    /// `PATCH /settings` route.
    ///
    /// `before` is the exact value the UI loaded; the daemon returns 409 when
    /// its current value differs, so a concurrent change is never overwritten.
    /// Unlike `max_concurrent_downloads`, this setting needs no restart: the
    /// daemon persists it immediately and new downloads use it, while queued
    /// records keep the destination resolved at add time. The app never
    /// restarts the daemon and never touches queued downloads.
    ///
    /// Only a 200 response whose body confirms the requested value is success.
    /// A 400 is a definitive daemon rejection (for example a non-existent
    /// directory on the daemon host); 409 is a concurrent-change conflict.
    /// Every other transport/status/body outcome is ambiguous and returns
    /// [`ConnectError::SettingsUnconfirmed`] so the manager fences later
    /// writes instead of retrying silently.
    pub async fn set_default_download_dir(
        &self,
        before: &str,
        value: &str,
    ) -> Result<String, ConnectError> {
        validate_download_dir_local(before)?;
        validate_download_dir_local(value)?;
        let body = serde_json::to_vec(&SettingsDirPatchBody {
            changes: vec![SettingsDirChangeBody {
                category: "General",
                key: "default_download_dir",
                before,
                value,
            }],
        })
        .map_err(|_| ConnectError::InvalidResponse)?;
        let response = match self
            .client
            .patch(format!("{}/settings", self.base_url))
            .bearer_auth(&self.token)
            .header(CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
        {
            Ok(response) => response,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let status = response.status();
        if status == StatusCode::UNAUTHORIZED || status == StatusCode::FORBIDDEN {
            return Err(ConnectError::Unauthorized);
        }
        if status == StatusCode::CONFLICT {
            return Err(ConnectError::SettingsConflict);
        }
        if status == StatusCode::BAD_REQUEST {
            return Err(ConnectError::InvalidResponse);
        }
        if status != StatusCode::OK {
            return Err(ConnectError::SettingsUnconfirmed);
        }
        let bytes = match read_bounded_body(response).await {
            Ok(bytes) => bytes,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let settings: serde_json::Value = match serde_json::from_slice(&bytes) {
            Ok(settings) => settings,
            Err(_) => return Err(ConnectError::SettingsUnconfirmed),
        };
        let confirmed = settings
            .get("general")
            .and_then(|general| general.get("default_download_dir"))
            .ok_or(ConnectError::SettingsUnconfirmed)
            .and_then(|val| {
                parse_download_dir_json(val).map_err(|_| ConnectError::SettingsUnconfirmed)
            })?;
        if confirmed != value {
            return Err(ConnectError::SettingsUnconfirmed);
        }
        Ok(confirmed)
    }
}

/// Validate the managed-mode bearer token (same rules as manual `connect`).
///
/// Empty/blank or whitespace/control-bearing tokens are rejected locally with
/// sanitized errors; the token value never appears in an error.
fn validate_managed_token(token: &str) -> Result<(), ConnectError> {
    if token.is_empty() || token.trim().is_empty() {
        return Err(ConnectError::EmptyToken);
    }
    if token
        .bytes()
        .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
    {
        return Err(invalid("token contains invalid characters"));
    }
    Ok(())
}

/// Parse the per-launch PEM CA bundle for managed mode.
///
/// Accepts one or more PEM certificates via `from_pem_bundle`. Empty,
/// oversized, or unparseable input (including private-key PEM masquerading as
/// a CA) is rejected as a sanitized `InvalidEndpoint`; the bytes are never
/// echoed.
fn parse_managed_ca(ca_pem: &[u8]) -> Result<Vec<Certificate>, ConnectError> {
    if ca_pem.is_empty() || ca_pem.len() > MAX_CA_PEM_BYTES {
        return Err(invalid("invalid managed CA certificate"));
    }
    let certs = Certificate::from_pem_bundle(ca_pem)
        .map_err(|_| invalid("invalid managed CA certificate"))?;
    if certs.is_empty() {
        return Err(invalid("invalid managed CA certificate"));
    }
    Ok(certs)
}

/// Build the managed-mode `reqwest` client with the pinned security posture.
///
/// - Rustls backend (`use_rustls_tls`); default/system roots disabled via
///   `tls_built_in_root_certs(false)` so only the per-launch CA is trusted.
///   Hostname/IP SAN validation stays enabled: `danger_accept_invalid_certs`
///   / `danger_accept_invalid_hostnames` are never set.
/// - `https_only(true)`: no plain-HTTP request can ever be built.
/// - `no_proxy()`: environment/system proxies are never used.
/// - `redirect(Policy::none())`: the `Authorization` header never follows a
///   redirect.
/// - Bounded round trip via `CONNECT_TIMEOUT`.
/// - No idle connection pool: shutdown/host-exit uses the retained client from
///   a dedicated current-thread runtime, and reusing an idle socket bound to a
///   different (possibly blocked) runtime could stall the graceful request.
/// - TLS early data is never enabled: this crate does not enable reqwest's
///   `http3`/`reqwest_unstable` early-data API, so no early data is sent.
fn build_managed_client(certs: Vec<Certificate>) -> Result<Client, ConnectError> {
    build_managed_client_with_timeout(certs, true, false)
}

fn build_managed_stream_client(certs: Vec<Certificate>) -> Result<Client, ConnectError> {
    build_managed_client_with_timeout(certs, false, false)
}

fn build_managed_client_with_timeout(
    certs: Vec<Certificate>,
    whole_request_timeout: bool,
    never_retry: bool,
) -> Result<Client, ConnectError> {
    let mut builder = Client::builder()
        .use_rustls_tls()
        .tls_built_in_root_certs(false)
        .https_only(true)
        .redirect(Policy::none())
        .no_proxy()
        .pool_max_idle_per_host(0)
        .connect_timeout(CONNECT_TIMEOUT);
    if never_retry {
        builder = builder.retry(reqwest::retry::never());
    }
    if whole_request_timeout {
        builder = builder.timeout(CONNECT_TIMEOUT);
    }
    for cert in certs {
        builder = builder.add_root_certificate(cert);
    }
    builder.build().map_err(|_| ConnectError::Network)
}

impl SurgeClient {
    /// Internal Rust-only managed-mode constructor (no Tauri IPC).
    ///
    /// `ca_pem` is the per-launch PEM CA bundle bytes and `token` the
    /// per-launch secret bearer token; both are held in memory only, never
    /// persisted, never logged, and never sent over IPC (this method takes
    /// Rust values, not a Tauri command). The origin is always pinned to
    /// [`MANAGED_BASE_URL`] (`https://127.0.0.1:1700`); there is no endpoint
    /// argument and no HTTP fallback.
    ///
    /// All later requests on the returned client (`refresh`,
    /// `control_download`, `add_download`) reuse the same hardened
    /// `reqwest::Client`, so the rustls / pinned-CA / no-proxy / no-redirect /
    /// https-only posture applies to every request, not just the `/list`
    /// probe.
    pub async fn connect_managed(ca_pem: &[u8], token: &str) -> Result<Self, ConnectError> {
        validate_managed_token(token)?;
        let certs = parse_managed_ca(ca_pem)?;
        let client = build_managed_client(certs)?;
        let admission_client =
            build_managed_client_with_timeout(parse_managed_ca(ca_pem)?, true, true)?;
        let stream_certs = parse_managed_ca(ca_pem)?;
        let stream_client = build_managed_stream_client(stream_certs)?;
        let base = MANAGED_BASE_URL.to_string();
        let downloads = get_list(&client, &base, token).await?;
        Ok(Self {
            client,
            admission_client,
            stream_client,
            base_url: base,
            token: token.to_string(),
            downloads,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::managed_identity::ManagedIdentity;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::{mpsc, Arc};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn bulk_control_routes_are_explicitly_allowlisted() {
        assert_eq!(BulkControlAction::PauseAll.route(), "/pause-all");
        assert_eq!(BulkControlAction::ResumeAll.route(), "/resume-all");
        for action in [BulkControlAction::PauseAll, BulkControlAction::ResumeAll] {
            assert!(action.is_allowlisted(), "bulk route must be allowlisted");
        }
        assert!(
            !BULK_CONTROL_ROUTES.contains(&"/purge"),
            "purge must never be an allowed bulk route"
        );
    }

    fn server_config_for(id: &ManagedIdentity) -> Arc<rustls::ServerConfig> {
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        let leaf_der = CertificateDer::from(id.server_cert_der().to_vec());
        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(id.server_key_der().to_vec()));
        Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(vec![leaf_der], key_der)
                .expect("server identity"),
        )
    }

    fn managed_client_for(id: &ManagedIdentity) -> SurgeClient {
        let certs = parse_managed_ca(id.ca_cert_pem().as_bytes()).expect("managed CA");
        let client = build_managed_client(certs).expect("managed client");
        let stream_certs =
            parse_managed_ca(id.ca_cert_pem().as_bytes()).expect("managed stream CA");
        let stream_client =
            build_managed_stream_client(stream_certs).expect("managed stream client");
        SurgeClient {
            admission_client: build_managed_client_with_timeout(
                parse_managed_ca(id.ca_cert_pem().as_bytes()).expect("managed CA"),
                true,
                true,
            )
            .expect("admission client"),
            client,
            stream_client,
            base_url: MANAGED_BASE_URL.to_string(),
            token: id.bearer_token().to_owned(),
            downloads: Vec::new(),
        }
    }

    fn read_headers(stream: &mut impl Read) -> Vec<u8> {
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

    fn accept_with_deadline(listener: &TcpListener) -> std::net::TcpStream {
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((stream, _)) => {
                    // Windows: sockets accepted from a nonblocking listener
                    // can inherit nonblocking mode (WSAEWOULDBLOCK 10035 in
                    // rustls). Force blocking before any rustls read/write.
                    stream
                        .set_nonblocking(false)
                        .expect("accepted stream must be blocking");
                    return stream;
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "accept timed out");
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("accept failed: {error:?}"),
            }
        }
    }

    #[tokio::test]
    async fn shutdown_posts_authenticated_request_over_pinned_tls() {
        let _guard = crate::managed_server::test_port_lock().lock().await;
        let id = ManagedIdentity::generate().expect("identity");
        let surge = managed_client_for(&id);
        let token = id.bearer_token().to_owned();
        let server_config = server_config_for(&id);
        let listener = TcpListener::bind("127.0.0.1:1700").expect("bind 1700");
        let (capture_tx, capture_rx) = mpsc::channel::<(bool, bool)>();
        let server = thread::spawn(move || {
            let mut stream = accept_with_deadline(&listener);
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .expect("write timeout");
            let mut conn = rustls::ServerConnection::new(server_config).expect("server conn");
            let mut tls = rustls::Stream::new(&mut conn, &mut stream);
            let request = read_headers(&mut tls);
            let text = String::from_utf8_lossy(&request);
            let route_ok = text.starts_with("POST /shutdown HTTP/1.1");
            let auth_ok = text.to_ascii_lowercase().contains(&format!(
                "authorization: bearer {}",
                token.to_ascii_lowercase()
            ));
            let body = br#"{"status":"shutting_down"}"#;
            let response = format!(
                "HTTP/1.1 202 Accepted\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            tls.write_all(response.as_bytes())
                .expect("response headers");
            tls.write_all(body).expect("response body");
            tls.flush().expect("flush");
            let _ = capture_tx.send((route_ok, auth_ok));
        });

        surge.shutdown().await.expect("202 must be accepted");
        let (route_ok, auth_ok) = capture_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("captured request");
        server.join().expect("server thread");
        assert!(route_ok, "shutdown must use POST /shutdown");
        assert!(auth_ok, "bearer must travel only in Authorization header");
    }

    #[tokio::test]
    async fn event_stream_never_reaches_untrusted_tls_identity() {
        let _guard = crate::managed_server::test_port_lock().lock().await;
        let client_id = ManagedIdentity::generate().expect("client identity");
        let server_id = ManagedIdentity::generate().expect("server identity");
        let surge = managed_client_for(&client_id);
        let server_config = server_config_for(&server_id);
        let listener = TcpListener::bind("127.0.0.1:1700").expect("bind 1700");
        let (capture_tx, capture_rx) = mpsc::channel::<bool>();
        let server = thread::spawn(move || {
            let mut stream = accept_with_deadline(&listener);
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            let mut conn = rustls::ServerConnection::new(server_config).expect("server conn");
            let mut tls = rustls::Stream::new(&mut conn, &mut stream);
            // Handshake fails before any HTTP bytes can be read with the wrong
            // trust anchor.
            let request = read_headers(&mut tls);
            let _ = capture_tx.send(!request.is_empty());
        });

        let result = surge.open_event_stream().await;
        assert!(
            result.is_err(),
            "event stream must not succeed against an untrusted TLS identity"
        );
        let request_reached = capture_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("captured handshake result");
        server.join().expect("server thread");
        assert!(
            !request_reached,
            "no HTTP request may reach an untrusted listener"
        );
    }

    #[tokio::test]
    async fn event_stream_handshake_timeout_bounds_a_silent_server() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let server = thread::spawn(move || {
            let mut stream = accept_with_deadline(&listener);
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("read timeout");
            let _ = read_headers(&mut stream);
            // Accept the request, then never send response headers.
            thread::sleep(Duration::from_millis(200));
        });
        let surge = SurgeClient {
            admission_client: build_manual_client_with_retry(false, true)
                .expect("admission client"),
            client: build_manual_client(false).expect("manual client"),
            stream_client: build_manual_client(true).expect("manual stream client"),
            base_url: format!("http://{}", addr),
            token: "test-token".to_string(),
            downloads: Vec::new(),
        };
        let started = Instant::now();
        let error = surge
            .open_event_stream_with_timeout(Duration::from_millis(40))
            .await
            .expect_err("silent server must time out");
        assert_eq!(error, ConnectError::Timeout);
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "handshake wait must be bounded"
        );
        server.join().expect("server thread");
    }

    #[tokio::test]
    async fn event_stream_does_not_time_out_an_idle_established_body() {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let server = thread::spawn(move || {
            let mut stream = accept_with_deadline(&listener);
            stream
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("read timeout");
            let _ = read_headers(&mut stream);
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\nconnection: close\r\n\r\n",
                )
                .expect("headers");
            stream.flush().expect("flush");
            // Stay idle longer than the handshake timeout, then send a frame.
            thread::sleep(Duration::from_millis(150));
            stream.write_all(b"data: ok\n\n").expect("body");
            stream.flush().expect("flush");
        });
        let surge = SurgeClient {
            admission_client: build_manual_client_with_retry(false, true)
                .expect("admission client"),
            client: build_manual_client(false).expect("manual client"),
            stream_client: build_manual_client(true).expect("manual stream client"),
            base_url: format!("http://{}", addr),
            token: "test-token".to_string(),
            downloads: Vec::new(),
        };
        let response = surge
            .open_event_stream_with_timeout(Duration::from_millis(30))
            .await
            .expect("headers must establish the stream");
        let body = tokio::time::timeout(Duration::from_secs(2), response.text())
            .await
            .expect("idle body must not be cut by the handshake timeout")
            .expect("body");
        assert_eq!(body, "data: ok\n\n");
        server.join().expect("server thread");
    }

    #[tokio::test]
    async fn shutdown_never_reaches_untrusted_tls_identity() {
        let _guard = crate::managed_server::test_port_lock().lock().await;
        let client_id = ManagedIdentity::generate().expect("client identity");
        let server_id = ManagedIdentity::generate().expect("server identity");
        let surge = managed_client_for(&client_id);
        let server_config = server_config_for(&server_id);
        let listener = TcpListener::bind("127.0.0.1:1700").expect("bind 1700");
        let (capture_tx, capture_rx) = mpsc::channel::<bool>();
        let server = thread::spawn(move || {
            let mut stream = accept_with_deadline(&listener);
            stream
                .set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            stream
                .set_write_timeout(Some(Duration::from_secs(5)))
                .expect("write timeout");
            let mut conn = rustls::ServerConnection::new(server_config).expect("server conn");
            let mut tls = rustls::Stream::new(&mut conn, &mut stream);
            // With the wrong trust anchor the handshake fails before any HTTP
            // request bytes can be read; `read_headers` returns empty/failed.
            let request = read_headers(&mut tls);
            let _ = capture_tx.send(!request.is_empty());
        });

        let result = surge.shutdown().await;
        assert!(
            result.is_err(),
            "shutdown must not succeed against an untrusted TLS identity"
        );
        let request_reached = capture_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("captured handshake result");
        server.join().expect("server thread");
        assert!(
            !request_reached,
            "no HTTP request may reach an untrusted listener"
        );
    }
    #[test]
    fn hook_detection_matches_released_category_contract() {
        let settings = serde_json::json!({
            "categories": {
                "category_enabled": true,
                "categories": [
                    {"name": "Videos", "pattern": r"(?i)\.mp4$", "path": "/v", "post_download_command": "run"},
                    {"name": "Other", "pattern": r".*", "path": "/o", "post_download_command": ""}
                ]
            }
        });
        assert!(
            post_download_hook_applies_from_settings(&settings, "movie.MP4", None)
                .expect("valid settings")
        );
        assert!(
            !post_download_hook_applies_from_settings(&settings, "document.pdf", None)
                .expect("valid settings")
        );
        assert!(
            !post_download_hook_applies_from_settings(&settings, "movie.mp4", Some("Missing"))
                .expect("unknown override is a definitive no-hook")
        );
        assert!(
            post_download_hook_applies_from_settings(&settings, "movie.mp4", Some("Videos"))
                .expect("valid settings")
        );

        let disabled = serde_json::json!({
            "categories": {
                "category_enabled": false,
                "categories": [{"name": "Videos", "pattern": r".*", "path": "/v", "post_download_command": "run"}]
            }
        });
        assert!(
            !post_download_hook_applies_from_settings(&disabled, "movie.mp4", None)
                .expect("disabled categories are a definitive no-hook")
        );
        assert!(
            post_download_hook_applies_from_settings(&disabled, "movie.mp4", Some("Videos"))
                .expect("an explicit override still selects the category")
        );

        for malformed in [
            serde_json::json!({"categories": "malformed"}),
            serde_json::json!({}),
            serde_json::json!({"categories": {}}),
            serde_json::json!({"categories": {"category_enabled": true}}),
            serde_json::json!({"categories": {"category_enabled": "true", "categories": []}}),
            serde_json::json!({"categories": {"category_enabled": true, "categories": ["bad"]}}),
            serde_json::json!({"categories": {"category_enabled": true, "categories": [{"pattern": ".*"}]}}),
            serde_json::json!({"categories": {"category_enabled": true, "categories": [{"name": "Bad", "pattern": "("}]}}),
            serde_json::json!({"categories": {"category_enabled": true, "categories": [{"name": "Bad", "pattern": ".*", "post_download_command": 7}]}}),
        ] {
            assert_eq!(
                post_download_hook_applies_from_settings(&malformed, "movie.mp4", None),
                Err(ConnectError::InvalidResponse),
                "malformed hook settings must fail closed: {malformed}"
            );
        }
    }

    #[test]
    fn download_dir_parses_empty_and_bounded_paths() {
        assert_eq!(
            parse_download_dir_json(&serde_json::json!("")),
            Ok(String::new()),
            "empty means the daemon current directory"
        );
        assert_eq!(
            parse_download_dir_json(&serde_json::json!("/data/incoming")),
            Ok("/data/incoming".to_string())
        );
        assert_eq!(
            parse_download_dir_json(&serde_json::json!("C:\\Downloads")),
            Ok("C:\\Downloads".to_string()),
            "windows daemon paths are opaque strings, never normalized here"
        );
    }

    #[test]
    fn download_dir_rejects_malformed_values() {
        // Non-string JSON (number, null, object) can never be a path.
        for malformed in [
            serde_json::json!(7),
            serde_json::json!(null),
            serde_json::json!({"path": "/tmp"}),
            serde_json::json!(["/tmp"]),
        ] {
            assert_eq!(
                parse_download_dir_json(&malformed),
                Err(ConnectError::InvalidResponse),
                "malformed download dir must fail closed: {malformed}"
            );
        }
        // NUL byte and over-long values are rejected locally.
        assert_eq!(
            parse_download_dir_json(&serde_json::json!("a\0b")),
            Err(ConnectError::InvalidResponse)
        );
        let too_long = "x".repeat(MAX_DOWNLOAD_DIR_LEN + 1);
        assert_eq!(
            parse_download_dir_json(&serde_json::json!(too_long)),
            Err(ConnectError::InvalidResponse)
        );
        assert_eq!(
            validate_download_dir_local(&"x".repeat(MAX_DOWNLOAD_DIR_LEN + 1)),
            Err(ConnectError::InvalidResponse)
        );
        assert_eq!(
            validate_download_dir_local("bad\0path"),
            Err(ConnectError::InvalidResponse)
        );
        // Existence is judged by the daemon only: a non-existent local path
        // is still valid here.
        assert!(validate_download_dir_local("/definitely/not/here-remote").is_ok());
        assert!(validate_download_dir_local("").is_ok());
    }

    #[test]
    fn download_dir_patch_body_uses_general_category_and_before() {
        let body = serde_json::to_value(&SettingsDirPatchBody {
            changes: vec![SettingsDirChangeBody {
                category: "General",
                key: "default_download_dir",
                before: "/a",
                value: "/b",
            }],
        })
        .expect("patch body serializes");
        assert_eq!(
            body,
            serde_json::json!({"changes": [{
                "category": "General",
                "key": "default_download_dir",
                "before": "/a",
                "value": "/b"
            }]}),
            "the daemon conflict check needs the exact `before` baseline"
        );
    }

    #[test]
    fn download_dir_errors_never_carry_the_path() {
        let secret = "/secret/daemon/path-12345";
        let oversized = format!("{secret}{}", "x".repeat(MAX_DOWNLOAD_DIR_LEN + 1));
        let err = validate_download_dir_local(&oversized).expect_err("over-long must fail");
        assert!(matches!(err, ConnectError::InvalidResponse));
        assert!(!format!("{err:?}").contains(secret));
        assert!(!format!("{err}").contains(secret));
    }

    #[test]
    fn collision_recovery_job_id_validation_is_bounded() {
        assert!(valid_collision_recovery_job_id("recovery-job.fixture"));
        assert!(!valid_collision_recovery_job_id(""));
        assert!(!valid_collision_recovery_job_id(&"a".repeat(513)));
        assert!(!valid_collision_recovery_job_id("a/b"));
        assert!(!valid_collision_recovery_job_id("a\\b"));
        assert!(!valid_collision_recovery_job_id("a\0b"));
        assert!(!valid_collision_recovery_job_id("a\nb"));
        assert!(!valid_collision_recovery_job_id("a\x7fb"));
    }

    #[test]
    fn collision_recovery_basename_validation_preserves_valid_names_and_rejects_path_syntax() {
        for valid in [
            String::from("README"),
            String::from(".env"),
            String::from("..hidden"),
            String::from("archive.tar.gz"),
            String::from("space name.txt"),
            String::from("clé-秘密-🚀.bin"),
            String::from("two..dots"),
            "a".repeat(MAX_COLLISION_RECOVERY_NAME_BYTES),
        ] {
            assert!(
                valid_collision_recovery_basename(&valid),
                "valid basename must be preserved (value withheld)"
            );
        }
        for invalid in [
            String::new(),
            ".".to_string(),
            "..".to_string(),
            "/absolute".to_string(),
            "dir/file".to_string(),
            "dir\\file".to_string(),
            "\\\\server\\share".to_string(),
            "//server/share".to_string(),
            "C:drive".to_string(),
            "C:\\drive".to_string(),
            "name\0rest".to_string(),
            "name\nrest".to_string(),
            "name\rrest".to_string(),
            "name\u{7f}rest".to_string(),
            "name\u{85}rest".to_string(),
            "é".repeat(MAX_COLLISION_RECOVERY_NAME_BYTES / 2 + 1),
        ] {
            assert!(
                !valid_collision_recovery_basename(&invalid),
                "hostile basename must be rejected (value withheld)"
            );
        }
    }

    #[test]
    fn collision_recovery_parse_rejects_malformed_and_strips_path_names() {
        for malformed in [
            &b"not json"[..],
            &b"[]"[..],
            &br#"{"status":"recovery_record_present","manifest_present":"true","destination_present":false,"working_present":false,"candidate_present":false,"ownership_verified":false}"#[..],
            &br#"{"status":"other","manifest_present":true,"destination_present":false,"working_present":false,"candidate_present":false,"ownership_verified":false}"#[..],
            &br#"{"status":"recovery_record_present","manifest_present":true,"destination_present":false,"working_present":false,"candidate_present":false,"ownership_verified":true}"#[..],
        ] {
            assert_eq!(
                parse_collision_recovery(malformed),
                Err(ConnectError::InvalidResponse)
            );
        }

        // Semantic change: extensionless names are valid basenames, so a
        // token-like/extensionless service value is retained as sensitive user
        // content rather than rejected by an impossible secrecy heuristic.
        let body = br#"{
            "status": "recovery_record_present",
            "manifest_present": true,
            "destination_present": false,
            "working_present": false,
            "candidate_present": true,
            "ownership_verified": false,
            "destination_name": "/tmp/secret.bin",
            "working_name": "token-without-dot",
            "candidate_name": "artifact.bin.surge-backup-0123456789abcdef",
            "error": "raw-error",
            "job_id": "recovery-job.fixture"
        }"#;
        let lookup = parse_collision_recovery(body).expect("valid body");
        let CollisionRecoveryLookup::Observed(observation) = lookup else {
            panic!("expected Observed");
        };
        assert_eq!(observation.status(), COLLISION_RECOVERY_STATUS);
        assert!(!observation.ownership_verified());
        assert_eq!(observation.destination_name(), None);
        assert_eq!(observation.working_name(), Some("token-without-dot"));
        assert_eq!(
            observation.candidate_name(),
            Some("artifact.bin.surge-backup-0123456789abcdef")
        );
        // Names remain absent from Debug but are exposed by Serialize.
        let debug = format!("{observation:?}");
        assert!(!debug.contains("token-without-dot"));
        assert!(!debug.contains("artifact.bin.surge-backup-0123456789abcdef"));
        let serialized = serde_json::to_string(&observation).expect("observation serializes");
        assert!(serialized.contains("token-without-dot"));
    }
}
