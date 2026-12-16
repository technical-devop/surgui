// TEST ONLY — synthetic fixture data only, no real paths/secrets.
// Daemon vs local contract labeling:
// - "daemon schema (flat JSON)" = the actual wire shape served by the
//   loopback fixture below (flat object with status/booleans/basename hints
//   plus ignored raw-path/error extras). This is what the daemon is assumed
//   to send.
// - "local contract (Observed/Unavailable)" = our proposed Rust-only
//   `CollisionRecoveryLookup` enum used inside the app. It is NOT the daemon
//   schema and must never be assumed to be the wire shape.
// This file remains a compile-time missing-API baseline: it references
// `SurgeClient::connect`, `get_collision_recovery`, `CollisionRecoveryLookup`
// and `ConnectError`, which are not yet implemented. It is expected not to
// compile until that API exists. No product code is changed here.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use surge_desktop_lib::surge_client::{CollisionRecoveryLookup, ConnectError, SurgeClient};

const ACCEPT_DEADLINE: Duration = Duration::from_secs(5);
const READ_DEADLINE: Duration = Duration::from_secs(2);
const WRITE_DEADLINE: Duration = Duration::from_secs(2);
const POLL_INTERVAL: Duration = Duration::from_millis(10);
const MAX_HEADER_BYTES: usize = 8 * 1024;
const MAX_RESPONSE_BYTES: usize = 16 * 1024;

// Bounds the whole async client call (connect + lookup) so a hung daemon
// cannot hang the test forever. Fixture cleanup is retained via RAII:
// `ScriptedServer` implements `Drop`, and every test still calls `finish()`
// on the success path; on timeout/panic `Drop` still stops the thread.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(10);

const FIXTURE_TOKEN: &str = "test-token";
const JOB_ID: &str = "recovery-job-fixture";
const PRIVATE_DIR: &str = "/private/daemon/recovery-fixture";
const RAW_ERROR_SENTINEL: &str = "daemon-raw-error-fixture-6f3a";

const RECOVERY_STATUS: &str = "recovery_record_present";
const DESTINATION_NAME: &str = "artifact.bin";
const CANDIDATE_NAME: &str = "artifact.bin.surge-backup-0123456789abcdef";

const LEAK_SENTINELS: [&str; 4] = [PRIVATE_DIR, RAW_ERROR_SENTINEL, JOB_ID, FIXTURE_TOKEN];

const LIST_BODY: &str = r#"[{"id":"f-001","url":"https://dl.example.test/alpha.bin","filename":"alpha.bin","total_size":1024,"downloaded":0,"progress":0.0,"speed":0.0,"status":"queued","eta":-1}]"#;

struct Captured {
    request_line: String,
    authorization: Option<String>,
}

struct ScriptedServer {
    base_url: String,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<Vec<Captured>>>,
}

impl ScriptedServer {
    fn spawn(responses: Vec<(&'static str, String)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut captured = Vec::with_capacity(responses.len());
            for (status_line, body) in responses {
                let Some(mut stream) = accept_one(&listener, &thread_stop) else {
                    break;
                };
                let head = read_head(&mut stream, &thread_stop);
                captured.push(parse_head(&head));
                write_json_response(&mut stream, status_line, &body, &thread_stop);
            }
            captured
        });
        Self {
            base_url: format!("http://{addr}"),
            stop,
            handle: Some(handle),
        }
    }

    fn base_url(&self) -> String {
        self.base_url.clone()
    }

    fn finish(mut self) -> Vec<Captured> {
        self.stop.store(true, Ordering::SeqCst);
        self.handle
            .take()
            .expect("server handle present")
            .join()
            .expect("fixture server thread panicked")
    }
}

impl Drop for ScriptedServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn accept_one(listener: &TcpListener, stop: &AtomicBool) -> Option<TcpStream> {
    listener
        .set_nonblocking(true)
        .expect("nonblocking listener");
    let deadline = Instant::now() + ACCEPT_DEADLINE;
    loop {
        if stop.load(Ordering::SeqCst) {
            return None;
        }
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).expect("blocking stream");
                return Some(stream);
            }
            Err(ref error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "no loopback connection accepted within {:?}",
                    ACCEPT_DEADLINE
                );
                thread::sleep(POLL_INTERVAL);
            }
            Err(_) => panic!("accept failed"),
        }
    }
}

fn read_head(stream: &mut TcpStream, stop: &AtomicBool) -> String {
    let deadline = Instant::now() + READ_DEADLINE;
    let mut buf = [0u8; 512];
    let mut head = Vec::new();
    while !head.windows(4).any(|window| window == b"\r\n\r\n") {
        if stop.load(Ordering::SeqCst) {
            panic!("fixture server stopped before request headers completed");
        }
        assert!(
            head.len() < MAX_HEADER_BYTES,
            "request headers exceeded {} byte fixture bound",
            MAX_HEADER_BYTES
        );
        let now = Instant::now();
        assert!(
            now < deadline,
            "request headers were not completed within {:?}",
            READ_DEADLINE
        );
        let wait = (deadline - now).min(POLL_INTERVAL);
        stream
            .set_read_timeout(Some(wait))
            .expect("set bounded read timeout");
        let room = (MAX_HEADER_BYTES - head.len()).min(buf.len());
        match stream.read(&mut buf[..room]) {
            Ok(0) => break,
            Ok(n) => head.extend_from_slice(&buf[..n]),
            Err(ref error)
                if error.kind() == std::io::ErrorKind::TimedOut
                    || error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(_) => panic!("request header read failed"),
        }
    }
    String::from_utf8_lossy(&head).to_string()
}

fn parse_head(head: &str) -> Captured {
    let mut lines = head.split("\r\n");
    let request_line = lines.next().unwrap_or_default().trim().to_string();
    let authorization = lines
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("authorization"))
        .map(|(_, value)| value.trim().to_string());
    Captured {
        request_line,
        authorization,
    }
}

fn write_json_response(
    stream: &mut TcpStream,
    status_line: &str,
    body: &str,
    stop: &AtomicBool,
) {
    let response = format!(
        "HTTP/1.1 {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{}",
        status_line,
        body.len(),
        body
    );
    assert!(
        response.len() <= MAX_RESPONSE_BYTES,
        "fixture response exceeded {} byte bound",
        MAX_RESPONSE_BYTES
    );
    let deadline = Instant::now() + WRITE_DEADLINE;
    let mut written = 0;
    while written < response.len() {
        if stop.load(Ordering::SeqCst) {
            panic!("fixture server stopped during response write");
        }
        let now = Instant::now();
        assert!(
            now < deadline,
            "fixture response write was not completed within {:?}",
            WRITE_DEADLINE
        );
        let wait = (deadline - now).min(POLL_INTERVAL);
        stream
            .set_write_timeout(Some(wait))
            .expect("set bounded write timeout");
        match stream.write(&response.as_bytes()[written..]) {
            Ok(0) => panic!("fixture response write made no progress"),
            Ok(n) => written += n,
            Err(ref error)
                if error.kind() == std::io::ErrorKind::TimedOut
                    || error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(_) => panic!("fixture response write failed"),
        }
    }
    let _ = stream.flush();
}

fn assert_authenticated_recovery_request(captured: &[Captured]) {
    assert_eq!(captured.len(), 2, "expected connect and recovery requests");
    assert!(
        captured[0].request_line.starts_with("GET /list "),
        "first request must be an authenticated GET /list"
    );
    let expected_authorization = format!("Bearer {FIXTURE_TOKEN}");
    assert!(
        captured[0].authorization.as_deref() == Some(expected_authorization.as_str()),
        "connect authorization header did not match fixture credential (value withheld)"
    );
    assert!(
        captured[1].request_line.starts_with("GET "),
        "recovery lookup must use GET"
    );
    assert!(
        captured[1].authorization.as_deref() == Some(expected_authorization.as_str()),
        "recovery authorization header did not match fixture credential (value withheld)"
    );
    let target = captured[1]
        .request_line
        .split_whitespace()
        .nth(1)
        .unwrap_or_default();
    let parsed =
        url::Url::parse(&format!("http://127.0.0.1{target}")).expect("recovery target must parse");
    assert!(
        parsed.path() == "/collision-recovery",
        "recovery lookup must use the exact collision-recovery route"
    );
    // Require exactly one query parameter: the intended id, and no other query.
    let pairs: Vec<(String, String)> = parsed
        .query_pairs()
        .map(|(k, v)| (k.into_owned(), v.into_owned()))
        .collect();
    assert!(
        pairs.len() == 1,
        "recovery lookup must send exactly one query parameter (actual count withheld)"
    );
    assert!(
        pairs[0].0 == "id",
        "the single recovery query parameter must be named id (actual name withheld)"
    );
    assert!(
        pairs[0].1 == JOB_ID,
        "recovery lookup must round-trip the requested job id (value withheld)"
    );
    assert!(
        !target.contains(';') && !target.contains('&'),
        "recovery target must not contain extra query separators"
    );
}

// Daemon schema (flat JSON) success fixture. This models the actual wire
// shape assumed from the daemon: a flat object. It is NOT the local
// `Observed` contract; the client must project this into the local contract
// and drop raw paths / secrets.
fn success_body() -> String {
    success_body_with_overrides(None, None, None, None)
}

// Daemon schema (flat JSON) with overrides for hostile-value cases. Each
// `Option<String>` replaces the corresponding recognized wire field when
// `Some`. Callers use synthetic hostile payloads only.
fn success_body_with_overrides(
    status: Option<String>,
    destination_name: Option<String>,
    working_name: Option<String>,
    candidate_name: Option<String>,
) -> String {
    let mut body = json!({
        "status": status.as_deref().unwrap_or(RECOVERY_STATUS),
        "manifest_present": true,
        "destination_present": true,
        "working_present": false,
        "candidate_present": true,
        "ownership_verified": false,
        "destination_name": destination_name.as_deref().unwrap_or(DESTINATION_NAME),
        "candidate_name": candidate_name.as_deref().unwrap_or(CANDIDATE_NAME),
    });
    let object = body
        .as_object_mut()
        .expect("success fixture must be a JSON object");
    if let Some(working) = working_name {
        object.insert("working_name".to_string(), json!(working));
    }
    // INJECTION ONLY (not part of the daemon schema contract under test):
    // raw paths, job id, credential, and daemon error that must be ignored
    // and never surface through the local-contract serialization or Debug.
    object.insert(
        "destination".to_string(),
        json!(format!("{PRIVATE_DIR}/artifact.bin")),
    );
    object.insert(
        "working".to_string(),
        json!(format!("{PRIVATE_DIR}/artifact.bin.surge")),
    );
    object.insert(
        "candidate".to_string(),
        json!(format!("{PRIVATE_DIR}/{CANDIDATE_NAME}")),
    );
    object.insert(
        "manifest".to_string(),
        json!(format!(
            "{PRIVATE_DIR}/.surge-recovery-0123456789abcdef"
        )),
    );
    object.insert("job_id".to_string(), json!(JOB_ID));
    object.insert("error".to_string(), json!(RAW_ERROR_SENTINEL));
    object.insert(
        "authorization".to_string(),
        json!(format!("Bearer {FIXTURE_TOKEN}")),
    );
    body.to_string()
}

// Synthetic hostile payloads only. Each covers one attack shape the local
// contract must reject or sanitize when seen in a recognized wire field:
// absolute path, traversal, control bytes, or secret/sentinel exfiltration.
fn hostile_samples() -> Vec<String> {
    vec![
        String::from("/tmp/surge-hostile-absolute-fixture"),
        format!("{PRIVATE_DIR}/artifact.bin"),
        String::from("../../etc/passwd-fixture"),
        String::from("..\\..\\windows-fixture"),
        String::from("artifact.bin\x00evil-fixture"),
        String::from("name\nwith\rcontrols\x1b-fixture"),
        String::from(FIXTURE_TOKEN),
        String::from(JOB_ID),
        String::from(RAW_ERROR_SENTINEL),
        String::from(PRIVATE_DIR),
        format!("/absolute\x00\n../{RAW_ERROR_SENTINEL}"),
    ]
}

fn assert_sanitized_error(error: &ConnectError) {
    let debug = format!("{error:?}");
    let display = format!("{error}");
    for leaked in LEAK_SENTINELS {
        assert!(
            !debug.contains(leaked),
            "error Debug must not leak daemon path, raw error, job id, or credential"
        );
        assert!(
            !display.contains(leaked),
            "error Display must not leak daemon path, raw error, job id, or credential"
        );
    }
    // Hostile control/path bytes must never appear raw in error strings.
    for marker in ["/private/", "/tmp/", "..", "\0", "\n", "\r", "\x1b"] {
        assert!(
            !debug.contains(marker),
            "error Debug must not expose hostile path or control bytes"
        );
        assert!(
            !display.contains(marker),
            "error Display must not expose hostile path or control bytes"
        );
    }
}

fn assert_error_hides_hostile(error: &ConnectError, hostile: &str) {
    assert_sanitized_error(error);
    // Only assert raw containment for printable hostiles; controls/escapes
    // are covered by the structural checks above plus field-level rejection.
    let printable = hostile.chars().all(|c| !c.is_control() || c == ' ');
    if printable && !hostile.is_empty() {
        let debug = format!("{error:?}");
        let display = format!("{error}");
        assert!(
            !debug.contains(hostile),
            "error Debug must never expose hostile bytes (value withheld)"
        );
        assert!(
            !display.contains(hostile),
            "error Display must never expose hostile bytes (value withheld)"
        );
    }
}

// Semantic basename invariants for the local contract: basenames must be
// narrow, separator-free, traversal-free, and control-free. Validates the
// actual returned field value by pattern, not by pinning Debug/serialization.
fn assert_safe_basename_pattern(value: &str) {
    assert!(
        !value.is_empty(),
        "basename must be non-empty (value withheld)"
    );
    assert!(
        value.len() <= 255,
        "basename must be bounded (value withheld)"
    );
    assert!(
        !value.contains('/'),
        "basename must not contain path separators (value withheld)"
    );
    assert!(
        !value.contains('\\'),
        "basename must not contain path separators (value withheld)"
    );
    assert!(
        !value.contains(".."),
        "basename must not contain traversal (value withheld)"
    );
    assert!(
        !value.contains('\0'),
        "basename must not contain control bytes (value withheld)"
    );
    assert!(
        !value.chars().any(|c| c.is_control()),
        "basename must not contain control bytes (value withheld)"
    );
    for leaked in LEAK_SENTINELS {
        assert!(
            !value.contains(leaked),
            "basename must not echo daemon path, raw error, job id, or credential"
        );
    }
}

fn assert_safe_status_pattern(value: &str) {
    assert!(
        !value.is_empty(),
        "status must be non-empty (value withheld)"
    );
    assert!(
        value.len() <= 256,
        "status must be bounded (value withheld)"
    );
    assert!(
        !value.contains('/'),
        "status must not contain path separators (value withheld)"
    );
    assert!(
        !value.contains('\\'),
        "status must not contain path separators (value withheld)"
    );
    assert!(
        !value.contains(".."),
        "status must not contain traversal (value withheld)"
    );
    assert!(
        !value.chars().any(|c| c.is_control()),
        "status must not contain control bytes (value withheld)"
    );
    for leaked in [PRIVATE_DIR, RAW_ERROR_SENTINEL, FIXTURE_TOKEN] {
        assert!(
            !value.contains(leaked),
            "status must not echo daemon path, raw error, or credential"
        );
    }
    // JOB_ID echo in status is also hostile; status must be the fixed marker
    // on the happy path, never the requested id.
    assert!(
        !value.contains(JOB_ID),
        "status must not echo the requested job id"
    );
}

fn collect_string_leaves(value: &Value, out: &mut Vec<String>) {
    match value {
        Value::String(s) => out.push(s.clone()),
        Value::Array(items) => {
            for item in items {
                collect_string_leaves(item, out);
            }
        }
        Value::Object(map) => {
            for (_, v) in map {
                collect_string_leaves(v, out);
            }
        }
        _ => {}
    }
}

// Validates local-contract serialization by pattern/semantic invariants
// without requiring an exact enum shape (e.g. `{"Observed": {...}}`).
// Checks: valid JSON, no leak sentinels anywhere, no path/traversal/control
// bytes in any string leaf.
fn assert_serialized_local_contract_invariants(serialized_text: &str) {
    for leaked in LEAK_SENTINELS {
        assert!(
            !serialized_text.contains(leaked),
            "local-contract serialization must not leak daemon path, raw error, job id, or credential"
        );
    }
    let parsed: Value =
        serde_json::from_str(serialized_text).expect("local-contract serialization must be JSON");
    let mut leaves = Vec::new();
    collect_string_leaves(&parsed, &mut leaves);
    for leaf in &leaves {
        assert!(
            !leaf.contains(PRIVATE_DIR),
            "serialized leaf must not contain daemon path (value withheld)"
        );
        assert!(
            !leaf.contains(RAW_ERROR_SENTINEL),
            "serialized leaf must not contain daemon error (value withheld)"
        );
        // Credential/job-id must never appear as a serialized leaf for the
        // observation contract.
        assert!(
            !leaf.contains(FIXTURE_TOKEN),
            "serialized leaf must not contain credential (value withheld)"
        );
        assert!(
            !leaf.contains(JOB_ID),
            "serialized leaf must not echo the requested job id"
        );
        assert!(
            !leaf.contains('\0'),
            "serialized leaf must not contain control bytes (value withheld)"
        );
        assert!(
            !leaf.chars().any(|c| c.is_control()),
            "serialized leaf must not contain control bytes (value withheld)"
        );
    }
    // Basename-like leaves must not look like absolute paths or traversal.
    // This is a pattern check only; it does not pin exact keys or shape.
    for leaf in &leaves {
        if leaf.contains('/') || leaf.contains('\\') {
            // Allow URL-like leaves if a future shape adds one, but the
            // current collision-recovery observation must not need them;
            // flag absolute/traversal shapes explicitly without naming values.
            let looks_hostile =
                leaf.starts_with('/') || leaf.contains("..") || leaf.contains(PRIVATE_DIR);
            assert!(
                !looks_hostile,
                "serialized leaf must not be an absolute path or traversal (value withheld)"
            );
        }
    }
}

fn assert_serialized_hides_hostile(serialized_text: &str, hostile: &str) {
    assert_serialized_local_contract_invariants(serialized_text);
    let parsed: Value =
        serde_json::from_str(serialized_text).expect("serialization must remain JSON");
    let mut leaves = Vec::new();
    collect_string_leaves(&parsed, &mut leaves);
    for leaf in &leaves {
        assert!(
            leaf != hostile,
            "serialized output must not echo hostile field bytes verbatim"
        );
        if !hostile.is_empty() && hostile.chars().all(|c| !c.is_control()) {
            assert!(
                !leaf.contains(hostile),
                "serialized output must not expose hostile bytes (value withheld)"
            );
        }
    }
}

// Validates local-contract Debug by pattern/semantic invariants without
// pinning the exact string and without requiring basename strings to appear.
// Checks: correct local label present, no leak sentinels, no raw hostile
// path/control bytes.
fn assert_debug_local_contract_invariants(debug: &str, expected_label: &str) {
    assert!(
        debug.contains(expected_label),
        "local-contract Debug must carry its contract label (actual value withheld)"
    );
    for leaked in LEAK_SENTINELS {
        assert!(
            !debug.contains(leaked),
            "local-contract Debug must not leak daemon path, raw error, job id, or credential"
        );
    }
    for marker in [PRIVATE_DIR, "/tmp/", "\0", "\n", "\r", "\x1b"] {
        assert!(
            !debug.contains(marker),
            "local-contract Debug must not expose hostile path or control bytes"
        );
    }
}

fn assert_debug_hides_hostile(debug: &str, hostile: &str) {
    for leaked in LEAK_SENTINELS {
        assert!(
            !debug.contains(leaked),
            "Debug must not leak daemon path, raw error, job id, or credential"
        );
    }
    if !hostile.is_empty() && hostile.chars().all(|c| !c.is_control()) {
        assert!(
            !debug.contains(hostile),
            "Debug must never expose hostile bytes (value withheld)"
        );
    }
}

// Bounds connect + lookup with a single timeout while keeping `server` alive
// for RAII cleanup. Returns the inner outcome; panics on timeout (which still
// unwinds through `ScriptedServer::drop`).
async fn timed_connect_and_lookup(
    base: &str,
) -> Result<CollisionRecoveryLookup, ConnectError> {
    let owned_base = base.to_owned();
    let inner = tokio::time::timeout(CLIENT_TIMEOUT, async move {
        let client = SurgeClient::connect(&owned_base, FIXTURE_TOKEN).await?;
        client.get_collision_recovery(JOB_ID).await
    })
    .await;
    match inner {
        Ok(outcome) => outcome,
        Err(_) => panic!("client call exceeded timeout (duration withheld)"),
    }
}

#[tokio::test]
async fn collision_recovery_success_is_authenticated_basename_only_observation() {
    let server = ScriptedServer::spawn(vec![
        ("200 OK", LIST_BODY.to_string()),
        ("200 OK", success_body()),
    ]);
    let base = server.base_url();
    let outcome = timed_connect_and_lookup(&base).await;
    let captured = server.finish();
    assert_authenticated_recovery_request(&captured);

    let lookup = match outcome {
        Ok(lookup) => lookup,
        Err(error) => {
            assert_sanitized_error(&error);
            panic!("get_collision_recovery returned a sanitized error");
        }
    };
    // Local contract projection (NOT daemon schema): daemon flat JSON must
    // be reduced to basename-only observation.
    let CollisionRecoveryLookup::Observed {
        status,
        manifest_present,
        destination_present,
        working_present,
        candidate_present,
        ownership_verified,
        destination_name,
        working_name,
        candidate_name,
    } = &lookup
    else {
        panic!("expected CollisionRecoveryLookup::Observed");
    };
    // Semantic invariants on actual returned fields (pattern, not exact
    // Debug/serialization shape).
    assert!(
        status == RECOVERY_STATUS,
        "success status must be the fixed recovery availability marker"
    );
    assert_safe_status_pattern(status);
    assert!(*manifest_present, "manifest_present must be preserved");
    assert!(
        *destination_present,
        "destination_present must be preserved"
    );
    assert!(!*working_present, "working_present must be preserved");
    assert!(*candidate_present, "candidate_present must be preserved");
    assert!(
        !*ownership_verified,
        "ownership_verified must remain false"
    );
    let dest = destination_name.as_deref().expect("destination basename present");
    assert!(
        dest == DESTINATION_NAME,
        "destination basename must be preserved and contain no path"
    );
    assert_safe_basename_pattern(dest);
    assert!(
        working_name.is_none(),
        "an omitted optional basename must remain absent"
    );
    let cand = candidate_name.as_deref().expect("candidate basename present");
    assert!(
        cand == CANDIDATE_NAME,
        "candidate basename must be preserved and contain no path"
    );
    assert_safe_basename_pattern(cand);

    // Local-contract serialization/Debug validated by invariants only: no
    // exact enum shape, no exact Debug string, no required basename dump.
    let serialized_text = serde_json::to_string(&lookup).expect("local-contract lookup must serialize");
    assert_serialized_local_contract_invariants(&serialized_text);
    // Spot-check that safe observation values survive without pinning shape.
    let parsed: Value =
        serde_json::from_str(&serialized_text).expect("serialization must be JSON");
    let mut leaves = Vec::new();
    collect_string_leaves(&parsed, &mut leaves);
    assert!(
        leaves.iter().any(|s| s == RECOVERY_STATUS),
        "serialized observation must preserve the safe status marker"
    );
    let debug = format!("{lookup:?}");
    assert_debug_local_contract_invariants(&debug, "Observed");
}

#[tokio::test]
async fn collision_recovery_404_is_ambiguous_unavailable() {
    let mut not_found = String::from("Collision recovery record not available\n");
    // INJECTION ONLY: a hostile or misbehaving 404 body with raw paths, job id,
    // credential, and daemon error that must never surface in the outcome.
    not_found.push_str(&format!(
        "{PRIVATE_DIR}\n{RAW_ERROR_SENTINEL}\n{JOB_ID}\n{FIXTURE_TOKEN}\n"
    ));
    let server = ScriptedServer::spawn(vec![
        ("200 OK", LIST_BODY.to_string()),
        ("404 Not Found", not_found),
    ]);
    let base = server.base_url();
    let outcome = timed_connect_and_lookup(&base).await;
    let captured = server.finish();
    assert_authenticated_recovery_request(&captured);

    let lookup = match outcome {
        Ok(lookup) => lookup,
        Err(error) => {
            assert_sanitized_error(&error);
            panic!("404 must map to CollisionRecoveryLookup::Unavailable, not an error");
        }
    };
    assert!(
        matches!(lookup, CollisionRecoveryLookup::Unavailable),
        "404 must be ambiguous unavailable, not an observed recovery or definitive absence"
    );
    let serialized_text =
        serde_json::to_string(&lookup).expect("local-contract unavailable lookup must serialize");
    assert_serialized_local_contract_invariants(&serialized_text);
    let debug = format!("{lookup:?}");
    assert_debug_local_contract_invariants(&debug, "Unavailable");
}

// Hostile `destination_name`: absolute paths, traversal, controls, and
// secrets in the recognized daemon wire field must be rejected (Err or
// Unavailable/None) or sanitized; Debug/serialized errors must never expose
// the hostile bytes.
#[tokio::test]
async fn collision_recovery_hostile_destination_name_is_rejected_or_sanitized() {
    for hostile in hostile_samples() {
        let server = ScriptedServer::spawn(vec![
            ("200 OK", LIST_BODY.to_string()),
            (
                "200 OK",
                success_body_with_overrides(None, Some(hostile.clone()), None, None),
            ),
        ]);
        let base = server.base_url();
        let outcome = timed_connect_and_lookup(&base).await;
        let captured = server.finish();
        assert_authenticated_recovery_request(&captured);
        match &outcome {
            Ok(CollisionRecoveryLookup::Observed {
                destination_name,
                ..
            }) => {
                match destination_name {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != &hostile,
                            "hostile destination_name must not be echoed verbatim"
                        );
                        assert_safe_basename_pattern(returned);
                        assert!(
                            !returned.contains(&hostile),
                            "sanitized destination_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text =
                    serde_json::to_string(lookup).expect("observed lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Ok(CollisionRecoveryLookup::Unavailable) => {
                let lookup = outcome.as_ref().expect("unavailable outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                let text =
                    serde_json::to_string(lookup).expect("unavailable lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Err(error) => {
                assert_error_hides_hostile(error, &hostile);
            }
        }
    }
}

// Hostile `working_name`: same reject/sanitize contract as above.
#[tokio::test]
async fn collision_recovery_hostile_working_name_is_rejected_or_sanitized() {
    for hostile in hostile_samples() {
        let server = ScriptedServer::spawn(vec![
            ("200 OK", LIST_BODY.to_string()),
            (
                "200 OK",
                success_body_with_overrides(None, None, Some(hostile.clone()), None),
            ),
        ]);
        let base = server.base_url();
        let outcome = timed_connect_and_lookup(&base).await;
        let captured = server.finish();
        assert_authenticated_recovery_request(&captured);
        match &outcome {
            Ok(CollisionRecoveryLookup::Observed { working_name, .. }) => {
                match working_name {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != &hostile,
                            "hostile working_name must not be echoed verbatim"
                        );
                        assert_safe_basename_pattern(returned);
                        assert!(
                            !returned.contains(&hostile),
                            "sanitized working_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text =
                    serde_json::to_string(lookup).expect("observed lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Ok(CollisionRecoveryLookup::Unavailable) => {
                let lookup = outcome.as_ref().expect("unavailable outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                let text =
                    serde_json::to_string(lookup).expect("unavailable lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Err(error) => {
                assert_error_hides_hostile(error, &hostile);
            }
        }
    }
}

// Hostile `candidate_name`: same reject/sanitize contract as above.
#[tokio::test]
async fn collision_recovery_hostile_candidate_name_is_rejected_or_sanitized() {
    for hostile in hostile_samples() {
        let server = ScriptedServer::spawn(vec![
            ("200 OK", LIST_BODY.to_string()),
            (
                "200 OK",
                success_body_with_overrides(None, None, None, Some(hostile.clone())),
            ),
        ]);
        let base = server.base_url();
        let outcome = timed_connect_and_lookup(&base).await;
        let captured = server.finish();
        assert_authenticated_recovery_request(&captured);
        match &outcome {
            Ok(CollisionRecoveryLookup::Observed {
                candidate_name, ..
            }) => {
                match candidate_name {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != &hostile,
                            "hostile candidate_name must not be echoed verbatim"
                        );
                        assert_safe_basename_pattern(returned);
                        assert!(
                            !returned.contains(&hostile),
                            "sanitized candidate_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text =
                    serde_json::to_string(lookup).expect("observed lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Ok(CollisionRecoveryLookup::Unavailable) => {
                let lookup = outcome.as_ref().expect("unavailable outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                let text =
                    serde_json::to_string(lookup).expect("unavailable lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Err(error) => {
                assert_error_hides_hostile(error, &hostile);
            }
        }
    }
}

// Hostile `status`: same reject/sanitize contract as above. A hostile status
// must never become the observed status verbatim.
#[tokio::test]
async fn collision_recovery_hostile_status_is_rejected_or_sanitized() {
    for hostile in hostile_samples() {
        let server = ScriptedServer::spawn(vec![
            ("200 OK", LIST_BODY.to_string()),
            (
                "200 OK",
                success_body_with_overrides(Some(hostile.clone()), None, None, None),
            ),
        ]);
        let base = server.base_url();
        let outcome = timed_connect_and_lookup(&base).await;
        let captured = server.finish();
        assert_authenticated_recovery_request(&captured);
        match &outcome {
            Ok(CollisionRecoveryLookup::Observed { status, .. }) => {
                assert!(
                    status != &hostile,
                    "hostile status must not be echoed verbatim"
                );
                assert_safe_status_pattern(status);
                assert!(
                    !status.contains(&hostile),
                    "sanitized status must not expose hostile bytes"
                );
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text =
                    serde_json::to_string(lookup).expect("observed lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Ok(CollisionRecoveryLookup::Unavailable) => {
                let lookup = outcome.as_ref().expect("unavailable outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                let text =
                    serde_json::to_string(lookup).expect("unavailable lookup must serialize");
                assert_serialized_hides_hostile(&text, &hostile);
            }
            Err(error) => {
                assert_error_hides_hostile(error, &hostile);
            }
        }
    }
}
