// TEST ONLY — synthetic fixture data only, no real paths/secrets.
// Daemon vs local contract labeling:
// - "daemon schema (flat JSON)" = the actual wire shape served by the
//   loopback fixture below (flat object with status/booleans/basename hints
//   plus ignored raw-path/error extras). This is what the daemon is assumed
//   to send.
// - "local contract (Observed/Unavailable)" = our proposed Rust-only
//   `CollisionRecoveryLookup` enum used inside the app. It is NOT the daemon
//   schema and must never be assumed to be the wire shape.
// This is the backend recovery-client contract suite for
// `SurgeClient::connect`, `get_collision_recovery`,
// `CollisionRecoveryLookup` and `ConnectError`. Recovery basenames are
// sensitive user content (arbitrary filenames can be credential-like): Debug
// and errors never expose them, while Serialize intentionally does. The
// semantic change is explicit: structurally valid extensionless/dotted/
// dotfile/Unicode/space names are returned, not rejected by an impossible
// character-based secrecy heuristic; only path/control/NUL/colon and exact
// dot/dotdot shapes are stripped. No UI/Tauri wiring is added here.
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

const MAX_RECOVERY_BODY_BYTES: usize = 16 * 1024;

struct Captured {
    request_line: String,
    authorization: Option<String>,
}

enum ScriptedResponse {
    Json(&'static str, String),
    ChunkedOversized(&'static str, usize),
    StallAfterHeaders(&'static str),
}

impl From<(&'static str, String)> for ScriptedResponse {
    fn from((status_line, body): (&'static str, String)) -> Self {
        Self::Json(status_line, body)
    }
}

struct ScriptedServer {
    base_url: String,
    stop: Arc<AtomicBool>,
    handle: Option<JoinHandle<Vec<Captured>>>,
}

impl ScriptedServer {
    fn spawn(responses: Vec<(&'static str, String)>) -> Self {
        Self::spawn_scripted(responses.into_iter().map(ScriptedResponse::from).collect())
    }

    fn spawn_scripted(responses: Vec<ScriptedResponse>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback test server");
        let addr = listener.local_addr().expect("local addr");
        let stop = Arc::new(AtomicBool::new(false));
        let thread_stop = Arc::clone(&stop);
        let handle = thread::spawn(move || {
            let mut captured = Vec::with_capacity(responses.len());
            for response in responses {
                let Some(mut stream) = accept_one(&listener, &thread_stop) else {
                    break;
                };
                let head = read_head(&mut stream, &thread_stop);
                captured.push(parse_head(&head));
                match response {
                    ScriptedResponse::Json(status_line, body) => {
                        write_json_response(&mut stream, status_line, &body, &thread_stop);
                    }
                    ScriptedResponse::ChunkedOversized(status_line, total_bytes) => {
                        write_chunked_oversized_response(
                            &mut stream,
                            status_line,
                            total_bytes,
                            &thread_stop,
                        );
                    }
                    ScriptedResponse::StallAfterHeaders(status_line) => {
                        stall_response(&mut stream, status_line, &thread_stop);
                    }
                }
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

fn write_stream_bytes(
    stream: &mut TcpStream,
    bytes: &[u8],
    stop: &AtomicBool,
    allow_client_disconnect: bool,
) -> bool {
    let deadline = Instant::now() + WRITE_DEADLINE;
    let mut written = 0;
    while written < bytes.len() {
        if stop.load(Ordering::SeqCst) {
            if allow_client_disconnect {
                return false;
            }
            panic!("fixture server stopped during response write");
        }
        let now = Instant::now();
        if now >= deadline {
            if allow_client_disconnect {
                return false;
            }
            panic!(
                "fixture response write was not completed within {:?}",
                WRITE_DEADLINE
            );
        }
        let wait = (deadline - now).min(POLL_INTERVAL);
        stream
            .set_write_timeout(Some(wait))
            .expect("set bounded write timeout");
        match stream.write(&bytes[written..]) {
            Ok(0) => {
                if allow_client_disconnect {
                    return false;
                }
                panic!("fixture response write made no progress");
            }
            Ok(n) => written += n,
            Err(ref error)
                if error.kind() == std::io::ErrorKind::TimedOut
                    || error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(ref error)
                if allow_client_disconnect
                    && matches!(
                        error.kind(),
                        std::io::ErrorKind::BrokenPipe
                            | std::io::ErrorKind::ConnectionReset
                            | std::io::ErrorKind::ConnectionAborted
                    ) =>
            {
                return false;
            }
            Err(_) => {
                if allow_client_disconnect {
                    return false;
                }
                panic!("fixture response write failed");
            }
        }
    }
    true
}

fn write_json_response(stream: &mut TcpStream, status_line: &str, body: &str, stop: &AtomicBool) {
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
    let _ = write_stream_bytes(stream, response.as_bytes(), stop, false);
    let _ = stream.flush();
}

fn write_chunked_oversized_response(
    stream: &mut TcpStream,
    status_line: &str,
    total_bytes: usize,
    stop: &AtomicBool,
) {
    let head = format!(
        "HTTP/1.1 {}\r\ncontent-type: application/json\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n",
        status_line
    );
    if !write_stream_bytes(stream, head.as_bytes(), stop, true) {
        return;
    }
    let chunk = vec![b'a'; 4096];
    let mut remaining = total_bytes;
    while remaining > 0 {
        let n = remaining.min(chunk.len());
        let size_line = format!("{:X}\r\n", n);
        if !write_stream_bytes(stream, size_line.as_bytes(), stop, true) {
            return;
        }
        if !write_stream_bytes(stream, &chunk[..n], stop, true) {
            return;
        }
        if !write_stream_bytes(stream, b"\r\n", stop, true) {
            return;
        }
        remaining -= n;
    }
    if write_stream_bytes(stream, b"0\r\n\r\n", stop, true) {
        let _ = stream.flush();
    }
}

fn stall_response(stream: &mut TcpStream, status_line: &str, stop: &AtomicBool) {
    let head = format!(
        "HTTP/1.1 {}\r\ncontent-type: application/json\r\ncontent-length: 64\r\nconnection: close\r\n\r\n",
        status_line
    );
    if !write_stream_bytes(stream, head.as_bytes(), stop, true) {
        return;
    }
    if !write_stream_bytes(stream, b"{\"status\":", stop, true) {
        return;
    }
    let _ = stream.flush();
    let deadline = Instant::now() + Duration::from_secs(30);
    while !stop.load(Ordering::SeqCst) && Instant::now() < deadline {
        thread::sleep(POLL_INTERVAL);
    }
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
        json!(format!("{PRIVATE_DIR}/.surge-recovery-0123456789abcdef")),
    );
    object.insert("job_id".to_string(), json!(JOB_ID));
    object.insert("error".to_string(), json!(RAW_ERROR_SENTINEL));
    object.insert(
        "authorization".to_string(),
        json!(format!("Bearer {FIXTURE_TOKEN}")),
    );
    body.to_string()
}

// Synthetic structurally hostile payloads only. Each covers one path/control
// attack shape the local contract must reject when seen in a recognized name
// field: absolute path, traversal, UNC/drive syntax, NUL, or control bytes.
fn structurally_hostile_name_samples() -> Vec<String> {
    vec![
        String::from("/tmp/surge-hostile-absolute-fixture"),
        format!("{PRIVATE_DIR}/artifact.bin"),
        String::from("../../etc/passwd-fixture"),
        String::from("..\\..\\windows-fixture"),
        String::from("artifact.bin\x00evil-fixture"),
        String::from("name\nwith\rcontrols\x1b-fixture"),
        String::from(PRIVATE_DIR),
        format!("/absolute\x00\n../{RAW_ERROR_SENTINEL}"),
        String::from("//server/share/artifact-fixture"),
        String::from("\\\\server\\share\\artifact-fixture"),
        String::from("C:drive-relative-fixture"),
        String::from("C:\\Windows\\artifact-fixture"),
    ]
}

// Structurally valid basenames that are secret-like or non-ASCII. SEMANTIC
// CHANGE: an arbitrary filename can itself be credential-like user content, so
// no basename character heuristic can prove it is not a secret. These names
// must be returned verbatim as sensitive content (never in Debug/errors/logs),
// not rejected or allowlisted as "safe".
fn sensitive_valid_basename_samples() -> Vec<String> {
    vec![
        String::from(FIXTURE_TOKEN),
        String::from(JOB_ID),
        String::from(RAW_ERROR_SENTINEL),
        String::from("README"),
        String::from(".env"),
        String::from("space name.txt"),
        String::from("clé-秘密-🚀.bin"),
        String::from("two..dots"),
    ]
}

fn all_rejected_status_samples() -> Vec<String> {
    let mut samples = structurally_hostile_name_samples();
    samples.extend(sensitive_valid_basename_samples());
    samples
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

// Structural basename invariants for the local contract: UTF-8 byte-bounded,
// not "."/"..", no path separators/NUL/control/drive/UNC syntax. This is NOT a
// secrecy claim: valid Unicode, spaces, extensionless names, dotfiles, and
// secret-like user content are all allowed. Validates the returned value by
// structure, not by pinning Debug/serialization.
fn assert_structurally_valid_basename(value: &str) {
    assert!(
        !value.is_empty(),
        "basename must be non-empty (value withheld)"
    );
    assert!(
        value.len() <= 255,
        "basename must be bounded (value withheld)"
    );
    assert!(
        value != "." && value != "..",
        "basename must not be dot or dotdot (value withheld)"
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
        !value.contains(':'),
        "basename must not contain drive/path separators (value withheld)"
    );
    assert!(
        !value.contains('\0'),
        "basename must not contain NUL (value withheld)"
    );
    assert!(
        !value.chars().any(|c| c.is_control()),
        "basename must not contain control bytes (value withheld)"
    );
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

// Serialization intentionally reveals sensitive recovery names (documented
// contract). Verify the exact multiset of string leaves so no injected raw
// path, error, job id, credential, or extra daemon field leaked alongside the
// expected fixed status and observed names, without printing any value.
fn assert_serialized_exact_sensitive_leaves(serialized_text: &str, expected_leaves: &[&str]) {
    let parsed: Value =
        serde_json::from_str(serialized_text).expect("serialization must remain JSON");
    let mut leaves = Vec::new();
    collect_string_leaves(&parsed, &mut leaves);
    for leaf in &leaves {
        assert!(
            !leaf.contains('\0') && !leaf.chars().any(char::is_control),
            "serialized leaf must not contain control bytes (value withheld)"
        );
        assert!(
            !leaf.contains('/') && !leaf.contains('\\') && !leaf.contains(':'),
            "serialized leaf must remain a structural basename or status (value withheld)"
        );
    }
    for expected in expected_leaves {
        let Some(index) = leaves.iter().position(|leaf| leaf == expected) else {
            panic!("serialized observation missing an expected status/name leaf (value withheld)");
        };
        leaves.remove(index);
    }
    assert!(
        leaves.is_empty(),
        "serialized observation contains an unexpected leaf (value withheld)"
    );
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
async fn timed_connect_and_lookup_with_timeout(
    base: &str,
    timeout: Duration,
) -> Result<CollisionRecoveryLookup, ConnectError> {
    let owned_base = base.to_owned();
    let inner = tokio::time::timeout(timeout, async move {
        let client = SurgeClient::connect(&owned_base, FIXTURE_TOKEN).await?;
        client.get_collision_recovery(JOB_ID).await
    })
    .await;
    match inner {
        Ok(outcome) => outcome,
        Err(_) => panic!("client call exceeded timeout (duration withheld)"),
    }
}

async fn timed_connect_and_lookup(base: &str) -> Result<CollisionRecoveryLookup, ConnectError> {
    timed_connect_and_lookup_with_timeout(base, CLIENT_TIMEOUT).await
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
    // be reduced to basename-only observation. Accessors keep the observation
    // construction-restricted; external callers cannot fabricate fields.
    let CollisionRecoveryLookup::Observed(observation) = &lookup else {
        panic!("expected CollisionRecoveryLookup::Observed");
    };
    // Semantic invariants on actual returned fields (pattern, not exact
    // Debug/serialization shape).
    assert!(
        observation.status() == RECOVERY_STATUS,
        "success status must be the fixed recovery availability marker"
    );
    assert_safe_status_pattern(observation.status());
    assert!(
        observation.manifest_present(),
        "manifest_present must be preserved"
    );
    assert!(
        observation.destination_present(),
        "destination_present must be preserved"
    );
    assert!(
        !observation.working_present(),
        "working_present must be preserved"
    );
    assert!(
        observation.candidate_present(),
        "candidate_present must be preserved"
    );
    assert!(
        !observation.ownership_verified(),
        "ownership_verified must remain false"
    );
    let dest = observation
        .destination_name()
        .expect("destination basename present");
    assert!(
        dest == DESTINATION_NAME,
        "destination basename must be preserved and contain no path"
    );
    assert_structurally_valid_basename(dest);
    assert!(
        observation.working_name().is_none(),
        "an omitted optional basename must remain absent"
    );
    let cand = observation
        .candidate_name()
        .expect("candidate basename present");
    assert!(
        cand == CANDIDATE_NAME,
        "candidate basename must be preserved and contain no path"
    );
    assert_structurally_valid_basename(cand);

    // Local-contract serialization/Debug validated by invariants only: no
    // exact enum shape, no exact Debug string, no required basename dump.
    let serialized_text =
        serde_json::to_string(&lookup).expect("local-contract lookup must serialize");
    assert_serialized_local_contract_invariants(&serialized_text);
    // Spot-check that fixed fixture status survives without pinning shape.
    let parsed: Value = serde_json::from_str(&serialized_text).expect("serialization must be JSON");
    let mut leaves = Vec::new();
    collect_string_leaves(&parsed, &mut leaves);
    assert!(
        leaves.iter().any(|s| s == RECOVERY_STATUS),
        "serialized observation must preserve the fixed status marker"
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
    for hostile in structurally_hostile_name_samples() {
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
            Ok(CollisionRecoveryLookup::Observed(observation)) => {
                match observation.destination_name() {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != hostile.as_str(),
                            "hostile destination_name must not be echoed verbatim"
                        );
                        assert_structurally_valid_basename(returned);
                        assert!(
                            !returned.contains(hostile.as_str()),
                            "sanitized destination_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text = serde_json::to_string(lookup).expect("observed lookup must serialize");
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
    for hostile in structurally_hostile_name_samples() {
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
            Ok(CollisionRecoveryLookup::Observed(observation)) => {
                match observation.working_name() {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != hostile.as_str(),
                            "hostile working_name must not be echoed verbatim"
                        );
                        assert_structurally_valid_basename(returned);
                        assert!(
                            !returned.contains(hostile.as_str()),
                            "sanitized working_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text = serde_json::to_string(lookup).expect("observed lookup must serialize");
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
    for hostile in structurally_hostile_name_samples() {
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
            Ok(CollisionRecoveryLookup::Observed(observation)) => {
                match observation.candidate_name() {
                    None => {}
                    Some(returned) => {
                        assert!(
                            returned != hostile.as_str(),
                            "hostile candidate_name must not be echoed verbatim"
                        );
                        assert_structurally_valid_basename(returned);
                        assert!(
                            !returned.contains(hostile.as_str()),
                            "sanitized candidate_name must not expose hostile bytes"
                        );
                    }
                }
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text = serde_json::to_string(lookup).expect("observed lookup must serialize");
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
    for hostile in all_rejected_status_samples() {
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
            Ok(CollisionRecoveryLookup::Observed(observation)) => {
                let status = observation.status();
                assert!(
                    status != hostile.as_str(),
                    "hostile status must not be echoed verbatim"
                );
                assert_safe_status_pattern(status);
                assert!(
                    !status.contains(hostile.as_str()),
                    "sanitized status must not expose hostile bytes"
                );
                let lookup = outcome.as_ref().expect("observed outcome present");
                let debug = format!("{lookup:?}");
                assert_debug_hides_hostile(&debug, &hostile);
                assert_debug_local_contract_invariants(&debug, "Observed");
                let text = serde_json::to_string(lookup).expect("observed lookup must serialize");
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

// SEMANTIC CHANGE (explicit): arbitrary filenames can be secret-like, so an
// extensionless token, a dotted string, a dotfile, spaces, or Unicode cannot be
// rejected or allowlisted as "not a secret". These structurally valid names
// are returned verbatim as sensitive user content on an explicit lookup. Debug
// and errors must still never reveal them; serialization intentionally reveals
// them (documented contract for future renderers).
#[tokio::test]
async fn collision_recovery_sensitive_valid_basenames_are_returned_but_never_debugged() {
    for name in sensitive_valid_basename_samples() {
        for field in 0..3 {
            let body = match field {
                0 => success_body_with_overrides(None, Some(name.clone()), None, None),
                1 => success_body_with_overrides(None, None, Some(name.clone()), None),
                _ => success_body_with_overrides(None, None, None, Some(name.clone())),
            };
            let server = ScriptedServer::spawn(vec![
                ("200 OK", LIST_BODY.to_string()),
                ("200 OK", body),
            ]);
            let base = server.base_url();
            let outcome = timed_connect_and_lookup(&base).await;
            let captured = server.finish();
            assert_authenticated_recovery_request(&captured);
            let lookup = match outcome {
                Ok(lookup) => lookup,
                Err(error) => {
                    assert_sanitized_error(&error);
                    panic!("structurally valid basename must not be rejected");
                }
            };
            let CollisionRecoveryLookup::Observed(observation) = &lookup else {
                panic!("expected CollisionRecoveryLookup::Observed");
            };
            assert!(observation.status() == RECOVERY_STATUS);
            assert_safe_status_pattern(observation.status());
            assert!(!observation.ownership_verified());
            assert_structurally_valid_basename(&name);

            let (returned, other_ok) = match field {
                0 => (
                    observation.destination_name(),
                    observation.working_name().is_none()
                        && observation.candidate_name() == Some(CANDIDATE_NAME),
                ),
                1 => (
                    observation.working_name(),
                    observation.destination_name() == Some(DESTINATION_NAME)
                        && observation.candidate_name() == Some(CANDIDATE_NAME),
                ),
                _ => (
                    observation.candidate_name(),
                    observation.destination_name() == Some(DESTINATION_NAME)
                        && observation.working_name().is_none(),
                ),
            };
            assert!(
                returned == Some(name.as_str()),
                "sensitive but structurally valid basename must be returned verbatim (value withheld)"
            );
            assert!(other_ok, "unmodified fixture names must be preserved");

            let debug = format!("{lookup:?}");
            assert_debug_hides_hostile(&debug, &name);
            assert_debug_local_contract_invariants(&debug, "Observed");
            assert!(
                !debug.contains(name.as_str()),
                "Debug must never expose recovery basenames (value withheld)"
            );
            let serialized_text =
                serde_json::to_string(&lookup).expect("observed lookup must serialize");
            let expected_leaves: Vec<&str> = match field {
                0 => vec![RECOVERY_STATUS, name.as_str(), CANDIDATE_NAME],
                1 => vec![
                    RECOVERY_STATUS,
                    DESTINATION_NAME,
                    name.as_str(),
                    CANDIDATE_NAME,
                ],
                _ => vec![RECOVERY_STATUS, DESTINATION_NAME, name.as_str()],
            };
            assert_serialized_exact_sensitive_leaves(&serialized_text, &expected_leaves);
        }
    }
}

#[tokio::test]
async fn collision_recovery_rejects_dot_and_dotdot_names() {
    for hostile in [".", ".."] {
        for field in 0..3 {
            let body = match field {
                0 => success_body_with_overrides(None, Some(hostile.to_string()), None, None),
                1 => success_body_with_overrides(None, None, Some(hostile.to_string()), None),
                _ => success_body_with_overrides(None, None, None, Some(hostile.to_string())),
            };
            let server = ScriptedServer::spawn(vec![
                ("200 OK", LIST_BODY.to_string()),
                ("200 OK", body),
            ]);
            let base = server.base_url();
            let outcome = timed_connect_and_lookup(&base).await;
            let captured = server.finish();
            assert_authenticated_recovery_request(&captured);
            let lookup = match outcome {
                Ok(lookup) => lookup,
                Err(error) => {
                    assert_sanitized_error(&error);
                    panic!("dot/dotdot must be stripped, not turned into an error");
                }
            };
            let CollisionRecoveryLookup::Observed(observation) = &lookup else {
                panic!("expected CollisionRecoveryLookup::Observed");
            };
            let returned = match field {
                0 => observation.destination_name(),
                1 => observation.working_name(),
                _ => observation.candidate_name(),
            };
            assert!(
                returned.is_none(),
                "dot/dotdot basename must be stripped (value withheld)"
            );
            let debug = format!("{lookup:?}");
            assert_debug_local_contract_invariants(&debug, "Observed");
            let serialized_text =
                serde_json::to_string(&lookup).expect("observed lookup must serialize");
            assert_serialized_local_contract_invariants(&serialized_text);
        }
    }
}

#[tokio::test]
async fn collision_recovery_streaming_oversized_unknown_length_is_rejected() {
    let server = ScriptedServer::spawn_scripted(vec![
        ScriptedResponse::Json("200 OK", LIST_BODY.to_string()),
        ScriptedResponse::ChunkedOversized("200 OK", MAX_RECOVERY_BODY_BYTES + 1),
    ]);
    let base = server.base_url();
    let outcome = timed_connect_and_lookup(&base).await;
    let captured = server.finish();
    assert_authenticated_recovery_request(&captured);
    let error = outcome.expect_err("streaming oversized recovery body must be rejected");
    assert!(matches!(error, ConnectError::BodyTooLarge), "got {:?}", error);
    assert_sanitized_error(&error);
}

#[tokio::test]
async fn collision_recovery_stalled_response_times_out_without_leak() {
    let server = ScriptedServer::spawn_scripted(vec![
        ScriptedResponse::Json("200 OK", LIST_BODY.to_string()),
        ScriptedResponse::StallAfterHeaders("200 OK"),
    ]);
    let base = server.base_url();
    // The pinned non-streaming client has a 10s whole-request timeout; allow a
    // slightly larger outer bound so the sanitized Timeout error can return.
    let outcome = timed_connect_and_lookup_with_timeout(&base, Duration::from_secs(15)).await;
    let captured = server.finish();
    assert_authenticated_recovery_request(&captured);
    let error = outcome.expect_err("stalled recovery response must time out");
    assert!(matches!(error, ConnectError::Timeout), "got {:?}", error);
    assert_sanitized_error(&error);
}
