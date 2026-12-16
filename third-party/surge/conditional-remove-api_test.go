package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/orchestrator"
	"github.com/SurgeDM/Surge/internal/scheduler"
	"github.com/SurgeDM/Surge/internal/service"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/testutil"
	"github.com/SurgeDM/Surge/internal/types"
)

// Conditional completed-record removal capability contract (test-only first
// milestone against the pinned Surge v0.13.1 daemon):
//
//   - GET /capabilities advertises features["conditional_record_removal"]=true.
//   - GET /delete/conditional/snapshot returns schema_version=1 and one
//     daemon-generated opaque per-incarnation token per current record:
//     {"schema_version":1,"records":[{"id":"...","token":"..."}]}.
//   - POST /delete/conditional accepts exactly the request fields id and token;
//     unknown fields and duplicate JSON fields are rejected. IDs are 1..256
//     bytes without ASCII controls; tokens are 64 lowercase hex characters.
//     Invalid requests are rejected with 400 and one fixed generic error body
//     (byte-identical across validation failures) that does not echo the
//     request id, token, or bearer token.
//   - Only a matching, completed, settled record is removed, synchronously,
//     while respecting the shared/reentrant per-ID change counter used by
//     store.BeginDownloadChange. That counter is shared, not an exclusive
//     mutex: multiple holders can coexist and it only blocks category-move
//     start checks (and cooperating mutations). The completed final file and
//     every other file are untouched; /purge is never involved.
//   - Application outcomes are JSON {"status":...}:
//     "acknowledged" (200), "stale" (409), "busy" (409), "unsupported" (409).
//     Missing/replaced incarnations are stale; an unsettled completed record or
//     a held shared per-ID gate is busy; every non-completed status fails
//     closed as unsupported.
//   - Existing id-only /delete (and its asynchronous EventRemoved behavior)
//     remains available for old GUI controls.
//
// On the fb1aa53 baseline the new routes are intentionally not wired, so the
// first snapshot contract test fails with 404. That is the initial RED for a
// missing implementation, not a demonstrated bug in the existing /list,
// /delete, or /purge behavior.
//
// Test-only draft limitations (no production or API changes here):
//   - There is no deterministic test barrier for a real in-flight completion
//     or removal, for a real running post-download hook or pending category
//     move, or between conditional token validation and deletion. Tests seed
//     store state or inject transient hook state directly, and the sequential
//     ID-replacement test only rotates tokens across incarnations. Passing
//     tests therefore do not prove race safety, atomicity, or that an
//     asynchronous EventRemoved worker has fully settled. Legacy /delete
//     compatibility stops at best-effort row disappearance and does not
//     immediately reuse the same ID, because master-row disappearance occurs
//     before the rest of the EventRemoved case finishes.
//   - The fixture mutates process-global store and cmd globals, so full
//     per-test isolation is unavailable in this package without production
//     seams. The build scripts run each required conditional test in its own
//     go test OS process for this reason: a leaked goroutine/background worker
//     terminates when that child process exits and cannot observe a following
//     test reconfiguring the store. Temporary files for the test stay inside
//     the disposable per-run staging directory (TMPDIR plus the fixture's
//     t.TempDir/env roots), not in host-local state. Cleanup restores prior
//     shared state only after confirmed shutdown; if shutdown times out it
//     does not close the store while a worker may still be active and does not
//     restore previous globals, reporting an isolation blocker instead. Do not
//     rely on this cleanup for in-process isolation between conditional tests.
//   - The loopback HTTP fixture uses testutil.NewHTTPServerT, which can skip
//     when a tcp4 listener cannot bind. The build scripts therefore run exact
//     anchored per-test processes and require an explicit top-level PASS for
//     every required conditional test, rejecting SKIP and no-match runs.
const (
	surguiConditionalAuthToken       = "surgui-conditional-remove-auth-token-0123456789abcdef"
	surguiConditionalFeature         = "conditional_record_removal"
	surguiConditionalSnapshotPath    = "/delete/conditional/snapshot"
	surguiConditionalRemovePath      = "/delete/conditional"
	surguiConditionalTokenLength     = 64
	surguiConditionalMaxIDLength     = 256
	surguiConditionalResponseLimit   = 1 << 20
	surguiConditionalRequestTimeout  = 5 * time.Second
	surguiConditionalBarrierTimeout  = 15 * time.Second
	surguiConditionalCleanupTimeout  = 10 * time.Second
	surguiConditionalStablePollDelay = 10 * time.Millisecond

	surguiConditionalDiagnosticSavedSystemRootEnv = "SURGUI_CONDITIONAL_TEST_SYSTEM_ROOT"
	surguiConditionalDiagnosticModeEnv           = "SURGUI_CONDITIONAL_TEST_SYSTEM_ROOT_MODE"
	surguiConditionalDiagnosticModeControl       = "control"
	surguiConditionalDiagnosticModeRestore       = "restore"
	surguiConditionalDiagnosticErrnoUnknown      = "unknown"
)

var surguiConditionalTokenPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

type surguiConditionalSnapshotResponse struct {
	SchemaVersion int `json:"schema_version"`
	Records       []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"records"`
}

type surguiConditionalRemoveResponse struct {
	Status string `json:"status"`
}

type surguiConditionalShutdownResult struct {
	completed  bool
	panicValue interface{}
}

type surguiConditionalFixture struct {
	t           *testing.T
	root        string
	downloadDir string
	server      *httptest.Server
	client      *http.Client
	pool        *scheduler.Scheduler
	lifecycle   *orchestrator.LifecycleManager
	service     *service.LocalDownloadService
	eventBus    *orchestrator.EventBus

	workerCleanup func()
	cleanupOnce   sync.Once

	hookMu  sync.Mutex
	hookIDs []string

	previousStateDir  string
	previousSettings  *config.Settings
	previousPool      *scheduler.Scheduler
	previousProgress  chan types.DownloadEvent
	previousService   service.DownloadService
	previousLifecycle *orchestrator.LifecycleManager
	previousCleanup   func()
}

func TestSurguiConditionalRemoveSnapshotContractAndAuth(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	completedID := "surgui-cond-snapshot-completed"
	completedPayload := []byte("snapshot completed payload bytes")
	fixture.seedCompleted(t, completedID, "snapshot-completed.bin", completedPayload)

	pausedID := "surgui-cond-snapshot-paused"
	pausedWorking := []byte("snapshot working payload bytes")
	fixture.seedRecord(t, pausedID, "paused", "snapshot-paused.bin", nil, pausedWorking, nil)

	code, _, raw := fixture.request(t, http.MethodGet, surguiConditionalSnapshotPath, nil, "")
	if code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated GET %s returned %d, want 401", surguiConditionalSnapshotPath, code)
	}
	assertSurguiConditionalNoEcho(t, "unauthenticated snapshot", raw, surguiConditionalAuthToken, completedID)

	code, _, raw = fixture.request(t, http.MethodGet, surguiConditionalSnapshotPath, nil, "wrong-"+surguiConditionalAuthToken)
	if code != http.StatusUnauthorized {
		t.Fatalf("wrong-token GET %s returned %d, want 401", surguiConditionalSnapshotPath, code)
	}
	assertSurguiConditionalNoEcho(t, "wrong-token snapshot", raw, surguiConditionalAuthToken, completedID)

	code, _, raw = fixture.request(t, http.MethodGet, surguiConditionalSnapshotPath, nil, surguiConditionalAuthToken)
	if code == http.StatusNotFound {
		t.Fatalf("authenticated GET %s returned 404: the documented conditional-remove capability route is not implemented on this baseline (initial RED for missing implementation, not a /list or /delete product regression)", surguiConditionalSnapshotPath)
	}
	if code != http.StatusOK {
		t.Fatalf("authenticated GET %s returned %d, want 200", surguiConditionalSnapshotPath, code)
	}
	snapshot := decodeSurguiConditionalSnapshot(t, raw)
	if snapshot.SchemaVersion != 1 {
		t.Fatalf("snapshot schema_version = %d, want 1", snapshot.SchemaVersion)
	}
	tokens := map[string]string{}
	for _, record := range snapshot.Records {
		if record.ID == "" {
			t.Fatal("snapshot returned an empty record id")
		}
		if !surguiConditionalTokenPattern.MatchString(record.Token) {
			t.Fatalf("snapshot token for %q is not a %d-character lowercase hex token", record.ID, surguiConditionalTokenLength)
		}
		if _, duplicate := tokens[record.ID]; duplicate {
			t.Fatalf("snapshot returned duplicate record id %q", record.ID)
		}
		tokens[record.ID] = record.Token
	}
	if len(tokens) != 2 {
		t.Fatalf("snapshot returned %d records, want 2", len(tokens))
	}
	if tokens[completedID] == "" || tokens[pausedID] == "" {
		t.Fatalf("snapshot records = %v, want tokens for %q and %q", tokens, completedID, pausedID)
	}
	if tokens[completedID] == tokens[pausedID] {
		t.Fatal("distinct record incarnations received the same removal token")
	}
	assertSurguiConditionalNoEcho(t, "snapshot", raw, surguiConditionalAuthToken)

	second := fixture.snapshot(t)
	secondTokens := map[string]string{}
	for _, record := range second.Records {
		secondTokens[record.ID] = record.Token
	}
	if !reflect.DeepEqual(tokens, secondTokens) {
		t.Fatalf("per-incarnation tokens were not stable across snapshots: first=%v second=%v", tokens, secondTokens)
	}

	code, _, raw = fixture.request(t, http.MethodPost, surguiConditionalSnapshotPath, []byte(`{}`), surguiConditionalAuthToken)
	if code != http.StatusMethodNotAllowed {
		t.Fatalf("POST %s returned %d, want 405", surguiConditionalSnapshotPath, code)
	}
	assertSurguiConditionalNoEcho(t, "snapshot wrong method", raw, surguiConditionalAuthToken)

	code, _, raw = fixture.request(t, http.MethodPost, surguiConditionalRemovePath, nil, "")
	if code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST %s returned %d, want 401", surguiConditionalRemovePath, code)
	}
	assertSurguiConditionalNoEcho(t, "unauthenticated remove", raw, surguiConditionalAuthToken)

	fixture.assertRecordAndFiles(t, completedID, completedPayload, nil)
	fixture.assertRecordAndFiles(t, pausedID, nil, pausedWorking)
}

func TestSurguiConditionalRemoveCapabilityAdvertised(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	code, _, raw := fixture.request(t, http.MethodGet, "/capabilities", nil, surguiConditionalAuthToken)
	if code != http.StatusOK {
		t.Fatalf("GET /capabilities returned %d, want 200", code)
	}
	var capabilities struct {
		SchemaVersion int             `json:"schema_version"`
		Features      map[string]bool `json:"features"`
	}
	if err := json.Unmarshal(raw, &capabilities); err != nil {
		t.Fatalf("decode /capabilities: %v", err)
	}
	if capabilities.SchemaVersion != 1 {
		t.Fatalf("/capabilities schema_version = %d, want 1", capabilities.SchemaVersion)
	}
	if !capabilities.Features[surguiConditionalFeature] {
		t.Fatalf("/capabilities lacks features[%q]=true on this baseline (missing implementation); features=%v", surguiConditionalFeature, capabilities.Features)
	}
}

func TestSurguiConditionalRemoveAcknowledgedRecordOnly(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	const id = "surgui-cond-acknowledged"
	payload := []byte("finished bytes that conditional record removal must preserve exactly")
	path := fixture.seedCompleted(t, id, "acknowledged.bin", payload)
	token := fixture.snapshotToken(t, id)

	code, raw := fixture.postRemove(t, id, token)
	assertSurguiConditionalOutcome(t, "acknowledged remove", code, raw, http.StatusOK, "acknowledged")
	assertSurguiConditionalNoEcho(t, "acknowledged remove", raw, token, surguiConditionalAuthToken)

	record, err := store.GetDownload(id)
	if err != nil {
		t.Fatalf("read record after acknowledged remove: %v", err)
	}
	if record != nil {
		t.Fatalf("acknowledged conditional remove left record %q on disk: %#v", id, record)
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after acknowledged remove: %v", err)
	}
	for _, entry := range master.Downloads {
		if entry.ID == id {
			t.Fatalf("acknowledged conditional remove left master row %q", id)
		}
	}
	assertSurguiConditionalFileBytes(t, path, payload)
	assertSurguiConditionalDirectoryEntries(t, fixture.downloadDir, "acknowledged.bin")

	code, raw = fixture.postRemove(t, id, token)
	assertSurguiConditionalOutcome(t, "replayed remove", code, raw, http.StatusConflict, "stale")
	assertSurguiConditionalNoEcho(t, "replayed remove", raw, token, surguiConditionalAuthToken)
	assertSurguiConditionalFileBytes(t, path, payload)
}

func TestSurguiConditionalRemoveStaleTokenAfterIDReplacement(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	const id = "surgui-cond-reused-id"
	oldPayload := []byte("old incarnation finished bytes stay unchanged")
	oldPath := fixture.seedCompleted(t, id, "old-incarnation.bin", oldPayload)

	// This is sequential replacement only: it shows that a token is bound to
	// an incarnation and rotates when the ID is reused. It does not exercise a
	// concurrent token-check/delete race or a real in-flight completion/removal,
	// because no deterministic lifecycle barrier exists at those boundaries.

	// Fixture sequencing step 1: bind the stale selection token to the
	// authoritative snapshot before removing that exact incarnation.
	oldToken := fixture.snapshotToken(t, id)
	code, raw := fixture.postRemove(t, id, oldToken)
	assertSurguiConditionalOutcome(t, "remove old incarnation", code, raw, http.StatusOK, "acknowledged")
	waitSurguiConditional(t, "old incarnation removal committed before ID replacement", func() bool {
		record, err := store.GetDownload(id)
		return err == nil && record == nil
	})
	assertSurguiConditionalFileBytes(t, oldPath, oldPayload)

	// Reuse the same ID through the real daemon download route, producing real
	// on-disk state and bytes for the replacement incarnation.
	newPayload := []byte("new incarnation finished bytes must survive a stale token")
	newFilename := "new-incarnation.bin"
	origin := newSurguiConditionalOrigin(t, newFilename, newPayload)
	newPath := fixture.addCompletedViaHTTP(t, id, origin.URL+"/replacement", newFilename, newPayload)

	// Fixture sequencing step 2: capture the replacement token from the
	// authoritative snapshot while the replacement record is present and
	// completed.
	newToken := fixture.snapshotToken(t, id)
	if newToken == oldToken {
		t.Fatal("reused ID received the previous incarnation's token; token must be per-incarnation")
	}
	replacementBefore, err := store.GetDownload(id)
	if err != nil || replacementBefore == nil {
		t.Fatalf("replacement record %q missing before stale-token check: record=%#v err=%v", id, replacementBefore, err)
	}

	code, raw = fixture.postRemove(t, id, oldToken)
	assertSurguiConditionalOutcome(t, "stale token against replacement", code, raw, http.StatusConflict, "stale")
	assertSurguiConditionalNoEcho(t, "stale token against replacement", raw, oldToken, newToken, surguiConditionalAuthToken)

	replacementAfter, err := store.GetDownload(id)
	if err != nil || replacementAfter == nil {
		t.Fatalf("stale token removed replacement record %q: record=%#v err=%v", id, replacementAfter, err)
	}
	if !reflect.DeepEqual(*replacementBefore, *replacementAfter) {
		t.Fatalf("stale token changed replacement record:\n before=%#v\n after=%#v", *replacementBefore, *replacementAfter)
	}
	assertSurguiConditionalFileBytes(t, oldPath, oldPayload)
	assertSurguiConditionalFileBytes(t, newPath, newPayload)

	code, raw = fixture.postRemove(t, id, newToken)
	assertSurguiConditionalOutcome(t, "current token against replacement", code, raw, http.StatusOK, "acknowledged")
	replacementGone, err := store.GetDownload(id)
	if err != nil || replacementGone != nil {
		t.Fatalf("current token did not remove replacement record %q: record=%#v err=%v", id, replacementGone, err)
	}
	assertSurguiConditionalFileBytes(t, oldPath, oldPayload)
	assertSurguiConditionalFileBytes(t, newPath, newPayload)
}

func TestSurguiConditionalRemoveUnsupportedStatusesFailClosed(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	statuses := []string{"queued", "downloading", "paused", "pausing", "resuming", "verifying", "error", "failed", "future_unknown_status"}
	type seededStatus struct {
		id           string
		record       types.DownloadRecord
		finalPath    string
		workingPath  string
		finalBytes   []byte
		workingBytes []byte
	}
	seeded := make([]seededStatus, 0, len(statuses))
	for index, status := range statuses {
		id := fmt.Sprintf("surgui-cond-unsupported-%d-%s", index, status)
		filename := fmt.Sprintf("unsupported-%d.bin", index)
		finalBytes := []byte("non-removable target bytes for " + status)
		workingBytes := []byte("non-removable working bytes for " + status)
		finalPath := fixture.seedRecord(t, id, status, filename, finalBytes, workingBytes, nil)
		record, err := store.GetDownload(id)
		if err != nil || record == nil {
			t.Fatalf("fixture: status %q record %q missing: record=%#v err=%v", status, id, record, err)
		}
		seeded = append(seeded, seededStatus{
			id:           id,
			record:       *record,
			finalPath:    finalPath,
			workingPath:  finalPath + types.IncompleteSuffix,
			finalBytes:   finalBytes,
			workingBytes: workingBytes,
		})
	}
	tokens := fixture.snapshotTokens(t)
	for _, item := range seeded {
		token := tokens[item.id]
		if token == "" {
			t.Fatalf("snapshot lacks token for unsupported-status record %q", item.id)
		}
		code, raw := fixture.postRemove(t, item.id, token)
		assertSurguiConditionalOutcome(t, "unsupported status "+item.record.Status, code, raw, http.StatusConflict, "unsupported")
		assertSurguiConditionalNoEcho(t, "unsupported status "+item.record.Status, raw, token, surguiConditionalAuthToken)
		assertSurguiConditionalRecordUnchanged(t, item.record)
		assertSurguiConditionalFileBytes(t, item.finalPath, item.finalBytes)
		assertSurguiConditionalFileBytes(t, item.workingPath, item.workingBytes)
	}
}

func TestSurguiConditionalRemoveBusyCompletedFailsClosed(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)

	processingID := "surgui-cond-busy-processing"
	processingPayload := []byte("processing completed bytes stay unchanged")
	processingPath := fixture.seedCompleted(t, processingID, "busy-processing.bin", processingPayload)
	// Direct transient state injection, not a real running hook. There is no
	// deterministic lifecycle barrier to pause a real post-download hook at
	// the point conditional removal inspects pending hook state.
	store.SetHookState(processingID, store.HookState{Running: true})
	fixture.trackHookState(processingID)
	processingRecord, err := store.GetDownload(processingID)
	if err != nil || processingRecord == nil {
		t.Fatalf("fixture: processing record missing: record=%#v err=%v", processingRecord, err)
	}
	processingToken := fixture.snapshotToken(t, processingID)
	code, raw := fixture.postRemove(t, processingID, processingToken)
	assertSurguiConditionalOutcome(t, "busy processing", code, raw, http.StatusConflict, "busy")
	assertSurguiConditionalNoEcho(t, "busy processing", raw, processingToken, surguiConditionalAuthToken)
	assertSurguiConditionalRecordUnchanged(t, *processingRecord)
	assertSurguiConditionalFileBytes(t, processingPath, processingPayload)
	store.SetHookState(processingID, store.HookState{})

	moveID := "surgui-cond-busy-category-move"
	movePayload := []byte("pending category move completed bytes stay unchanged")
	// Seed a pending-move completed record through store APIs. ScheduleCategoryMove
	// rejects records already marked completed, and there is no deterministic
	// lifecycle barrier to hold a real pending category move at this point.
	movePath := fixture.seedRecord(t, moveID, "paused", "busy-move.bin", movePayload, nil, func(record *types.DownloadRecord) {
		record.CompletedAt = 1700000100
	})
	moveTarget := filepath.Join(fixture.root, "move-target")
	if err := os.MkdirAll(moveTarget, 0o755); err != nil {
		t.Fatalf("create category move target: %v", err)
	}
	if err := store.ScheduleCategoryMove(moveID, "Videos", moveTarget); err != nil {
		t.Fatalf("schedule category move: %v", err)
	}
	if err := store.UpdateStatus(moveID, "completed"); err != nil {
		t.Fatalf("mark pending-move record completed: %v", err)
	}
	moveRecord, err := store.GetDownload(moveID)
	if err != nil || moveRecord == nil || moveRecord.Status != "completed" || moveRecord.PendingCategoryMove != moveTarget {
		t.Fatalf("fixture: pending move record = %#v err=%v, want completed pending move to %q", moveRecord, err, moveTarget)
	}
	moveToken := fixture.snapshotToken(t, moveID)
	code, raw = fixture.postRemove(t, moveID, moveToken)
	assertSurguiConditionalOutcome(t, "busy pending category move", code, raw, http.StatusConflict, "busy")
	assertSurguiConditionalNoEcho(t, "busy pending category move", raw, moveToken, surguiConditionalAuthToken)
	assertSurguiConditionalRecordUnchanged(t, *moveRecord)
	assertSurguiConditionalFileBytes(t, movePath, movePayload)

	gateID := "surgui-cond-busy-shared-gate"
	gatePayload := []byte("shared gate completed bytes stay unchanged")
	gatePath := fixture.seedCompleted(t, gateID, "busy-gate.bin", gatePayload)
	gateRecord, err := store.GetDownload(gateID)
	if err != nil || gateRecord == nil {
		t.Fatalf("fixture: shared-gate record missing: record=%#v err=%v", gateRecord, err)
	}
	gateToken := fixture.snapshotToken(t, gateID)
	// BeginDownloadChange is a shared/reentrant per-ID change counter, not an
	// exclusive mutex: multiple holders can coexist. Holding one reference only
	// makes cooperating removal observe a nonzero change count; this checks the
	// busy contract and release retry, not mutual exclusion.
	finish, err := store.BeginDownloadChange(gateID)
	if err != nil {
		t.Fatalf("hold shared per-ID change counter: %v", err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			finish()
		}
	}
	defer release()
	code, raw = fixture.postRemove(t, gateID, gateToken)
	assertSurguiConditionalOutcome(t, "busy shared per-ID gate", code, raw, http.StatusConflict, "busy")
	assertSurguiConditionalNoEcho(t, "busy shared per-ID gate", raw, gateToken, surguiConditionalAuthToken)
	assertSurguiConditionalRecordUnchanged(t, *gateRecord)
	assertSurguiConditionalFileBytes(t, gatePath, gatePayload)
	release()

	code, raw = fixture.postRemove(t, gateID, gateToken)
	assertSurguiConditionalOutcome(t, "shared gate released retry", code, raw, http.StatusOK, "acknowledged")
	gone, err := store.GetDownload(gateID)
	if err != nil || gone != nil {
		t.Fatalf("released shared gate retry left record %q: record=%#v err=%v", gateID, gone, err)
	}
	assertSurguiConditionalFileBytes(t, gatePath, gatePayload)
}

func TestSurguiConditionalRemoveValidationLengthsAndRedaction(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	const id = "surgui-cond-validation"
	payload := []byte("validation completed bytes remain until a valid request")
	path := fixture.seedCompleted(t, id, "validation.bin", payload)
	record, err := store.GetDownload(id)
	if err != nil || record == nil {
		t.Fatalf("fixture: validation record missing: record=%#v err=%v", record, err)
	}
	token := fixture.snapshotToken(t, id)
	const secret = "surgui-synthetic-conditional-secret-not-a-real-credential"

	cases := []struct {
		name string
		body string
	}{
		{name: "empty body", body: ""},
		{name: "not json", body: secret},
		{name: "array", body: `[]`},
		{name: "null", body: `null`},
		{name: "missing id", body: `{"token":"` + token + `"}`},
		{name: "empty id", body: `{"id":"","token":"` + token + `"}`},
		{name: "id too long", body: `{"id":"` + strings.Repeat("i", surguiConditionalMaxIDLength+1) + secret + `","token":"` + token + `"}`},
		{name: "id control character", body: `{"id":"` + secret + `\n","token":"` + token + `"}`},
		{name: "missing token", body: `{"id":"` + id + `"}`},
		{name: "empty token", body: `{"id":"` + id + `","token":""}`},
		{name: "short token", body: `{"id":"` + id + `","token":"` + strings.Repeat("a", surguiConditionalTokenLength-1) + `"}`},
		{name: "long token", body: `{"id":"` + id + `","token":"` + strings.Repeat("a", surguiConditionalTokenLength+1) + `"}`},
		{name: "oversize token", body: `{"id":"` + id + `","token":"` + secret + strings.Repeat("a", 4096) + `"}`},
		{name: "nonhex token", body: `{"id":"` + id + `","token":"` + strings.Repeat("g", surguiConditionalTokenLength) + `"}`},
		{name: "uppercase token", body: `{"id":"` + id + `","token":"` + strings.Repeat("A", surguiConditionalTokenLength) + `"}`},
		{name: "wrong id type", body: `{"id":123,"token":"` + token + `"}`},
		{name: "unknown field", body: `{"id":"` + id + `","token":"` + token + `","extra":"` + secret + `"}`},
		{name: "duplicate id field", body: `{"id":"` + id + `","id":"` + id + `","token":"` + token + `"}`},
		{name: "duplicate token field", body: `{"id":"` + id + `","token":"` + token + `","token":"` + token + `"}`},
		{name: "trailing data", body: `{"id":"` + id + `","token":"` + token + `"}` + secret},
	}
	var genericErrorBody []byte
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			code, _, raw := fixture.request(t, http.MethodPost, surguiConditionalRemovePath, []byte(testCase.body), surguiConditionalAuthToken)
			if code != http.StatusBadRequest {
				t.Fatalf("%s POST %s returned %d, want 400: %s", testCase.name, surguiConditionalRemovePath, code, raw)
			}
			if len(raw) == 0 || len(raw) > 1024 {
				t.Fatalf("%s error body length = %d, want non-empty bounded generic error", testCase.name, len(raw))
			}
			if genericErrorBody == nil {
				genericErrorBody = append([]byte(nil), raw...)
			} else if !bytes.Equal(raw, genericErrorBody) {
				t.Fatalf("%s error body = %q, want byte-identical generic error %q", testCase.name, raw, genericErrorBody)
			}
			assertSurguiConditionalNoEcho(t, testCase.name, raw, id, token, secret, surguiConditionalAuthToken)
		})
	}

	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		t.Run("wrong method "+method, func(t *testing.T) {
			code, _, raw := fixture.request(t, method, surguiConditionalRemovePath, nil, surguiConditionalAuthToken)
			if code != http.StatusMethodNotAllowed {
				t.Fatalf("%s %s returned %d, want 405", method, surguiConditionalRemovePath, code)
			}
			assertSurguiConditionalNoEcho(t, "wrong method "+method, raw, id, token, secret, surguiConditionalAuthToken)
		})
	}

	validBody, err := json.Marshal(map[string]string{"id": id, "token": token})
	if err != nil {
		t.Fatalf("marshal valid conditional remove request: %v", err)
	}
	code, _, raw := fixture.request(t, http.MethodPost, surguiConditionalRemovePath, validBody, "")
	if code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST %s returned %d, want 401", surguiConditionalRemovePath, code)
	}
	assertSurguiConditionalNoEcho(t, "unauthenticated validation", raw, id, token, secret, surguiConditionalAuthToken)
	code, _, raw = fixture.request(t, http.MethodPost, surguiConditionalRemovePath, validBody, "wrong-"+secret)
	if code != http.StatusUnauthorized {
		t.Fatalf("wrong-token POST %s returned %d, want 401", surguiConditionalRemovePath, code)
	}
	assertSurguiConditionalNoEcho(t, "wrong-token validation", raw, id, token, secret, surguiConditionalAuthToken)

	assertSurguiConditionalRecordUnchanged(t, *record)
	assertSurguiConditionalFileBytes(t, path, payload)

	code, raw = fixture.postRemove(t, id, token)
	assertSurguiConditionalOutcome(t, "valid request after rejected cases", code, raw, http.StatusOK, "acknowledged")
	gone, err := store.GetDownload(id)
	if err != nil || gone != nil {
		t.Fatalf("valid request left record %q: record=%#v err=%v", id, gone, err)
	}
	assertSurguiConditionalFileBytes(t, path, payload)
}

func TestSurguiConditionalRemoveExistingDeleteRemains(t *testing.T) {
	fixture := newSurguiConditionalFixture(t)
	const id = "surgui-cond-existing-delete"
	oldPayload := []byte("old delete keeps completed target bytes")
	oldPath := fixture.seedCompleted(t, id, "existing-delete.bin", oldPayload)
	record, err := store.GetDownload(id)
	if err != nil || record == nil {
		t.Fatalf("fixture: existing-delete record %q missing: record=%#v err=%v", id, record, err)
	}

	code, _, raw := fixture.request(t, http.MethodPost, "/delete?id="+url.QueryEscape(id), nil, surguiConditionalAuthToken)
	if code != http.StatusOK {
		t.Fatalf("existing POST /delete returned %d, want 200", code)
	}
	var deleted struct {
		Status string `json:"status"`
		ID     string `json:"id"`
	}
	if err := json.Unmarshal(raw, &deleted); err != nil || deleted.Status != "deleted" || deleted.ID != id {
		t.Fatalf("existing POST /delete response = %q err=%v, want status=deleted id=%q", raw, err, id)
	}

	// Existing /delete is asynchronous: its 200 response only acknowledges that
	// LifecycleManager.Cancel published EventRemoved; it does not prove the event
	// worker applied removal. Polling until the record/master row disappears is
	// a best-effort store observation only: master-row disappearance does not
	// prove EventRemoved settled (DeleteState removes the row before the rest of
	// the event case finishes, and later queued events may still race). No
	// deterministic lifecycle barrier exists here without production seams, so
	// this compatibility case stops at row disappearance and deliberately does
	// not immediately reuse the same ID (which could race an unfinished
	// EventRemoved worker).
	waitSurguiConditional(t, "legacy delete store row disappeared (best-effort observation, not EventRemoved settlement proof)", func() bool {
		record, err := store.GetDownload(id)
		if err != nil || record != nil {
			return false
		}
		master, masterErr := store.LoadMasterList()
		if masterErr != nil {
			return false
		}
		for _, entry := range master.Downloads {
			if entry.ID == id {
				return false
			}
		}
		return true
	})
	assertSurguiConditionalFileBytes(t, oldPath, oldPayload)
}

func surguiConditionalDiagnosticErrno(err error) string {
	if err == nil {
		return surguiConditionalDiagnosticErrnoUnknown
	}
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return surguiConditionalDiagnosticErrnoUnknown
	}
	value := uint64(errno)
	if value > 65535 {
		return surguiConditionalDiagnosticErrnoUnknown
	}
	return strconv.FormatUint(value, 10)
}

func surguiConditionalDiagnosticNormalizeWinPath(path string) string {
	trimmed := strings.TrimSpace(path)
	trimmed = strings.ReplaceAll(trimmed, "/", "\\")
	for len(trimmed) > 1 && strings.HasSuffix(trimmed, "\\") {
		if len(trimmed) == 3 && trimmed[1] == ':' {
			break
		}
		trimmed = strings.TrimSuffix(trimmed, "\\")
	}
	return strings.ToUpper(trimmed)
}

// TestSurguiConditionalRemoveSystemRootDiagnostic is a test-only Windows CI
// diagnostic, run in its own OS process for each allowlisted mode. "control"
// keeps TestMain's temporary SystemRoot in place after verifying the control
// precondition (current SystemRoot nonempty and normalized-different from the
// preserved genuine root); "restore" restores the real SystemRoot from the
// dedicated saved-root env var supplied by the build script and verifies the
// restored value after setting. Both modes use the same tcp4 loopback
// listener call in separate OS processes with per-process environment; no
// claim is made that other environment directories are literally identical
// across processes. The test logs only fixed synthetic tokens plus a bounded
// numeric errno, never raw env values or paths, and closes the listener on
// success. It does not change the conditional fixture or its strict skip
// gates. Other named mandatory tests are unaffected: they run under separate
// exact -run filters and never depend on this diagnostic mode.
func TestSurguiConditionalRemoveSystemRootDiagnostic(t *testing.T) {
	if runtime.GOOS != "windows" {
		fmt.Printf("CI_DIAG:conditional_sysroot diagnostic=skipped reason=non_windows\n")
		t.Skip()
		return
	}
	mode := os.Getenv(surguiConditionalDiagnosticModeEnv)
	if mode == "" {
		fmt.Printf("CI_DIAG:conditional_sysroot diagnostic=skipped reason=optin\n")
		t.Skip()
		return
	}
	switch mode {
	case surguiConditionalDiagnosticModeControl:
		currentSystemRoot := os.Getenv("SystemRoot")
		savedSystemRoot := os.Getenv(surguiConditionalDiagnosticSavedSystemRootEnv)
		if currentSystemRoot == "" || savedSystemRoot == "" || surguiConditionalDiagnosticNormalizeWinPath(currentSystemRoot) == surguiConditionalDiagnosticNormalizeWinPath(savedSystemRoot) {
			fmt.Printf("CI_DIAG:conditional_sysroot condition=control listener=not_attempted reason=missing_precondition\n")
			t.Fail()
			return
		}
	case surguiConditionalDiagnosticModeRestore:
		savedSystemRoot := os.Getenv(surguiConditionalDiagnosticSavedSystemRootEnv)
		if savedSystemRoot == "" {
			fmt.Printf("CI_DIAG:conditional_sysroot condition=restore listener=not_attempted reason=missing_saved_root\n")
			t.Fail()
			return
		}
		t.Setenv("SystemRoot", savedSystemRoot)
		restoredSystemRoot := os.Getenv("SystemRoot")
		if restoredSystemRoot == "" || surguiConditionalDiagnosticNormalizeWinPath(restoredSystemRoot) != surguiConditionalDiagnosticNormalizeWinPath(savedSystemRoot) {
			fmt.Printf("CI_DIAG:conditional_sysroot condition=restore listener=not_attempted reason=restore_mismatch\n")
			t.Fail()
			return
		}
	default:
		fmt.Printf("CI_DIAG:conditional_sysroot condition=invalid listener=not_attempted reason=invalid_mode\n")
		t.Fail()
		return
	}

	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		fmt.Printf("CI_DIAG:conditional_sysroot condition=%s listener=error errno=%s\n", mode, surguiConditionalDiagnosticErrno(err))
		t.Fail()
		return
	}
	if closeErr := listener.Close(); closeErr != nil {
		fmt.Printf("CI_DIAG:conditional_sysroot condition=%s listener=close_error errno=%s\n", mode, surguiConditionalDiagnosticErrno(closeErr))
		t.Fail()
		return
	}
	fmt.Printf("CI_DIAG:conditional_sysroot condition=%s listener=ok closed=ok\n", mode)
}

func restoreConditionalTestSystemRoot(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "windows" {
		return
	}
	savedSystemRoot := os.Getenv(surguiConditionalDiagnosticSavedSystemRootEnv)
	if savedSystemRoot == "" {
		t.Fatal("conditional API test requires saved system root")
	}
	t.Setenv("SystemRoot", savedSystemRoot)
}

func newSurguiConditionalFixture(t *testing.T) *surguiConditionalFixture {
	t.Helper()
	restoreConditionalTestSystemRoot(t)
	root := t.TempDir()
	downloadDir := filepath.Join(root, "downloads")
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		t.Fatalf("create conditional fixture download dir: %v", err)
	}
	for _, key := range []string{
		"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR",
		"HOME", "APPDATA", "LOCALAPPDATA", "USERPROFILE",
	} {
		t.Setenv(key, root)
	}
	if err := config.EnsureDirs(); err != nil {
		t.Fatalf("conditional fixture EnsureDirs: %v", err)
	}

	fixture := &surguiConditionalFixture{t: t, root: root, downloadDir: downloadDir}
	fixture.previousStateDir = store.StateDirectory()
	store.CloseDB()
	store.Configure(filepath.Join(config.GetStateDir(), "surge.db"))

	globalLifecycleMu.Lock()
	fixture.previousSettings = globalSettings
	fixture.previousPool = GlobalPool
	fixture.previousProgress = GlobalProgressCh
	fixture.previousService = GlobalService
	fixture.previousLifecycle = GlobalLifecycle
	fixture.previousCleanup = GlobalLifecycleCleanup
	globalLifecycleMu.Unlock()
	t.Cleanup(fixture.close)

	settings := config.DefaultSettings()
	settings.General.DefaultDownloadDir.Value = downloadDir
	settings.General.WarnOnDuplicate.Value = false
	settings.General.DownloadCompleteNotification.Value = false
	settings.Extension.ExtensionPrompt.Value = false
	settings.Categories.Categories = nil

	eventBus := orchestrator.NewEventBus()
	pool := scheduler.New(eventBus.InputCh, 1)
	getAll := func() []types.DownloadRecord { return pool.GetAll() }
	lifecycle := orchestrator.NewLifecycleManager(pool, eventBus, settings, buildActiveDownloadChecker(getAll))
	localService := service.NewLocalDownloadService(lifecycle)
	workerCleanup, err := startLifecycleEventWorker(localService, lifecycle)
	if err != nil {
		lifecycle.Shutdown()
		store.CloseDB()
		if fixture.previousStateDir != "" {
			store.Configure(filepath.Join(fixture.previousStateDir, "surge.db"))
		}
		globalLifecycleMu.Lock()
		globalSettings = fixture.previousSettings
		GlobalPool = fixture.previousPool
		GlobalProgressCh = fixture.previousProgress
		GlobalService = fixture.previousService
		GlobalLifecycle = fixture.previousLifecycle
		GlobalLifecycleCleanup = fixture.previousCleanup
		globalLifecycleMu.Unlock()
		t.Fatalf("start conditional fixture lifecycle worker: %v", err)
	}
	if workerCleanup == nil {
		lifecycle.Shutdown()
		store.CloseDB()
		if fixture.previousStateDir != "" {
			store.Configure(filepath.Join(fixture.previousStateDir, "surge.db"))
		}
		globalLifecycleMu.Lock()
		globalSettings = fixture.previousSettings
		GlobalPool = fixture.previousPool
		GlobalProgressCh = fixture.previousProgress
		GlobalService = fixture.previousService
		GlobalLifecycle = fixture.previousLifecycle
		GlobalLifecycleCleanup = fixture.previousCleanup
		globalLifecycleMu.Unlock()
		t.Fatal("start conditional fixture lifecycle worker returned nil cleanup")
	}

	fixture.pool = pool
	fixture.lifecycle = lifecycle
	fixture.service = localService
	fixture.eventBus = eventBus
	fixture.workerCleanup = workerCleanup
	globalLifecycleMu.Lock()
	globalSettings = settings
	GlobalPool = pool
	GlobalProgressCh = eventBus.InputCh
	GlobalService = localService
	GlobalLifecycle = lifecycle
	GlobalLifecycleCleanup = workerCleanup
	globalLifecycleMu.Unlock()

	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, downloadDir, localService)
	handler := corsMiddleware(authMiddleware(surguiConditionalAuthToken, limitAPIRequestBody(mux)))
	server := testutil.NewHTTPServerT(t, handler)
	client := server.Client()
	client.Timeout = surguiConditionalRequestTimeout
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	fixture.server = server
	fixture.client = client
	return fixture
}

func (f *surguiConditionalFixture) close() {
	f.cleanupOnce.Do(func() {
		if f.client != nil {
			f.client.CloseIdleConnections()
		}
		serverStopped := true
		if f.server != nil {
			serverStopped = closeSurguiConditionalServer(f.t, f.server)
		}
		f.hookMu.Lock()
		hookIDs := append([]string(nil), f.hookIDs...)
		f.hookMu.Unlock()
		for _, id := range hookIDs {
			store.SetHookState(id, store.HookState{})
		}
		workerStopped := true
		if f.workerCleanup != nil {
			workerStopped = surguiConditionalWithin(f.t, "conditional fixture lifecycle worker cleanup", f.workerCleanup)
		}
		serviceStopped := true
		if f.service != nil {
			serviceStopped = surguiConditionalWithin(f.t, "conditional fixture service shutdown", func() {
				_ = f.service.Shutdown()
			})
		}
		if !serverStopped || !workerStopped || !serviceStopped {
			// A timeout may leave a worker/server/service goroutine alive and
			// using the store. Do not close the store while a worker may still
			// be active, and never repoint the process-global store at the
			// previous backing path or restore previous cmd globals. Isolated
			// per-test build processes terminate all lingering goroutines when
			// the child process exits; in-process callers must treat this as a
			// hard isolation blocker, not pretend cleanup completed.
			f.t.Errorf("conditional fixture shutdown did not complete (serverStopped=%t workerStopped=%t serviceStopped=%t); shared store left open and previous globals not restored (isolation blocker; run each conditional test in an isolated child process)", serverStopped, workerStopped, serviceStopped)
			return
		}
		store.CloseDB()
		if f.previousStateDir != "" {
			store.Configure(filepath.Join(f.previousStateDir, "surge.db"))
		}
		globalLifecycleMu.Lock()
		globalSettings = f.previousSettings
		GlobalPool = f.previousPool
		GlobalProgressCh = f.previousProgress
		GlobalService = f.previousService
		GlobalLifecycle = f.previousLifecycle
		GlobalLifecycleCleanup = f.previousCleanup
		globalLifecycleMu.Unlock()
	})
}

func (f *surguiConditionalFixture) trackHookState(id string) {
	f.hookMu.Lock()
	f.hookIDs = append(f.hookIDs, id)
	f.hookMu.Unlock()
}

func (f *surguiConditionalFixture) request(t *testing.T, method, path string, body []byte, bearer string) (int, http.Header, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), surguiConditionalRequestTimeout)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, f.server.URL+path, reader)
	if err != nil {
		t.Fatalf("build conditional fixture request %s %s: %v", method, path, err)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		request.Header.Set("Authorization", "Bearer "+bearer)
	}
	response, err := f.client.Do(request)
	if err != nil {
		t.Fatalf("%s %s failed: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, surguiConditionalResponseLimit+1))
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, path, err)
	}
	if len(raw) > surguiConditionalResponseLimit {
		t.Fatalf("%s %s response exceeded %d bytes", method, path, surguiConditionalResponseLimit)
	}
	return response.StatusCode, response.Header.Clone(), raw
}

func (f *surguiConditionalFixture) postRemove(t *testing.T, id, token string) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]string{"id": id, "token": token})
	if err != nil {
		t.Fatalf("marshal conditional remove request: %v", err)
	}
	code, _, raw := f.request(t, http.MethodPost, surguiConditionalRemovePath, body, surguiConditionalAuthToken)
	return code, raw
}

func (f *surguiConditionalFixture) rawSnapshot(t *testing.T) (int, []byte) {
	t.Helper()
	code, _, raw := f.request(t, http.MethodGet, surguiConditionalSnapshotPath, nil, surguiConditionalAuthToken)
	return code, raw
}

func (f *surguiConditionalFixture) snapshot(t *testing.T) surguiConditionalSnapshotResponse {
	t.Helper()
	code, raw := f.rawSnapshot(t)
	if code != http.StatusOK {
		t.Fatalf("GET %s returned %d, want 200 (baseline 404 is missing implementation, not an existing route regression)", surguiConditionalSnapshotPath, code)
	}
	return decodeSurguiConditionalSnapshot(t, raw)
}

func (f *surguiConditionalFixture) snapshotTokens(t *testing.T) map[string]string {
	t.Helper()
	snapshot := f.snapshot(t)
	tokens := make(map[string]string, len(snapshot.Records))
	for _, record := range snapshot.Records {
		if !surguiConditionalTokenPattern.MatchString(record.Token) {
			t.Fatalf("snapshot token for %q is not a %d-character lowercase hex token", record.ID, surguiConditionalTokenLength)
		}
		if _, duplicate := tokens[record.ID]; duplicate {
			t.Fatalf("snapshot returned duplicate id %q", record.ID)
		}
		tokens[record.ID] = record.Token
	}
	return tokens
}

func (f *surguiConditionalFixture) snapshotToken(t *testing.T, id string) string {
	t.Helper()
	token := f.snapshotTokens(t)[id]
	if token == "" {
		t.Fatalf("authoritative snapshot lacks record %q", id)
	}
	return token
}

func (f *surguiConditionalFixture) seedCompleted(t *testing.T, id, filename string, payload []byte) string {
	t.Helper()
	return f.seedRecord(t, id, "completed", filename, payload, nil, nil)
}

func (f *surguiConditionalFixture) seedRecord(t *testing.T, id, status, filename string, finalBytes, workingBytes []byte, mutate func(*types.DownloadRecord)) string {
	t.Helper()
	destPath := filepath.Join(f.downloadDir, filename)
	if err := os.MkdirAll(filepath.Dir(destPath), 0o755); err != nil {
		t.Fatalf("create destination dir for %q: %v", id, err)
	}
	if finalBytes != nil {
		if err := os.WriteFile(destPath, finalBytes, 0o600); err != nil {
			t.Fatalf("write final bytes for %q: %v", id, err)
		}
	}
	if workingBytes != nil {
		if err := os.WriteFile(destPath+types.IncompleteSuffix, workingBytes, 0o600); err != nil {
			t.Fatalf("write working bytes for %q: %v", id, err)
		}
	}
	size := int64(len(finalBytes))
	if finalBytes == nil {
		size = int64(len(workingBytes))
	}
	rawURL := "https://example.invalid/conditional/" + url.PathEscape(id)
	record := types.DownloadRecord{
		ID:         id,
		URL:        rawURL,
		URLHash:    store.URLHash(rawURL),
		Filename:   filename,
		OutputPath: f.downloadDir,
		DestPath:   destPath,
		Status:     status,
		Downloaded: size,
		TotalSize:  size,
		CreatedAt:  1700000000,
	}
	if status == "completed" {
		record.CompletedAt = 1700000100
	}
	if mutate != nil {
		mutate(&record)
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed record %q status %q: %v", id, status, err)
	}
	return destPath
}

func (f *surguiConditionalFixture) addCompletedViaHTTP(t *testing.T, id, rawURL, filename string, payload []byte) string {
	t.Helper()
	requestBody, err := json.Marshal(map[string]interface{}{
		"url":                    rawURL,
		"path":                   f.downloadDir,
		"filename":               filename,
		"skip_approval":          true,
		"skip_duplicate_warning": true,
	})
	if err != nil {
		t.Fatalf("marshal conditional fixture download request: %v", err)
	}
	code, _, raw := f.request(t, http.MethodPost, "/download?id="+url.QueryEscape(id), requestBody, surguiConditionalAuthToken)
	if code != http.StatusOK {
		t.Fatalf("POST /download?id=%s returned %d, want 200", id, code)
	}
	var queued struct {
		Status string `json:"status"`
		ID     string `json:"id"`
	}
	if err := json.Unmarshal(raw, &queued); err != nil || queued.Status != "queued" || queued.ID != id {
		t.Fatalf("POST /download?id=%s response = %q err=%v, want queued id %q", id, raw, err, id)
	}

	expectedPath := filepath.Join(f.downloadDir, filename)
	deadline := time.Now().Add(surguiConditionalBarrierTimeout)
	var lastCode int
	var lastRaw []byte
	for {
		code, _, raw = f.request(t, http.MethodGet, "/download/result?id="+url.QueryEscape(id), nil, surguiConditionalAuthToken)
		lastCode, lastRaw = code, raw
		if code == http.StatusOK {
			var status struct {
				Status     string `json:"status"`
				DestPath   string `json:"dest_path"`
				Downloaded int64  `json:"downloaded"`
			}
			if err := json.Unmarshal(raw, &status); err == nil &&
				status.Status == "completed" &&
				filepath.Clean(status.DestPath) == filepath.Clean(expectedPath) &&
				status.Downloaded == int64(len(payload)) {
				break
			}
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for replacement download %q completion: last HTTP %d body length %d", id, lastCode, len(lastRaw))
		}
		time.Sleep(surguiConditionalStablePollDelay)
	}
	assertSurguiConditionalFileBytes(t, expectedPath, payload)
	return expectedPath
}

func (f *surguiConditionalFixture) assertRecordAndFiles(t *testing.T, id string, finalBytes, workingBytes []byte) {
	t.Helper()
	record, err := store.GetDownload(id)
	if err != nil || record == nil {
		t.Fatalf("fixture record %q missing: record=%#v err=%v", id, record, err)
	}
	if finalBytes != nil {
		assertSurguiConditionalFileBytes(t, record.DestPath, finalBytes)
	}
	if workingBytes != nil {
		assertSurguiConditionalFileBytes(t, record.DestPath+types.IncompleteSuffix, workingBytes)
	}
}

func decodeSurguiConditionalSnapshot(t *testing.T, raw []byte) surguiConditionalSnapshotResponse {
	t.Helper()
	var snapshot surguiConditionalSnapshotResponse
	if err := json.Unmarshal(raw, &snapshot); err != nil {
		t.Fatalf("decode conditional snapshot: %v", err)
	}
	return snapshot
}

func assertSurguiConditionalOutcome(t *testing.T, stage string, code int, raw []byte, wantCode int, wantStatus string) {
	t.Helper()
	if code != wantCode {
		t.Fatalf("%s returned HTTP %d, want %d: %s", stage, code, wantCode, raw)
	}
	var body surguiConditionalRemoveResponse
	if err := json.Unmarshal(raw, &body); err != nil {
		t.Fatalf("%s response is not valid JSON: %v: %s", stage, err, raw)
	}
	if body.Status != wantStatus {
		t.Fatalf("%s status = %q, want %q: %s", stage, body.Status, wantStatus, raw)
	}
}

func assertSurguiConditionalRecordUnchanged(t *testing.T, want types.DownloadRecord) {
	t.Helper()
	got, err := store.GetDownload(want.ID)
	if err != nil || got == nil {
		t.Fatalf("record %q disappeared after failed conditional remove: record=%#v err=%v", want.ID, got, err)
	}
	if !reflect.DeepEqual(*got, want) {
		t.Fatalf("record %q changed after failed conditional remove:\n got=%#v\nwant=%#v", want.ID, *got, want)
	}
}

func assertSurguiConditionalFileBytes(t *testing.T, path string, want []byte) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("target %s is not a regular file: mode=%v", path, info.Mode())
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("target bytes for %s changed: got length %d, want length %d", path, len(got), len(want))
	}
}

func assertSurguiConditionalDirectoryEntries(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read directory %s: %v", dir, err)
	}
	got := make([]string, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("directory %s contains unexpected directory %s", dir, entry.Name())
		}
		got = append(got, entry.Name())
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("directory %s entries = %v, want %v", dir, got, want)
	}
}

func assertSurguiConditionalNoEcho(t *testing.T, stage string, raw []byte, needles ...string) {
	t.Helper()
	text := string(raw)
	for _, needle := range needles {
		if needle == "" {
			continue
		}
		if strings.Contains(text, needle) {
			t.Fatalf("%s response echoed a sensitive request value", stage)
		}
	}
}

func waitSurguiConditional(t *testing.T, label string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(surguiConditionalBarrierTimeout)
	for {
		if condition() {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for fixture condition: %s", label)
		}
		time.Sleep(surguiConditionalStablePollDelay)
	}
}

func surguiConditionalWithin(t *testing.T, label string, fn func()) bool {
	t.Helper()
	done := make(chan surguiConditionalShutdownResult, 1)
	go func() {
		result := surguiConditionalShutdownResult{}
		defer func() {
			if recovered := recover(); recovered != nil {
				result.panicValue = recovered
			}
			done <- result
		}()
		fn()
		result.completed = true
	}()
	select {
	case result := <-done:
		if result.panicValue != nil {
			t.Errorf("%s panicked: %v", label, result.panicValue)
			return false
		}
		return result.completed
	case <-time.After(surguiConditionalCleanupTimeout):
		t.Errorf("timed out waiting for %s", label)
		return false
	}
}

func closeSurguiConditionalServer(t *testing.T, server *httptest.Server) bool {
	t.Helper()
	if server == nil {
		return true
	}
	server.CloseClientConnections()
	done := make(chan surguiConditionalShutdownResult, 1)
	go func() {
		result := surguiConditionalShutdownResult{}
		defer func() {
			if recovered := recover(); recovered != nil {
				result.panicValue = recovered
			}
			done <- result
		}()
		server.Close()
		result.completed = true
	}()
	select {
	case result := <-done:
		if result.panicValue != nil {
			t.Errorf("conditional fixture HTTP server close panicked: %v", result.panicValue)
			return false
		}
		return result.completed
	case <-time.After(surguiConditionalCleanupTimeout):
		t.Errorf("timed out closing conditional fixture HTTP server")
		return false
	}
}

func newSurguiConditionalOrigin(t *testing.T, filename string, payload []byte) *httptest.Server {
	t.Helper()
	server := testutil.NewHTTPServerT(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", http.MethodGet+", "+http.MethodHead)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write(payload)
		}
	}))
	t.Cleanup(func() { _ = closeSurguiConditionalServer(t, server) })
	return server
}
