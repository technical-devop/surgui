package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/orchestrator"
	"github.com/SurgeDM/Surge/internal/scheduler"
	"github.com/SurgeDM/Surge/internal/service"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

const (
	surguiCollisionAskServerFilename      = "surgui-collision-actual.bin"
	surguiCollisionLateServerFilename     = "surgui-collision-late.bin"
	surguiCollisionCategoryServerFilename = "surgui-collision-category.bin"
	surguiCollisionHistoryServerFilename  = "surgui-collision-history.bin"
	surguiCollisionDecisionServerFilename = "surgui-collision-decision.bin"
	surguiCollisionDownloadAnywayFilename = "surgui-collision-download-anyway.bin"
	surguiCollisionDownloadAnywayNumbered = "surgui-collision-download-anyway (1).bin"
	surguiCollisionReplaceFilename        = "surgui-collision-replace.bin"
)

func restoreCollisionTestSystemRoot(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "windows" {
		return
	}
	savedSystemRoot := os.Getenv("SURGUI_COLLISION_TEST_SYSTEM_ROOT")
	if savedSystemRoot == "" {
		t.Fatal("collision API test requires saved system root")
	}
	t.Setenv("SystemRoot", savedSystemRoot)
}

type surguiCollisionAPISetup struct {
	mux     *http.ServeMux
	pool    *scheduler.Scheduler
	service *service.LocalDownloadService
}

// The route fixture captures the ID passed to the service and returns wrapped errors.
type surguiAdmissionErrorService struct {
	service.DownloadService
	err   error
	id    string
	calls int
}

func (s *surguiAdmissionErrorService) AddWithID(url, path, filename string, mirrors []string, headers map[string]string, id string, explicit bool, workers int, chunk int64) (string, error) {
	s.calls++
	s.id = id
	return "", s.err
}

func (s *surguiAdmissionErrorService) Add(url, path, filename string, mirrors []string, headers map[string]string, explicit bool, workers int, chunk int64) (string, error) {
	s.calls++
	return "", s.err
}

func TestSurguiAdmissionErrorCorrelation(t *testing.T) {
	setupIsolatedCmdState(t)
	restoreCollisionTestSystemRoot(t)
	oldLifecycle, oldService, oldPool := GlobalLifecycle, GlobalService, GlobalPool
	GlobalLifecycle, GlobalService, GlobalPool = nil, nil, nil
	t.Cleanup(func() { GlobalLifecycle, GlobalService, GlobalPool = oldLifecycle, oldService, oldPool })
	globalSettings = config.DefaultSettings()
	const canonical = "123e4567-e89b-12d3-a456-426614174000"
	const secret = "/private/synthetic-admission-path"
	cases := []struct {
		name, id string
		cause    error
	}{
		{"unknown", canonical, store.ErrAdmissionOutcomeUnknown},
		{"committed", canonical, orchestrator.ErrAdmissionCommittedNotScheduled},
		{"missing-id", "", store.ErrAdmissionOutcomeUnknown},
		{"uppercase-id", strings.ToUpper(canonical), store.ErrAdmissionOutcomeUnknown},
		{"compact-id", strings.ReplaceAll(canonical, "-", ""), orchestrator.ErrAdmissionCommittedNotScheduled},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := &surguiAdmissionErrorService{err: fmt.Errorf("%s: %w", secret, errors.Join(tc.cause, types.ErrLifecycleEventUnconfirmed))}
			mux := http.NewServeMux()
			registerHTTPRoutes(mux, 0, t.TempDir(), fixture)
			target := "/download"
			if tc.id != "" {
				target += "?id=" + tc.id
			}
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, target, strings.NewReader(`{"url":"https://example.invalid/file.bin","skip_approval":true,"skip_duplicate_warning":true}`)))
			if fixture.calls != 1 || fixture.id != tc.id {
				t.Fatalf("enqueue calls=%d id=%q, want 1 and %q", fixture.calls, fixture.id, tc.id)
			}
			if recorder.Code != http.StatusServiceUnavailable || recorder.Body.String() != "download admission could not be confirmed\n" {
				t.Fatalf("fallback response=%d %q", recorder.Code, recorder.Body.String())
			}
			master, err := store.LoadMasterList()
			if err != nil || len(master.Downloads) != 0 {
				t.Fatalf("fallback fabricated history: %#v, %v", master, err)
			}
		})
	}
}

type surguiCollisionLifecycleStreamCounter struct {
	*service.LocalDownloadService
	calls atomic.Int32
}

func (s *surguiCollisionLifecycleStreamCounter) StreamLifecycleEvents(ctx context.Context) (<-chan types.DownloadEvent, func(), error) {
	s.calls.Add(1)
	return s.LocalDownloadService.StreamLifecycleEvents(ctx)
}

func setupSurguiCollisionAPI(t *testing.T, defaultDownloadDir string, configure ...func(*config.Settings)) *surguiCollisionAPISetup {
	t.Helper()
	setupIsolatedCmdState(t)
	restoreCollisionTestSystemRoot(t)

	previousSettings := globalSettings
	previousLifecycle := GlobalLifecycle
	previousService := GlobalService
	previousPool := GlobalPool
	previousProgressCh := GlobalProgressCh
	previousCleanup := GlobalLifecycleCleanup
	t.Cleanup(func() {
		if cleanup := takeLifecycleCleanup(); cleanup != nil {
			cleanup()
		}
		if GlobalService != nil {
			_ = GlobalService.Shutdown()
			GlobalService = nil
		}
		globalSettings = previousSettings
		GlobalLifecycle = previousLifecycle
		GlobalService = previousService
		GlobalPool = previousPool
		GlobalProgressCh = previousProgressCh
		GlobalLifecycleCleanup = previousCleanup
	})

	settings := config.DefaultSettings()
	settings.General.DefaultDownloadDir.Value = defaultDownloadDir
	settings.General.WarnOnDuplicate.Value = false
	settings.Extension.ExtensionPrompt.Value = false
	for _, apply := range configure {
		apply(settings)
	}
	globalSettings = settings

	eventBus := orchestrator.NewEventBus()
	t.Cleanup(func() { eventBus.Shutdown() })
	GlobalProgressCh = eventBus.InputCh
	if GlobalPool != nil {
		GlobalPool.GracefulShutdown()
	}
	pool := scheduler.New(GlobalProgressCh, 1)
	t.Cleanup(func() { pool.GracefulShutdown() })
	GlobalPool = pool
	getAll := func() []types.DownloadRecord { return GlobalPool.GetAll() }
	lifecycle := orchestrator.NewLifecycleManager(GlobalPool, eventBus, settings, buildActiveDownloadChecker(getAll))
	t.Cleanup(func() { lifecycle.Shutdown() })
	GlobalLifecycle = lifecycle
	localService := service.NewLocalDownloadService(lifecycle)
	streamCounter := &surguiCollisionLifecycleStreamCounter{LocalDownloadService: localService}
	GlobalService = streamCounter

	workerCleanup, err := startLifecycleEventWorker(streamCounter, lifecycle)
	if err != nil {
		t.Fatalf("start lifecycle event worker: %v", err)
	}
	if workerCleanup == nil {
		t.Fatal("start lifecycle event worker returned nil cleanup")
	}
	var workerCleanupOnce sync.Once
	cleanupWorker := func() { workerCleanupOnce.Do(workerCleanup) }
	setLifecycleCleanupForTest(cleanupWorker)
	t.Cleanup(func() {
		if cleanup := takeLifecycleCleanup(); cleanup != nil {
			cleanup()
		}
	})

	assertSurguiCollisionLifecycleWorkerStartsOnce(t, streamCounter, lifecycle)

	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, "", streamCounter)

	return &surguiCollisionAPISetup{mux: mux, pool: pool, service: localService}
}

func assertSurguiCollisionLifecycleWorkerStartsOnce(t *testing.T, streamCounter *surguiCollisionLifecycleStreamCounter, lifecycle *orchestrator.LifecycleManager) {
	t.Helper()
	if got := streamCounter.calls.Load(); got != 1 {
		t.Fatalf("fixture invariant: lifecycle stream opened %d times before HTTP traffic, want exactly 1", got)
	}
	globalLifecycleMu.Lock()
	beforeCleanup := GlobalLifecycleCleanup
	globalLifecycleMu.Unlock()
	if beforeCleanup == nil {
		t.Fatal("fixture invariant: GlobalLifecycleCleanup is nil, so /download would start a second lifecycle worker")
	}
	if got := currentLifecycle(); got != lifecycle {
		t.Fatalf("fixture invariant: current lifecycle = %p, want %p", got, lifecycle)
	}
	gotLifecycle, err := lifecycleForLocalService(streamCounter)
	if err != nil {
		t.Fatalf("fixture invariant: lifecycleForLocalService returned error: %v", err)
	}
	if gotLifecycle != lifecycle {
		t.Fatalf("fixture invariant: lifecycleForLocalService returned lifecycle %p, want %p", gotLifecycle, lifecycle)
	}
	if got := streamCounter.calls.Load(); got != 1 {
		t.Fatalf("fixture invariant: lifecycle stream opened %d times after lifecycleForLocalService, want exactly 1; a second worker would split lifecycle persistence events", got)
	}
	globalLifecycleMu.Lock()
	afterCleanup := GlobalLifecycleCleanup
	globalLifecycleMu.Unlock()
	if afterCleanup == nil {
		t.Fatal("fixture invariant: lifecycleForLocalService cleared GlobalLifecycleCleanup")
	}
	if reflect.ValueOf(beforeCleanup).Pointer() != reflect.ValueOf(afterCleanup).Pointer() {
		t.Fatal("fixture invariant: lifecycleForLocalService replaced GlobalLifecycleCleanup instead of reusing it")
	}
}

func waitSurguiTerminalEvent(t *testing.T, stream <-chan types.DownloadEvent, id string, timeout time.Duration) types.DownloadEvent {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case event, ok := <-stream:
			if !ok {
				t.Fatalf("event stream closed before terminal state for %s", id)
			}
			if event.DownloadID != id {
				continue
			}
			if event.Type == types.EventComplete || event.Type == types.EventError {
				return event
			}
		case <-timer.C:
			t.Fatalf("timed out waiting for terminal state for %s", id)
		}
	}
}

func postSurguiCollisionAskDownload(t *testing.T, mux *http.ServeMux, rawURL, destination string) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]interface{}{
		"url":                    rawURL,
		"path":                   destination,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal collision request: %v", err)
	}
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/download", bytes.NewReader(body)))
	return recorder.Code, recorder.Body.Bytes()
}

func postSurguiCollisionAskToDaemon(t *testing.T, daemonURL, rawURL, destination string, skipDuplicateWarning bool) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]interface{}{
		"url":                    rawURL,
		"path":                   destination,
		"collision_policy":       "ask",
		"skip_duplicate_warning": skipDuplicateWarning,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal daemon collision request: %v", err)
	}
	response, err := http.Post(daemonURL+"/download", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST daemon collision request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read daemon collision response: %v", err)
	}
	return response.StatusCode, raw
}

func TestSurguiCollisionAskRealDestination(t *testing.T) {
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	mux := setup.mux
	pool := setup.pool

	payload := []byte("server-provided collision payload")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionAskServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(server.Close)

	controlDir := t.TempDir()
	controlURL := server.URL + "/no-collision"
	controlCode, controlRaw := postSurguiCollisionAskDownload(t, mux, controlURL, controlDir)
	if controlCode != http.StatusOK {
		t.Fatalf("control POST /download without a destination collision returned %d, want 200: %s", controlCode, controlRaw)
	}
	var control struct {
		Status   string `json:"status"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(controlRaw, &control); err != nil {
		t.Fatalf("decode control response %q: %v", controlRaw, err)
	}
	if control.Status != "queued" {
		t.Fatalf("control response status = %q, want %q: %s", control.Status, "queued", controlRaw)
	}
	if control.Filename != surguiCollisionAskServerFilename {
		t.Fatalf("control response filename = %q, want server-provided %q", control.Filename, surguiCollisionAskServerFilename)
	}

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes must remain unchanged")
	originalPath := filepath.Join(collisionDir, surguiCollisionAskServerFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing destination: %v", err)
	}
	collisionURL := server.URL + "/collision"

	collisionCode, collisionRaw := postSurguiCollisionAskDownload(t, mux, collisionURL, collisionDir)
	if collisionCode != http.StatusConflict {
		t.Fatalf("POST /download with collision_policy=\"ask\" returned %d, want 409: %s", collisionCode, collisionRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(collisionRaw, &collision); err != nil {
		t.Fatalf("decode collision response %q: %v", collisionRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("collision response status = %q, want %q: %s", collision.Status, "collision", collisionRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("collision response decision_id is empty: %s", collisionRaw)
	}
	if collision.Filename != surguiCollisionAskServerFilename {
		t.Fatalf("collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionAskServerFilename, collisionRaw)
	}

	afterBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read existing destination after collision: %v", err)
	}
	if !bytes.Equal(afterBytes, originalBytes) {
		t.Fatalf("existing destination changed: got %q, want %q", afterBytes, originalBytes)
	}

	for _, record := range pool.GetAll() {
		if record.URL == collisionURL || record.DestPath == originalPath {
			t.Fatalf("collision request queued a job: %#v", record)
		}
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after collision: %v", err)
	}
	for _, record := range master.Downloads {
		if record.URL == collisionURL || record.DestPath == originalPath {
			t.Fatalf("collision request persisted a job: %#v", record)
		}
	}
	entries, err := os.ReadDir(collisionDir)
	if err != nil {
		t.Fatalf("enumerate collision destination: %v", err)
	}
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), types.IncompleteSuffix) {
			t.Fatalf("collision request left a %s reservation: %s", types.IncompleteSuffix, entry.Name())
		}
	}
}

func TestSurguiCollisionAskDoesNotOverwriteLateDestination(t *testing.T) {
	setup := setupSurguiCollisionAPI(t, t.TempDir())

	payload := []byte("controlled origin payload for the late-destination regression")
	sentinel := []byte("late sentinel written after the working reservation")

	downloadStarted := make(chan struct{})
	releaseDownload := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDownload) }) }
	var startedOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionLateServerFilename+`"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}

		startedOnce.Do(func() { close(downloadStarted) })
		select {
		case <-releaseDownload:
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionLateServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(release)

	destinationDir := t.TempDir()
	finalPath := filepath.Join(destinationDir, surguiCollisionLateServerFilename)
	if _, err := os.Stat(finalPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: late destination should be absent before submission: %v", err)
	}

	daemon := httptest.NewServer(setup.mux)
	t.Cleanup(daemon.Close)

	body, err := json.Marshal(map[string]interface{}{
		"url":                    origin.URL + "/late-destination",
		"path":                   destinationDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal late collision request: %v", err)
	}

	response, err := http.Post(daemon.URL+"/download", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST /download late collision request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read late collision response: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /download with initially absent final file returned %d, want 200: %s", response.StatusCode, raw)
	}

	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &queued); err != nil {
		t.Fatalf("decode late collision response %q: %v", raw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("late collision response status = %q, want %q: %s", queued.Status, "queued", raw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("late collision response id is empty: %s", raw)
	}
	if queued.Filename != surguiCollisionLateServerFilename {
		t.Fatalf("late collision response filename = %q, want server-provided %q: %s", queued.Filename, surguiCollisionLateServerFilename, raw)
	}

	workingPath := finalPath + types.IncompleteSuffix
	if _, err := os.Stat(workingPath); err != nil {
		t.Fatalf("fixture: expected working reservation %s after queueing: %v", workingPath, err)
	}

	select {
	case <-downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the controlled transfer to reach the origin server")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to terminal download events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	if err := os.WriteFile(finalPath, sentinel, 0o600); err != nil {
		t.Fatalf("write late destination sentinel: %v", err)
	}

	release()

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 10*time.Second)

	finalBytes, err := os.ReadFile(finalPath)
	if err != nil {
		t.Fatalf("read late destination after terminal state: %v (terminal event type %s, error type %T, error text %v)", err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(finalBytes, sentinel) {
		t.Fatalf("late destination sentinel was overwritten: got %q, want %q (terminal event type %d, error type %T, error text %v)", finalBytes, sentinel, terminal.Type, terminal.Err, terminal.Err)
	}

	if terminal.Type != types.EventError {
		t.Fatalf("late destination collision completed instead of failing: terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventError, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !errors.Is(terminal.Err, os.ErrExist) && !errors.Is(terminal.Err, types.ErrDestinationExists) {
		t.Fatalf("late destination collision terminal event error is not collision-specific: error type %T, error text %v; want errors.Is(err, os.ErrExist) or errors.Is(err, types.ErrDestinationExists)", terminal.Err, terminal.Err)
	}

	workingBytes, err := os.ReadFile(workingPath)
	if err != nil {
		t.Fatalf("expected failed collision to retain working file %s: %v (terminal event type %s, error type %T, error text %v)", workingPath, err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(workingBytes, payload) {
		t.Fatalf("retained working file = %q, want origin payload %q", workingBytes, payload)
	}
}

func TestSurguiCollisionAskResolvesCategoryDestination(t *testing.T) {
	defaultDir := t.TempDir()
	categoryDir := filepath.Join(t.TempDir(), "bin-artifacts")
	if err := os.MkdirAll(categoryDir, 0o755); err != nil {
		t.Fatalf("create category folder: %v", err)
	}
	setup := setupSurguiCollisionAPI(t, defaultDir, func(settings *config.Settings) {
		settings.Categories.CategoryEnabled.Value = true
		settings.Categories.Categories = []config.Category{{
			Name:    "Binary",
			Pattern: `(?i)\.bin$`,
			Path:    categoryDir,
		}}
	})

	payload := []byte("category-routed collision payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionCategoryServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	originalBytes := []byte("existing category destination bytes must remain unchanged")
	categoryPath := filepath.Join(categoryDir, surguiCollisionCategoryServerFilename)
	if err := os.WriteFile(categoryPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed category collision file: %v", err)
	}
	defaultPath := filepath.Join(defaultDir, surguiCollisionCategoryServerFilename)
	if _, err := os.Stat(defaultPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: default destination should be absent before submission: %v", err)
	}

	daemon := httptest.NewServer(setup.mux)
	t.Cleanup(daemon.Close)

	collisionURL := origin.URL + "/category-collision"
	code, raw := postSurguiCollisionAskToDaemon(t, daemon.URL, collisionURL, "", true)
	if code != http.StatusConflict {
		t.Fatalf("POST /download with category collision_policy=\"ask\" returned %d, want 409: %s", code, raw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &collision); err != nil {
		t.Fatalf("decode category collision response %q: %v", raw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("category collision response status = %q, want %q: %s", collision.Status, "collision", raw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("category collision response decision_id is empty: %s", raw)
	}
	if collision.Filename != surguiCollisionCategoryServerFilename {
		t.Fatalf("category collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionCategoryServerFilename, raw)
	}

	decision, ok := collisionDecisions.take(collision.DecisionID)
	if !ok {
		t.Fatalf("pending collision decision %q was not available for inspection", collision.DecisionID)
	}
	if got, want := filepath.Clean(decision.destinationPath), filepath.Clean(categoryDir); got != want {
		t.Fatalf("pending collision destination = %q, want resolved category folder %q (default folder was %q)", got, want, filepath.Clean(defaultDir))
	}
	if decision.filename != surguiCollisionCategoryServerFilename {
		t.Fatalf("pending collision filename = %q, want server-provided %q", decision.filename, surguiCollisionCategoryServerFilename)
	}

	afterBytes, err := os.ReadFile(categoryPath)
	if err != nil {
		t.Fatalf("read category collision file after submission: %v", err)
	}
	if !bytes.Equal(afterBytes, originalBytes) {
		t.Fatalf("category collision file changed: got %q, want %q", afterBytes, originalBytes)
	}
	if _, err := os.Stat(defaultPath); !os.IsNotExist(err) {
		t.Fatalf("default destination was touched by category collision request: %v", err)
	}
}

func TestSurguiCollisionAskCompletedHistoryStillQueues(t *testing.T) {
	defaultDir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, defaultDir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = true
	})

	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	payload := []byte("historical duplicate payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionHistoryServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	completedURL := origin.URL + "/historical-completed"
	historyDir := t.TempDir()
	const historyID = "surgui-history-completed"
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:          historyID,
		URL:         completedURL,
		URLHash:     store.URLHash(completedURL),
		Filename:    "surgui-history-completed.bin",
		OutputPath:  historyDir,
		DestPath:    filepath.Join(historyDir, "surgui-history-completed.bin"),
		Status:      "completed",
		Downloaded:  int64(len(payload)),
		TotalSize:   int64(len(payload)),
		CompletedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed completed history record: %v", err)
	}
	exists, err := store.CheckDownloadExists(completedURL)
	if err != nil {
		t.Fatalf("verify seeded completed history: %v", err)
	}
	if !exists {
		t.Fatalf("fixture: completed history for %q was not persisted", completedURL)
	}

	daemon := httptest.NewServer(setup.mux)
	t.Cleanup(daemon.Close)

	code, raw := postSurguiCollisionAskToDaemon(t, daemon.URL, completedURL, "", false)
	if code != http.StatusOK {
		t.Fatalf("POST /download with completed URL history and collision_policy=\"ask\" returned %d, want 200: %s", code, raw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &queued); err != nil {
		t.Fatalf("decode completed-history response %q: %v", raw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("completed-history response status = %q, want %q: %s", queued.Status, "queued", raw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("completed-history response id is empty: %s", raw)
	}
	if queued.ID == historyID {
		t.Fatalf("completed-history response reused the historical record id %q", historyID)
	}
	if queued.Filename != surguiCollisionHistoryServerFilename {
		t.Fatalf("completed-history response filename = %q, want server-provided %q: %s", queued.Filename, surguiCollisionHistoryServerFilename, raw)
	}

	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after completed-history submission: %v", err)
	}
	queuedRecords := 0
	for _, record := range master.Downloads {
		if record.URL == completedURL && record.ID != historyID {
			queuedRecords++
		}
	}
	if queuedRecords != 1 {
		t.Fatalf("completed-history ask queued %d new records, want exactly 1: %#v", queuedRecords, master.Downloads)
	}
}

func TestSurguiCollisionLegacyDuplicateWarningStillRejects(t *testing.T) {
	defaultDir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, defaultDir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = true
		settings.Extension.ExtensionPrompt.Value = false
	})

	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	payload := []byte("legacy duplicate warning payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionHistoryServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	completedURL := origin.URL + "/legacy-completed"
	historyDir := t.TempDir()
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:          "surgui-legacy-history-completed",
		URL:         completedURL,
		URLHash:     store.URLHash(completedURL),
		Filename:    surguiCollisionHistoryServerFilename,
		OutputPath:  historyDir,
		DestPath:    filepath.Join(historyDir, surguiCollisionHistoryServerFilename),
		Status:      "completed",
		Downloaded:  int64(len(payload)),
		TotalSize:   int64(len(payload)),
		CompletedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed legacy completed history record: %v", err)
	}

	daemon := httptest.NewServer(setup.mux)
	t.Cleanup(daemon.Close)

	body, err := json.Marshal(map[string]interface{}{
		"url":                    completedURL,
		"path":                   "",
		"skip_duplicate_warning": false,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal legacy duplicate request: %v", err)
	}
	response, err := http.Post(daemon.URL+"/download", "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST legacy duplicate request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read legacy duplicate response: %v", err)
	}
	if response.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download without collision_policy and completed URL history returned %d, want 409: %s", response.StatusCode, raw)
	}
}

func TestSurguiCollisionExpiredPendingDecisionActivelyRemoved(t *testing.T) {
	secretHeaders := map[string]string{
		"Authorization": "Bearer surgui-synthetic-secret-not-a-real-credential",
		"X-Api-Key":     "surgui-synthetic-api-key-not-a-real-credential",
	}
	decision := &pendingCollisionDecision{
		url:             "https://surgui.invalid/expired-pending-decision.bin",
		destinationPath: t.TempDir(),
		filename:        "surgui-expired-pending-decision.bin",
		headers:         secretHeaders,
	}
	token, err := collisionDecisions.put(decision)
	if err != nil {
		t.Fatalf("put expired collision decision fixture: %v", err)
	}
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, token)
		collisionDecisions.mu.Unlock()
	})

	collisionDecisions.mu.Lock()
	stored, ok := collisionDecisions.decisions[token]
	if !ok || stored != decision {
		collisionDecisions.mu.Unlock()
		t.Fatalf("fixture: collision decision %q was not stored", token)
	}
	if stored.headers["Authorization"] != secretHeaders["Authorization"] {
		collisionDecisions.mu.Unlock()
		t.Fatalf("fixture: collision decision %q did not retain secret-shaped headers", token)
	}
	stored.createdAt = time.Now().Add(-(collisionDecisionTTL + time.Minute))
	collisionDecisions.mu.Unlock()

	deadline := time.Now().Add(3 * time.Second)
	for {
		collisionDecisions.mu.Lock()
		_, retained := collisionDecisions.decisions[token]
		collisionDecisions.mu.Unlock()
		if !retained {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("expired pending collision decision %q with secret-shaped headers and URL is still retained after 3s without put/take activity; it must be actively removed", token)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestSurguiCollisionDecisionStoreRejectsPutAfterShutdown(t *testing.T) {
	store := &collisionDecisionStore{decisions: make(map[string]*pendingCollisionDecision)}
	t.Cleanup(store.shutdown)

	harmless := &pendingCollisionDecision{
		url:             "https://surgui.invalid/cleanup-worker-start.bin",
		destinationPath: t.TempDir(),
		filename:        "surgui-cleanup-worker-start.bin",
	}
	if _, err := store.put(harmless); err != nil {
		t.Fatalf("put harmless collision decision fixture: %v", err)
	}

	store.mu.Lock()
	workerDone := store.cleanupDone
	workerStarted := store.cleanupStop != nil && workerDone != nil
	store.mu.Unlock()
	if !workerStarted {
		t.Fatalf("fixture: put did not start the cleanup worker")
	}

	store.shutdown()

	select {
	case <-workerDone:
	default:
		t.Fatalf("shutdown returned before the cleanup worker stopped")
	}

	secretShaped := &pendingCollisionDecision{
		url:             "https://surgui.invalid/rejected-after-shutdown.bin",
		destinationPath: t.TempDir(),
		filename:        "surgui-rejected-after-shutdown.bin",
		headers: map[string]string{
			"Authorization": "Bearer surgui-synthetic-secret-not-a-real-credential",
			"X-Api-Key":     "surgui-synthetic-api-key-not-a-real-credential",
		},
	}
	if token, err := store.put(secretShaped); err == nil {
		t.Fatalf("put after shutdown returned token %q and nil error, want an error and no retained decision", token)
	}

	store.mu.Lock()
	retained := len(store.decisions)
	store.mu.Unlock()
	if retained != 0 {
		t.Fatalf("put after shutdown retained %d pending collision decision(s), want 0", retained)
	}

	store.mu.Lock()
	restarted := store.cleanupStop != nil || store.cleanupDone != nil
	closed := store.closed
	store.mu.Unlock()
	if restarted {
		t.Fatalf("put after shutdown restarted the cleanup worker, want no worker after shutdown")
	}
	if !closed {
		t.Fatalf("put after shutdown left the store open, want it permanently closed")
	}
}

func TestSurguiCollisionDecisionStoreConcurrentShutdownAndPut(t *testing.T) {
	store := &collisionDecisionStore{decisions: make(map[string]*pendingCollisionDecision)}
	t.Cleanup(store.shutdown)

	tempDir := t.TempDir()
	if _, err := store.put(&pendingCollisionDecision{
		url:             "https://surgui.invalid/concurrent-shutdown-start.bin",
		destinationPath: tempDir,
		filename:        "surgui-concurrent-shutdown-start.bin",
	}); err != nil {
		t.Fatalf("put cleanup worker fixture: %v", err)
	}

	store.mu.Lock()
	workerDone := store.cleanupDone
	workerStarted := store.cleanupStop != nil && workerDone != nil
	store.mu.Unlock()
	if !workerStarted {
		t.Fatalf("fixture: put did not start the cleanup worker")
	}

	const shutdownCalls = 8
	const putCalls = 8
	start := make(chan struct{})

	var shutdowns sync.WaitGroup
	shutdowns.Add(shutdownCalls)
	for i := 0; i < shutdownCalls; i++ {
		go func() {
			defer shutdowns.Done()
			<-start
			store.shutdown()
			select {
			case <-workerDone:
			default:
				t.Errorf("concurrent shutdown returned before the cleanup worker stopped")
			}
		}()
	}

	var puts sync.WaitGroup
	puts.Add(putCalls)
	for i := 0; i < putCalls; i++ {
		go func(index int) {
			defer puts.Done()
			<-start
			_, _ = store.put(&pendingCollisionDecision{
				url:             "https://surgui.invalid/concurrent-put-" + strconv.Itoa(index) + ".bin",
				destinationPath: tempDir,
				filename:        "surgui-concurrent-put-" + strconv.Itoa(index) + ".bin",
			})
		}(i)
	}

	close(start)
	puts.Wait()
	shutdowns.Wait()

	store.mu.Lock()
	retained := len(store.decisions)
	restarted := store.cleanupStop != nil || store.cleanupDone != nil
	closed := store.closed
	store.mu.Unlock()
	if !closed {
		t.Fatalf("concurrent shutdown left the store open, want it permanently closed")
	}
	if retained != 0 {
		t.Fatalf("concurrent shutdown and put retained %d pending collision decision(s), want 0", retained)
	}
	if restarted {
		t.Fatalf("concurrent shutdown and put restarted the cleanup worker, want no worker after shutdown")
	}
}

func TestSurguiCollisionAskExtensionApprovalStillRejects(t *testing.T) {
	defaultDir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, defaultDir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = false
		settings.Extension.ExtensionPrompt.Value = true
	})

	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	payload := []byte("extension approval duplicate payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionHistoryServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	completedURL := origin.URL + "/extension-approval-completed"
	historyDir := t.TempDir()
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:          "surgui-extension-approval-history-completed",
		URL:         completedURL,
		URLHash:     store.URLHash(completedURL),
		Filename:    surguiCollisionHistoryServerFilename,
		OutputPath:  historyDir,
		DestPath:    filepath.Join(historyDir, surguiCollisionHistoryServerFilename),
		Status:      "completed",
		Downloaded:  int64(len(payload)),
		TotalSize:   int64(len(payload)),
		CompletedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed extension approval history record: %v", err)
	}

	daemon := httptest.NewServer(setup.mux)
	t.Cleanup(daemon.Close)

	code, raw := postSurguiCollisionAskToDaemon(t, daemon.URL, completedURL, "", false)
	if code != http.StatusConflict {
		t.Fatalf("POST /download with collision_policy=\"ask\" and extension approval enabled returned %d, want 409: %s", code, raw)
	}
}

func TestSurguiCollisionDecisionCancelIsSingleUse(t *testing.T) {
	const (
		authToken         = "surgui-test-token-0123456789abcdef"
		secretHeaderName  = "X-Surgui-Synthetic-Secret"
		secretHeaderValue = "surgui-synthetic-header-value-not-a-real-credential"
		originAuthValue   = "Bearer surgui-synthetic-origin-secret-not-a-real-credential"
		decisionAction    = "cancel"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	handler := corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux)))
	daemon := httptest.NewServer(handler)
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload for the single-use collision decision")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionDecisionServerFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes for the single-use collision decision")
	originalPath := filepath.Join(collisionDir, surguiCollisionDecisionServerFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing decision destination: %v", err)
	}

	collisionURL := origin.URL + "/single-use-cancel"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
		"headers": map[string]string{
			"Authorization":  originAuthValue,
			secretHeaderName: secretHeaderValue,
		},
	})
	if err != nil {
		t.Fatalf("marshal single-use collision download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build single-use collision download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download single-use collision request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read single-use collision download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download single-use collision returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode single-use collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("single-use collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("single-use collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionDecisionServerFilename {
		t.Fatalf("single-use collision response filename = %q, want %q: %s", collision.Filename, surguiCollisionDecisionServerFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	pendingDecision := func() bool {
		collisionDecisions.mu.Lock()
		defer collisionDecisions.mu.Unlock()
		_, ok := collisionDecisions.decisions[decisionID]
		return ok
	}
	assertOriginalUnchanged := func(stage string) {
		t.Helper()
		afterBytes, err := os.ReadFile(originalPath)
		if err != nil {
			t.Fatalf("read existing destination after %s: %v", stage, err)
		}
		if !bytes.Equal(afterBytes, originalBytes) {
			t.Fatalf("existing destination changed after %s: got %q, want %q", stage, afterBytes, originalBytes)
		}
	}
	assertNoEcho := func(stage string, raw []byte) {
		t.Helper()
		for _, needle := range []string{decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue} {
			if strings.Contains(string(raw), needle) {
				t.Fatalf("%s response echoed %q: %s", stage, needle, raw)
			}
		}
	}
	assertNoQueuedDownload := func(stage string) {
		t.Helper()
		for _, record := range setup.pool.GetAll() {
			if record.URL == collisionURL || record.DestPath == originalPath {
				t.Fatalf("%s queued a download: %#v", stage, record)
			}
		}
		master, err := store.LoadMasterList()
		if err != nil {
			t.Fatalf("load master list after %s: %v", stage, err)
		}
		for _, record := range master.Downloads {
			if record.URL == collisionURL || record.DestPath == originalPath {
				t.Fatalf("%s persisted a download: %#v", stage, record)
			}
		}
		entries, err := os.ReadDir(collisionDir)
		if err != nil {
			t.Fatalf("enumerate collision destination after %s: %v", stage, err)
		}
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), types.IncompleteSuffix) {
				t.Fatalf("%s left a %s reservation: %s", stage, types.IncompleteSuffix, entry.Name())
			}
		}
	}

	postDecision := func(authenticated bool) (int, []byte) {
		t.Helper()
		body, err := json.Marshal(map[string]string{
			"decision_id": decisionID,
			"action":      decisionAction,
		})
		if err != nil {
			t.Fatalf("marshal collision decision request: %v", err)
		}
		request, err := http.NewRequest(http.MethodPost, daemon.URL+"/collision-decision", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build collision decision request: %v", err)
		}
		request.Header.Set("Content-Type", "application/json")
		if authenticated {
			request.Header.Set("Authorization", "Bearer "+authToken)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("POST /collision-decision: %v", err)
		}
		raw, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatalf("read collision decision response: %v", err)
		}
		return response.StatusCode, raw
	}

	assertOriginalUnchanged("collision prompt")
	assertNoQueuedDownload("collision prompt")

	unauthCode, unauthRaw := postDecision(false)
	if unauthCode != http.StatusUnauthorized && unauthCode != http.StatusForbidden {
		t.Fatalf("unauthenticated POST /collision-decision returned %d, want 401 or 403: %s", unauthCode, unauthRaw)
	}
	if !pendingDecision() {
		t.Fatal("unauthenticated POST /collision-decision consumed the pending decision token")
	}

	cancelCode, cancelRaw := postDecision(true)
	if cancelCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, cancelCode, "cancelled", cancelRaw)
	}
	var cancelled map[string]interface{}
	if err := json.Unmarshal(cancelRaw, &cancelled); err != nil {
		t.Fatalf("decode collision decision response %q: %v", cancelRaw, err)
	}
	if len(cancelled) != 1 {
		t.Fatalf("collision decision response has %d fields, want exactly status: %s", len(cancelled), cancelRaw)
	}
	if cancelled["status"] != "cancelled" {
		t.Fatalf("collision decision response status = %v, want %q: %s", cancelled["status"], "cancelled", cancelRaw)
	}
	assertNoEcho("first collision decision", cancelRaw)

	replayCode, replayRaw := postDecision(true)
	if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
		t.Fatalf("replayed POST /collision-decision returned %d, want 404 or 410: %s", replayCode, replayRaw)
	}
	assertNoEcho("replayed collision decision", replayRaw)
	if pendingDecision() {
		t.Fatalf("collision decision %q remained pending after cancel and replay", decisionID)
	}

	assertOriginalUnchanged("collision decision cancel and replay")
	assertNoQueuedDownload("collision decision cancel and replay")
}

func postSurguiCollisionAskDownloadWithExtension(t *testing.T, mux *http.ServeMux, rawURL, destination string, extension bool) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]interface{}{
		"url":                    rawURL,
		"path":                   destination,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          true,
	})
	if err != nil {
		t.Fatalf("marshal extension collision request: %v", err)
	}
	request := httptest.NewRequest(http.MethodPost, "/download", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if extension {
		request.Header.Set("X-Requested-With", "SurgeExtension")
	}
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, request)
	return recorder.Code, recorder.Body.Bytes()
}

func decodeSurguiCollisionPrompt(t *testing.T, raw []byte) (string, string) {
	t.Helper()
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &collision); err != nil {
		t.Fatalf("decode collision response %q: %v", raw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("collision response status = %q, want %q: %s", collision.Status, "collision", raw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("collision response decision_id is empty: %s", raw)
	}
	return collision.DecisionID, collision.Filename
}

func deletePendingCollisionDecisionForTest(t *testing.T, token string) {
	t.Helper()
	collisionDecisions.mu.Lock()
	delete(collisionDecisions.decisions, token)
	collisionDecisions.mu.Unlock()
}

func pendingCollisionDecisionTimeout(t *testing.T, token string) time.Duration {
	t.Helper()
	collisionDecisions.mu.Lock()
	defer collisionDecisions.mu.Unlock()
	decision, ok := collisionDecisions.decisions[token]
	if !ok {
		t.Fatalf("pending collision decision %q not found", token)
	}
	return decision.enqueueTimeout
}

func setPendingCollisionDecisionTimeout(t *testing.T, token string, timeout time.Duration) {
	t.Helper()
	collisionDecisions.mu.Lock()
	defer collisionDecisions.mu.Unlock()
	decision, ok := collisionDecisions.decisions[token]
	if !ok {
		t.Fatalf("pending collision decision %q not found", token)
	}
	decision.enqueueTimeout = timeout
}

func postCollisionDecisionForTestWithAction(t *testing.T, daemon *httptest.Server, decisionID, action string) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      action,
	})
	if err != nil {
		t.Fatalf("marshal collision decision request: %v", err)
	}
	return postCollisionDecisionForTest(t, daemon, "", http.MethodPost, body)
}

func assertSurguiCollisionTimeoutNoSideEffects(t *testing.T, pool *scheduler.Scheduler, dir, filename, rawURL string, original []byte) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, filename))
	if err != nil || !bytes.Equal(data, original) {
		t.Fatalf("destination changed after a timed-out replay: %q %v", data, err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate destination after a timed-out replay: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != filename {
		t.Fatalf("timed-out replay left unexpected entries: %#v", entries)
	}
	for _, record := range pool.GetAll() {
		if record.URL == rawURL || record.DestPath == filepath.Join(dir, filename) {
			t.Fatalf("timed-out replay queued a download: %#v", record)
		}
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after a timed-out replay: %v", err)
	}
	for _, record := range master.Downloads {
		if record.URL == rawURL || record.DestPath == filepath.Join(dir, filename) {
			t.Fatalf("timed-out replay persisted a download: %#v", record)
		}
	}
}

// TestSurguiCollisionDecisionExtensionTimeoutPreservedInScope proves that the
// browser handoff timeout is captured per pending decision: an extension
// request retains the bounded handoff timeout, while a plain request keeps the
// existing zero (unbounded) timeout. The decisions are created through the real
// /download handler.
func TestSurguiCollisionDecisionExtensionTimeoutPreservedInScope(t *testing.T) {
	const filename = "surgui-collision-timeout-scope.bin"

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	mux := setup.mux

	payload := []byte("scope origin payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	seed := func() string {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, filename), []byte("existing scope destination"), 0o600); err != nil {
			t.Fatalf("seed collision destination: %v", err)
		}
		return dir
	}

	extensionDir := seed()
	extensionCode, extensionRaw := postSurguiCollisionAskDownloadWithExtension(t, mux, origin.URL+"/extension-scope", extensionDir, true)
	if extensionCode != http.StatusConflict {
		t.Fatalf("extension collision returned %d, want 409: %s", extensionCode, extensionRaw)
	}
	extensionID, extensionName := decodeSurguiCollisionPrompt(t, extensionRaw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, extensionID) })
	if extensionName != filename {
		t.Fatalf("extension collision filename = %q, want %q", extensionName, filename)
	}
	if got := pendingCollisionDecisionTimeout(t, extensionID); got != browserHandoffTimeout {
		t.Fatalf("extension decision timeout = %v, want %v", got, browserHandoffTimeout)
	}

	plainDir := seed()
	plainCode, plainRaw := postSurguiCollisionAskDownloadWithExtension(t, mux, origin.URL+"/plain-scope", plainDir, false)
	if plainCode != http.StatusConflict {
		t.Fatalf("plain collision returned %d, want 409: %s", plainCode, plainRaw)
	}
	plainID, plainName := decodeSurguiCollisionPrompt(t, plainRaw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, plainID) })
	if plainName != filename {
		t.Fatalf("plain collision filename = %q, want %q", plainName, filename)
	}
	if got := pendingCollisionDecisionTimeout(t, plainID); got != 0 {
		t.Fatalf("non-extension decision timeout = %v, want 0", got)
	}
}

// TestSurguiCollisionDecisionDownloadAnywayExtensionTimeout proves that a
// replay retains the decision's bounded handoff timeout: a slow probe maps to
// 504, the decision stays single-use, and no job or working file is created.
func TestSurguiCollisionDecisionDownloadAnywayExtensionTimeout(t *testing.T) {
	const filename = "surgui-collision-timeout-download-anyway.bin"

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	mux := setup.mux
	daemon := httptest.NewServer(mux)
	t.Cleanup(daemon.Close)

	var slow atomic.Bool
	payload := []byte("download_anyway origin payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	dir := t.TempDir()
	original := []byte("existing download_anyway destination survives the timeout")
	if err := os.WriteFile(filepath.Join(dir, filename), original, 0o600); err != nil {
		t.Fatalf("seed existing download_anyway destination: %v", err)
	}

	collisionURL := origin.URL + "/download-anyway-timeout"
	code, raw := postSurguiCollisionAskDownloadWithExtension(t, mux, collisionURL, dir, true)
	if code != http.StatusConflict {
		t.Fatalf("POST /download download_anyway timeout collision returned %d, want 409: %s", code, raw)
	}
	decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
	if resolvedName != filename {
		t.Fatalf("collision filename = %q, want %q", resolvedName, filename)
	}
	if got := pendingCollisionDecisionTimeout(t, decisionID); got != browserHandoffTimeout {
		t.Fatalf("download_anyway decision timeout = %v, want %v", got, browserHandoffTimeout)
	}

	setPendingCollisionDecisionTimeout(t, decisionID, 75*time.Millisecond)
	slow.Store(true)
	started := time.Now()
	decisionCode, decisionRaw := postCollisionDecisionForTestWithAction(t, daemon, decisionID, "download_anyway")
	elapsed := time.Since(started)
	if decisionCode != http.StatusGatewayTimeout {
		t.Fatalf("timed-out download_anyway replay returned %d, want 504: %s", decisionCode, decisionRaw)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("download_anyway replay timeout took %v, want a bounded response", elapsed)
	}
	if collisionDecisionPending(decisionID) {
		t.Fatalf("timed-out download_anyway decision %q remained pending", decisionID)
	}
	assertCollisionDecisionNoEcho(t, "timed-out download_anyway", decisionRaw, decisionID, collisionURL)
	assertSurguiCollisionTimeoutNoSideEffects(t, setup.pool, dir, filename, collisionURL, original)

	replayCode, replayRaw := postCollisionDecisionForTestWithAction(t, daemon, decisionID, "download_anyway")
	if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
		t.Fatalf("replayed timed-out download_anyway returned %d, want 404 or 410: %s", replayCode, replayRaw)
	}
	assertCollisionDecisionNoEcho(t, "replayed timed-out download_anyway", replayRaw, decisionID, collisionURL)
}

// TestSurguiCollisionDecisionReplaceExtensionTimeout proves the same bounded
// timeout on the replace replay path, including that a timed-out replacement
// leaves the original target and directory untouched.
func TestSurguiCollisionDecisionReplaceExtensionTimeout(t *testing.T) {
	const filename = "surgui-collision-timeout-replace.bin"

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	mux := setup.mux
	daemon := httptest.NewServer(mux)
	t.Cleanup(daemon.Close)

	var slow atomic.Bool
	payload := []byte("replace origin payload")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if slow.Load() {
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	dir := t.TempDir()
	original := []byte("existing replace destination survives the timeout")
	if err := os.WriteFile(filepath.Join(dir, filename), original, 0o600); err != nil {
		t.Fatalf("seed existing replace destination: %v", err)
	}

	collisionURL := origin.URL + "/replace-timeout"
	code, raw := postSurguiCollisionAskDownloadWithExtension(t, mux, collisionURL, dir, true)
	if code != http.StatusConflict {
		t.Fatalf("POST /download replace timeout collision returned %d, want 409: %s", code, raw)
	}
	decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
	if resolvedName != filename {
		t.Fatalf("collision filename = %q, want %q", resolvedName, filename)
	}
	if got := pendingCollisionDecisionTimeout(t, decisionID); got != browserHandoffTimeout {
		t.Fatalf("replace decision timeout = %v, want %v", got, browserHandoffTimeout)
	}

	setPendingCollisionDecisionTimeout(t, decisionID, 75*time.Millisecond)
	slow.Store(true)
	started := time.Now()
	decisionCode, decisionRaw := postCollisionDecisionForTestWithAction(t, daemon, decisionID, "replace")
	elapsed := time.Since(started)
	if decisionCode != http.StatusGatewayTimeout {
		t.Fatalf("timed-out replace replay returned %d, want 504: %s", decisionCode, decisionRaw)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("replace replay timeout took %v, want a bounded response", elapsed)
	}
	if collisionDecisionPending(decisionID) {
		t.Fatalf("timed-out replace decision %q remained pending", decisionID)
	}
	assertCollisionDecisionNoEcho(t, "timed-out replace", decisionRaw, decisionID, collisionURL)
	assertSurguiCollisionTimeoutNoSideEffects(t, setup.pool, dir, filename, collisionURL, original)

	replayCode, replayRaw := postCollisionDecisionForTestWithAction(t, daemon, decisionID, "replace")
	if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
		t.Fatalf("replayed timed-out replace returned %d, want 404 or 410: %s", replayCode, replayRaw)
	}
	assertCollisionDecisionNoEcho(t, "replayed timed-out replace", replayRaw, decisionID, collisionURL)
}

func seedPendingCollisionDecisionForTest(t *testing.T) string {
	t.Helper()
	token, err := collisionDecisions.put(&pendingCollisionDecision{
		url:             "https://surgui.invalid/collision-decision-fixture.bin",
		destinationPath: t.TempDir(),
		filename:        "surgui-collision-decision-fixture.bin",
		headers: map[string]string{
			"Authorization": "Bearer surgui-synthetic-fixture-secret-not-a-real-credential",
		},
	})
	if err != nil {
		t.Fatalf("put collision decision fixture: %v", err)
	}
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, token)
		collisionDecisions.mu.Unlock()
	})
	return token
}

func collisionDecisionPending(token string) bool {
	collisionDecisions.mu.Lock()
	defer collisionDecisions.mu.Unlock()
	_, ok := collisionDecisions.decisions[token]
	return ok
}

func postCollisionDecisionForTest(t *testing.T, daemon *httptest.Server, authToken, method string, body []byte) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, daemon.URL+"/collision-decision", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build collision decision request: %v", err)
	}
	if method == http.MethodPost {
		request.Header.Set("Content-Type", "application/json")
	}
	if authToken != "" {
		request.Header.Set("Authorization", "Bearer "+authToken)
	}
	response, err := daemon.Client().Do(request)
	if err != nil {
		t.Fatalf("%s /collision-decision: %v", method, err)
	}
	raw, err := io.ReadAll(response.Body)
	_ = response.Body.Close()
	if err != nil {
		t.Fatalf("read collision decision response: %v", err)
	}
	return response.StatusCode, raw
}

func assertCollisionDecisionNoEcho(t *testing.T, stage string, raw []byte, needles ...string) {
	t.Helper()
	for _, needle := range needles {
		if needle == "" {
			continue
		}
		if strings.Contains(string(raw), needle) {
			t.Fatalf("%s response echoed %q: %s", stage, needle, raw)
		}
	}
}

func TestSurguiCollisionDecisionRejectsMalformedRequestWithoutConsumingToken(t *testing.T) {
	const (
		authToken = "surgui-test-token-malformed-0123456789abcdef"
		secret    = "surgui-synthetic-malformed-secret-not-a-real-credential"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	decisionID := seedPendingCollisionDecisionForTest(t)
	cases := []struct {
		name string
		body string
	}{
		{name: "empty", body: ""},
		{name: "not-json", body: secret},
		{name: "array", body: `[]`},
		{name: "null", body: `null`},
		{name: "truncated", body: `{"decision_id":"` + decisionID + `","action":`},
		{name: "wrong-type", body: `{"decision_id":123,"action":"cancel"}`},
		{name: "unknown-field", body: `{"decision_id":"` + decisionID + `","action":"cancel","extra":"` + secret + `"}`},
		{name: "trailing-data", body: `{"decision_id":"` + decisionID + `","action":"cancel"} ` + secret},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			code, raw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, []byte(tc.body))
			if code != http.StatusBadRequest && code != http.StatusRequestEntityTooLarge {
				t.Fatalf("%s POST /collision-decision returned %d, want 400: %s", tc.name, code, raw)
			}
			if !collisionDecisionPending(decisionID) {
				t.Fatalf("%s POST /collision-decision consumed the pending decision token", tc.name)
			}
			assertCollisionDecisionNoEcho(t, tc.name, raw, decisionID, secret)
		})
	}
}

func TestSurguiCollisionDecisionRejectsUnknownActionWithoutConsumingToken(t *testing.T) {
	const authToken = "surgui-test-token-unknown-action-0123456789abcdef"
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	decisionID := seedPendingCollisionDecisionForTest(t)
	for _, action := range []string{"obliterate", "download", "CANCEL", ""} {
		t.Run(action, func(t *testing.T) {
			body, err := json.Marshal(map[string]string{
				"decision_id": decisionID,
				"action":      action,
			})
			if err != nil {
				t.Fatalf("marshal collision decision request: %v", err)
			}
			code, raw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, body)
			if code != http.StatusBadRequest {
				t.Fatalf("POST /collision-decision with action %q returned %d, want 400: %s", action, code, raw)
			}
			if !collisionDecisionPending(decisionID) {
				t.Fatalf("POST /collision-decision with action %q consumed the pending decision token", action)
			}
			assertCollisionDecisionNoEcho(t, "unknown action "+action, raw, decisionID)
		})
	}
}

func TestSurguiCollisionDecisionRejectsWrongMethodWithoutConsumingToken(t *testing.T) {
	const authToken = "surgui-test-token-wrong-method-0123456789abcdef"
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	decisionID := seedPendingCollisionDecisionForTest(t)
	body, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      "cancel",
	})
	if err != nil {
		t.Fatalf("marshal collision decision request: %v", err)
	}
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete, http.MethodPatch} {
		t.Run(method, func(t *testing.T) {
			code, raw := postCollisionDecisionForTest(t, daemon, authToken, method, body)
			if code != http.StatusMethodNotAllowed {
				t.Fatalf("%s /collision-decision returned %d, want 405: %s", method, code, raw)
			}
			if !collisionDecisionPending(decisionID) {
				t.Fatalf("%s /collision-decision consumed the pending decision token", method)
			}
			assertCollisionDecisionNoEcho(t, method, raw, decisionID)
		})
	}
}

func TestSurguiCollisionDecisionRejectsOversizeBodyWithoutConsumingToken(t *testing.T) {
	const (
		authToken = "surgui-test-token-oversize-0123456789abcdef"
		secret    = "surgui-synthetic-oversize-secret-not-a-real-credential"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	decisionID := seedPendingCollisionDecisionForTest(t)
	body := `{"decision_id":"` + decisionID + `","action":"cancel","extra":"` +
		strings.Repeat("x", collisionDecisionRequestMaxBytes+1) + secret + `"}`
	code, raw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, []byte(body))
	if code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversize POST /collision-decision returned %d, want 413: %s", code, raw)
	}
	if !collisionDecisionPending(decisionID) {
		t.Fatal("oversize POST /collision-decision consumed the pending decision token")
	}
	assertCollisionDecisionNoEcho(t, "oversize", raw, decisionID, secret)
}

func TestSurguiCollisionDecisionDownloadAnywayCreatesNumberedFile(t *testing.T) {
	const (
		authToken         = "surgui-test-token-download-anyway-0123456789abcdef"
		secretHeaderName  = "X-Surgui-Synthetic-Secret"
		secretHeaderValue = "surgui-synthetic-download-anyway-header-not-a-real-credential"
		originAuthValue   = "Bearer surgui-synthetic-download-anyway-origin-not-a-real-credential"
		decisionAction    = "download_anyway"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload for the download_anyway numbered destination")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionDownloadAnywayFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes must remain unchanged for download_anyway")
	originalPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing destination: %v", err)
	}
	numberedPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayNumbered)
	if _, err := os.Stat(numberedPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: numbered destination should be absent before submission: %v", err)
	}

	collisionURL := origin.URL + "/download-anyway-collision"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
		"headers": map[string]string{
			"Authorization":  originAuthValue,
			secretHeaderName: secretHeaderValue,
		},
	})
	if err != nil {
		t.Fatalf("marshal download_anyway collision download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build download_anyway collision download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download download_anyway collision request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read download_anyway collision download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download download_anyway collision returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode download_anyway collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("download_anyway collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("download_anyway collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionDownloadAnywayFilename {
		t.Fatalf("download_anyway collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionDownloadAnywayFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	afterCollisionBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read existing destination after download_anyway collision: %v", err)
	}
	if !bytes.Equal(afterCollisionBytes, originalBytes) {
		t.Fatalf("existing destination changed after download_anyway collision: got %q, want %q", afterCollisionBytes, originalBytes)
	}

	// Subscribe before the decision POST can enqueue the download so a fast
	// completion cannot race ahead of the test's event listener.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to download_anyway terminal events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal download_anyway collision decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, decisionCode, "queued", decisionRaw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(decisionRaw, &queued); err != nil {
		t.Fatalf("decode download_anyway collision decision response %q: %v", decisionRaw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("download_anyway collision decision response status = %q, want %q: %s", queued.Status, "queued", decisionRaw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("download_anyway collision decision response id is empty: %s", decisionRaw)
	}
	if queued.Filename != surguiCollisionDownloadAnywayNumbered {
		t.Fatalf("download_anyway collision decision response filename = %q, want numbered %q: %s", queued.Filename, surguiCollisionDownloadAnywayNumbered, decisionRaw)
	}
	assertCollisionDecisionNoEcho(t, "download_anyway decision", decisionRaw, decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue)
	if collisionDecisionPending(decisionID) {
		t.Fatalf("download_anyway collision decision %q remained pending after a successful decision", decisionID)
	}

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
	if terminal.Type != types.EventComplete {
		t.Fatalf("download_anyway lifecycle terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}

	afterCompletionBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read existing destination after download_anyway completion: %v", err)
	}
	if !bytes.Equal(afterCompletionBytes, originalBytes) {
		t.Fatalf("existing destination changed after download_anyway completion: got %q, want %q", afterCompletionBytes, originalBytes)
	}

	numberedBytes, err := os.ReadFile(numberedPath)
	if err != nil {
		t.Fatalf("read numbered download_anyway destination %s: %v", numberedPath, err)
	}
	if !bytes.Equal(numberedBytes, payload) {
		t.Fatalf("numbered download_anyway destination bytes = %q, want exact origin payload %q", numberedBytes, payload)
	}

	replayCode, replayRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
		t.Fatalf("replayed POST /collision-decision with action %q returned %d, want 404 or 410: %s", decisionAction, replayCode, replayRaw)
	}
	assertCollisionDecisionNoEcho(t, "replayed download_anyway decision", replayRaw, decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue)
}

func TestSurguiCollisionDecisionDownloadAnywayStillNumbersIfOriginalDisappears(t *testing.T) {
	const (
		authToken      = "surgui-test-token-download-anyway-original-disappears-0123456789abcdef"
		decisionAction = "download_anyway"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload for download_anyway after the original disappears")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionDownloadAnywayFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	collisionDir := t.TempDir()
	originalBytes := []byte("test-owned seeded destination that disappears before the decision")
	originalPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing destination: %v", err)
	}
	numberedPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayNumbered)
	if _, err := os.Stat(numberedPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: numbered destination should be absent before submission: %v", err)
	}

	collisionURL := origin.URL + "/download-anyway-original-disappears"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal download_anyway collision download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build download_anyway collision download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download download_anyway collision request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read download_anyway collision download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download download_anyway collision returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode download_anyway collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("download_anyway collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("download_anyway collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionDownloadAnywayFilename {
		t.Fatalf("download_anyway collision response filename = %q, want seeded filename %q: %s", collision.Filename, surguiCollisionDownloadAnywayFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	// Subscribe before the decision POST can enqueue the download so a fast
	// completion cannot race ahead of the test's event listener.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to download_anyway terminal events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	// Remove only the test-owned seeded original after the collision was
	// recorded but before the decision is made.
	if err := os.Remove(originalPath); err != nil {
		t.Fatalf("remove test-owned seeded original destination before decision: %v", err)
	}
	if _, err := os.Stat(originalPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: seeded original destination still present after removal: %v", err)
	}

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal download_anyway collision decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, decisionCode, "queued", decisionRaw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(decisionRaw, &queued); err != nil {
		t.Fatalf("decode download_anyway collision decision response %q: %v", decisionRaw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("download_anyway collision decision response status = %q, want %q: %s", queued.Status, "queued", decisionRaw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("download_anyway collision decision response id is empty: %s", decisionRaw)
	}
	if queued.Filename != surguiCollisionDownloadAnywayNumbered {
		t.Fatalf("download_anyway collision decision response filename = %q, want numbered %q because the original collision was already recorded: %s", queued.Filename, surguiCollisionDownloadAnywayNumbered, decisionRaw)
	}
	if collisionDecisionPending(decisionID) {
		t.Fatalf("download_anyway collision decision %q remained pending after a successful decision", decisionID)
	}
	if _, err := os.Stat(originalPath); !os.IsNotExist(err) {
		t.Fatalf("unnumbered destination %s reappeared after queueing the numbered download: %v", originalPath, err)
	}

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
	if terminal.Type != types.EventComplete {
		t.Fatalf("download_anyway lifecycle terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}

	numberedBytes, err := os.ReadFile(numberedPath)
	if err != nil {
		t.Fatalf("read numbered download_anyway destination %s: %v", numberedPath, err)
	}
	if !bytes.Equal(numberedBytes, payload) {
		t.Fatalf("numbered download_anyway destination bytes = %q, want exact origin payload %q", numberedBytes, payload)
	}
	if _, err := os.Stat(originalPath); !os.IsNotExist(err) {
		t.Fatalf("unnumbered destination %s exists after the numbered download completed, want absent: %v", originalPath, err)
	}
}

func TestSurguiCollisionDecisionDownloadAnywayDoesNotOverwriteLateNumberedDestination(t *testing.T) {
	const (
		authToken      = "surgui-test-token-download-anyway-late-0123456789abcdef"
		decisionAction = "download_anyway"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload for the late numbered download_anyway destination")
	sentinel := []byte("late sentinel written after the numbered working reservation")

	downloadStarted := make(chan struct{})
	releaseDownload := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDownload) }) }
	var startedOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionDownloadAnywayFilename+`"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}

		startedOnce.Do(func() { close(downloadStarted) })
		select {
		case <-releaseDownload:
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionDownloadAnywayFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(release)

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes must remain unchanged for late download_anyway")
	originalPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing destination: %v", err)
	}
	numberedPath := filepath.Join(collisionDir, surguiCollisionDownloadAnywayNumbered)
	if _, err := os.Stat(numberedPath); !os.IsNotExist(err) {
		t.Fatalf("fixture: numbered destination should be absent before submission: %v", err)
	}

	collisionURL := origin.URL + "/late-download-anyway-collision"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if err != nil {
		t.Fatalf("marshal late download_anyway collision download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build late download_anyway collision download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download late download_anyway collision request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read late download_anyway collision download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download late download_anyway collision returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode late download_anyway collision response %q: %v", downloadRaw, err)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("late download_anyway collision response decision_id is empty: %s", downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	// Subscribe before the decision POST can enqueue the download so a fast
	// completion cannot race ahead of the test's event listener.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to late download_anyway terminal events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal late download_anyway collision decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, decisionCode, "queued", decisionRaw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(decisionRaw, &queued); err != nil {
		t.Fatalf("decode late download_anyway collision decision response %q: %v", decisionRaw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("late download_anyway collision decision response status = %q, want %q: %s", queued.Status, "queued", decisionRaw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("late download_anyway collision decision response id is empty: %s", decisionRaw)
	}
	if queued.Filename != surguiCollisionDownloadAnywayNumbered {
		t.Fatalf("late download_anyway collision decision response filename = %q, want numbered %q: %s", queued.Filename, surguiCollisionDownloadAnywayNumbered, decisionRaw)
	}
	if collisionDecisionPending(decisionID) {
		t.Fatalf("late download_anyway collision decision %q remained pending after a successful decision", decisionID)
	}

	workingPath := numberedPath + types.IncompleteSuffix
	if _, err := os.Stat(workingPath); err != nil {
		t.Fatalf("fixture: expected numbered working reservation %s after queueing: %v", workingPath, err)
	}

	select {
	case <-downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the controlled late transfer to reach the origin server")
	}

	if err := os.WriteFile(numberedPath, sentinel, 0o600); err != nil {
		t.Fatalf("write late numbered destination sentinel: %v", err)
	}

	release()

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
	if terminal.Type != types.EventError {
		t.Fatalf("late numbered destination completed instead of failing: terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventError, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !errors.Is(terminal.Err, os.ErrExist) && !errors.Is(terminal.Err, types.ErrDestinationExists) {
		t.Fatalf("late numbered destination terminal event error is not collision-specific: error type %T, error text %v; want errors.Is(err, os.ErrExist) or errors.Is(err, types.ErrDestinationExists)", terminal.Err, terminal.Err)
	}

	afterBytes, err := os.ReadFile(numberedPath)
	if err != nil {
		t.Fatalf("read late numbered destination after terminal state: %v (terminal event type %s, error type %T, error text %v)", err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(afterBytes, sentinel) {
		t.Fatalf("late numbered destination sentinel was overwritten: got %q, want %q (terminal event type %d, error type %T, error text %v)", afterBytes, sentinel, terminal.Type, terminal.Err, terminal.Err)
	}

	originalAfter, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read original destination after late numbered collision: %v", err)
	}
	if !bytes.Equal(originalAfter, originalBytes) {
		t.Fatalf("original destination changed after late numbered collision: got %q, want %q", originalAfter, originalBytes)
	}

	workingBytes, err := os.ReadFile(workingPath)
	if err != nil {
		t.Fatalf("expected failed late collision to retain working file %s: %v (terminal event type %s, error type %T, error text %v)", workingPath, err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(workingBytes, payload) {
		t.Fatalf("retained late working file = %q, want origin payload %q", workingBytes, payload)
	}
}

func TestSurguiCollisionDecisionReplaceKeepsOriginalBackup(t *testing.T) {
	const (
		authToken         = "surgui-test-token-replace-0123456789abcdef"
		secretHeaderName  = "X-Surgui-Synthetic-Replace-Secret"
		secretHeaderValue = "surgui-synthetic-replace-header-not-a-real-credential"
		originAuthValue   = "Bearer surgui-synthetic-replace-origin-not-a-real-credential"
		decisionAction    = "replace"
		backupInfix       = ".surge-backup-"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload that must become the exact replacement destination")
	downloadStarted := make(chan struct{})
	releaseDownload := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDownload) }) }
	var startedOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionReplaceFilename+`"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}

		startedOnce.Do(func() { close(downloadStarted) })
		select {
		case <-releaseDownload:
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionReplaceFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(release)

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes must survive replacement as a sibling backup")
	originalPath := filepath.Join(collisionDir, surguiCollisionReplaceFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing replacement destination: %v", err)
	}
	assertNoBackupSiblings := func(stage string) {
		entries, err := os.ReadDir(collisionDir)
		if err != nil {
			t.Fatalf("%s: enumerate destination directory: %v", stage, err)
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.Contains(entry.Name(), backupInfix) {
				t.Fatalf("%s: unexpected backup-like sibling %s", stage, entry.Name())
			}
		}
	}
	assertNoBackupSiblings("before submission")

	collisionURL := origin.URL + "/replace-collision"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
		"headers": map[string]string{
			"Authorization":  originAuthValue,
			secretHeaderName: secretHeaderValue,
		},
	})
	if err != nil {
		t.Fatalf("marshal replace collision download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build replace collision download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download replace collision request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read replace collision download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download replace collision returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode replace collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("replace collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("replace collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionReplaceFilename {
		t.Fatalf("replace collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionReplaceFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	afterCollisionBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read existing destination after replacement collision: %v", err)
	}
	if !bytes.Equal(afterCollisionBytes, originalBytes) {
		t.Fatalf("existing destination changed after replacement collision: got %q, want %q", afterCollisionBytes, originalBytes)
	}
	assertNoBackupSiblings("after collision decision before replace")

	// Subscribe before the decision POST can enqueue the download so a fast
	// completion cannot race ahead of the test's event listener.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to replacement terminal events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal replacement collision decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, decisionCode, "queued", decisionRaw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(decisionRaw, &queued); err != nil {
		t.Fatalf("decode replacement collision decision response %q: %v", decisionRaw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("replacement collision decision response status = %q, want %q: %s", queued.Status, "queued", decisionRaw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("replacement collision decision response id is empty: %s", decisionRaw)
	}
	if queued.Filename != surguiCollisionReplaceFilename {
		t.Fatalf("replacement collision decision response filename = %q, want original %q: %s", queued.Filename, surguiCollisionReplaceFilename, decisionRaw)
	}
	assertCollisionDecisionNoEcho(t, "replacement decision", decisionRaw, decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue)
	if collisionDecisionPending(decisionID) {
		t.Fatalf("replacement collision decision %q remained pending after a successful decision", decisionID)
	}

	select {
	case <-downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the controlled replacement transfer to reach the origin server")
	}

	inFlightBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read original destination while replacement transfer is in flight: %v", err)
	}
	if !bytes.Equal(inFlightBytes, originalBytes) {
		t.Fatalf("original destination changed while replacement transfer is in flight: got %q, want %q", inFlightBytes, originalBytes)
	}

	release()

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
	if terminal.Type != types.EventComplete {
		t.Fatalf("replacement lifecycle terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}

	finalBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read replacement destination after completion: %v", err)
	}
	if !bytes.Equal(finalBytes, payload) {
		t.Fatalf("replacement destination bytes = %q, want exact origin payload %q", finalBytes, payload)
	}

	record, err := store.GetDownload(queued.ID)
	if err != nil || record == nil {
		t.Fatalf("load completed replacement record %q: %#v (%v)", queued.ID, record, err)
	}
	marker := record.Artifact.ReplacementID
	if marker == "" {
		marker = terminal.Artifact.ReplacementID
	}
	if marker == "" {
		t.Fatalf("completed replacement record %q carries no replacement marker", queued.ID)
	}
	expectedBackupName := filepath.Base(surguiCollisionRecoveryCandidate(originalPath, queued.ID, marker))
	expectedBackupPath := filepath.Join(collisionDir, expectedBackupName)
	expectedBackupBytes, err := os.ReadFile(expectedBackupPath)
	if err != nil {
		t.Fatalf("read exact backup candidate %s derived from job %q and marker: %v", expectedBackupName, queued.ID, err)
	}
	if !bytes.Equal(expectedBackupBytes, originalBytes) {
		t.Fatalf("exact backup candidate %s bytes = %q, want original bytes %q", expectedBackupName, expectedBackupBytes, originalBytes)
	}

	entries, err := os.ReadDir(collisionDir)
	if err != nil {
		t.Fatalf("enumerate replacement destination directory: %v", err)
	}
	backupSiblings := make([]string, 0, 1)
	for _, entry := range entries {
		if entry.IsDir() || !strings.Contains(entry.Name(), backupInfix) {
			continue
		}
		backupSiblings = append(backupSiblings, entry.Name())
	}
	if len(backupSiblings) != 1 || backupSiblings[0] != expectedBackupName {
		t.Fatalf("want exactly one backup sibling %q derived from job %q and marker, found %v", expectedBackupName, queued.ID, backupSiblings)
	}

	workingPath := originalPath + types.IncompleteSuffix
	if _, err := os.Stat(workingPath); !os.IsNotExist(err) {
		t.Fatalf("completed replacement left a working reservation %s: %v", workingPath, err)
	}

	replayCode, replayRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
		t.Fatalf("replayed POST /collision-decision with action %q returned %d, want 404 or 410: %s", decisionAction, replayCode, replayRaw)
	}
	assertCollisionDecisionNoEcho(t, "replayed replacement decision", replayRaw, decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue)
}

func TestSurguiCollisionReplaceRejectsTargetChangedAfterPrompt(t *testing.T) {
	const (
		authToken         = "surgui-test-token-replace-target-changed-0123456789abcdef"
		secretHeaderName  = "X-Surgui-Synthetic-Replace-Target-Secret"
		secretHeaderValue = "surgui-synthetic-replace-target-header-not-a-real-credential"
		originAuthValue   = "Bearer surgui-synthetic-replace-target-origin-not-a-real-credential"
		decisionAction    = "replace"
		backupInfix       = ".surge-backup-"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload for the replace target-changed regression")
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionReplaceFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)

	collisionDir := t.TempDir()
	originalBytes := []byte("original sentinel bytes must survive a rejected replacement")
	originalPath := filepath.Join(collisionDir, surguiCollisionReplaceFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing replacement destination: %v", err)
	}

	collisionURL := origin.URL + "/replace-target-changed"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
		"headers": map[string]string{
			"Authorization":  originAuthValue,
			secretHeaderName: secretHeaderValue,
		},
	})
	if err != nil {
		t.Fatalf("marshal replace target-changed download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build replace target-changed download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download replace target-changed request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read replace target-changed download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download replace target-changed request returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode replace target-changed collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("replace target-changed collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("replace target-changed collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionReplaceFilename {
		t.Fatalf("replace target-changed collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionReplaceFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	afterCollisionBytes, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read existing destination after replacement collision: %v", err)
	}
	if !bytes.Equal(afterCollisionBytes, originalBytes) {
		t.Fatalf("existing destination changed after replacement collision: got %q, want %q", afterCollisionBytes, originalBytes)
	}

	retainedDir := t.TempDir()
	retainedPath := filepath.Join(retainedDir, surguiCollisionReplaceFilename)
	if err := os.Rename(originalPath, retainedPath); err != nil {
		t.Fatalf("atomically retain original destination outside the collision directory: %v", err)
	}
	changedBytes := []byte("different destination object that must not be treated as the prompted target")
	if err := os.WriteFile(originalPath, changedBytes, 0o600); err != nil {
		t.Fatalf("write changed replacement destination: %v", err)
	}

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal replace target-changed decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusConflict {
		t.Fatalf("POST /collision-decision with action %q after the target changed returned %d, want explicit 409 with sanitized status/error %q (not generic 400): %s", decisionAction, decisionCode, "target_changed", decisionRaw)
	}
	var rejected map[string]interface{}
	if err := json.Unmarshal(decisionRaw, &rejected); err != nil {
		t.Fatalf("decode target-changed replacement response %q: %v", decisionRaw, err)
	}
	statusValue, _ := rejected["status"].(string)
	errorValue, _ := rejected["error"].(string)
	if statusValue != "target_changed" && errorValue != "target_changed" {
		t.Fatalf("target-changed replacement response lacks sanitized status/error %q: %s", "target_changed", decisionRaw)
	}
	assertCollisionDecisionNoEcho(t, "target-changed replacement decision", decisionRaw, decisionID, collisionURL, originalPath, retainedPath, collisionDir, secretHeaderName, secretHeaderValue, originAuthValue)

	retainedAfter, err := os.ReadFile(retainedPath)
	if err != nil {
		t.Fatalf("read retained original after target-changed replacement rejection: %v", err)
	}
	if !bytes.Equal(retainedAfter, originalBytes) {
		t.Fatalf("retained original bytes = %q, want unchanged sentinel %q", retainedAfter, originalBytes)
	}
	changedAfter, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read changed destination after target-changed replacement rejection: %v", err)
	}
	if !bytes.Equal(changedAfter, changedBytes) {
		t.Fatalf("changed destination bytes = %q, want untouched changed object %q", changedAfter, changedBytes)
	}

	for _, record := range setup.pool.GetAll() {
		if record.URL == collisionURL || record.DestPath == originalPath || record.DestPath == retainedPath {
			t.Fatalf("target-changed replacement queued a transfer: %#v", record)
		}
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after target-changed replacement rejection: %v", err)
	}
	for _, record := range master.Downloads {
		if record.URL == collisionURL || record.DestPath == originalPath || record.DestPath == retainedPath {
			t.Fatalf("target-changed replacement persisted a transfer: %#v", record)
		}
	}
	entries, err := os.ReadDir(collisionDir)
	if err != nil {
		t.Fatalf("enumerate collision destination after target-changed rejection: %v", err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if strings.Contains(name, backupInfix) {
			t.Fatalf("target-changed replacement created a backup: %s", name)
		}
		if strings.HasSuffix(name, types.IncompleteSuffix) {
			t.Fatalf("target-changed replacement left a working reservation: %s", name)
		}
	}
}

func TestSurguiCollisionReplaceStopsIfTargetChangesDuringTransfer(t *testing.T) {
	const (
		authToken         = "surgui-test-token-replace-transfer-changed-0123456789abcdef"
		secretHeaderName  = "X-Surgui-Synthetic-Replace-Transfer-Secret"
		secretHeaderValue = "surgui-synthetic-replace-transfer-header-not-a-real-credential"
		originAuthValue   = "Bearer surgui-synthetic-replace-transfer-origin-not-a-real-credential"
		decisionAction    = "replace"
		backupInfix       = ".surge-backup-"
	)

	setup := setupSurguiCollisionAPI(t, t.TempDir())
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)
	client := daemon.Client()

	payload := []byte("origin payload that must remain only in the retained working download")
	downloadStarted := make(chan struct{})
	releaseDownload := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDownload) }) }
	var startedOnce sync.Once

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionReplaceFilename+`"`)
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}

		startedOnce.Do(func() { close(downloadStarted) })
		select {
		case <-releaseDownload:
		case <-r.Context().Done():
			return
		}

		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+surguiCollisionReplaceFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(origin.Close)
	t.Cleanup(release)

	collisionDir := t.TempDir()
	originalBytes := []byte("original sentinel bytes retained at the test-controlled path")
	originalPath := filepath.Join(collisionDir, surguiCollisionReplaceFilename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing replacement destination: %v", err)
	}

	collisionURL := origin.URL + "/replace-transfer-target-changed"
	downloadBody, err := json.Marshal(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
		"headers": map[string]string{
			"Authorization":  originAuthValue,
			secretHeaderName: secretHeaderValue,
		},
	})
	if err != nil {
		t.Fatalf("marshal replace transfer target-changed download request: %v", err)
	}
	downloadRequest, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(downloadBody))
	if err != nil {
		t.Fatalf("build replace transfer target-changed download request: %v", err)
	}
	downloadRequest.Header.Set("Content-Type", "application/json")
	downloadRequest.Header.Set("Authorization", "Bearer "+authToken)
	downloadResponse, err := client.Do(downloadRequest)
	if err != nil {
		t.Fatalf("POST /download replace transfer target-changed request: %v", err)
	}
	downloadRaw, err := io.ReadAll(downloadResponse.Body)
	_ = downloadResponse.Body.Close()
	if err != nil {
		t.Fatalf("read replace transfer target-changed download response: %v", err)
	}
	if downloadResponse.StatusCode != http.StatusConflict {
		t.Fatalf("POST /download replace transfer target-changed request returned %d, want 409: %s", downloadResponse.StatusCode, downloadRaw)
	}
	var collision struct {
		Status     string `json:"status"`
		DecisionID string `json:"decision_id"`
		Filename   string `json:"filename"`
	}
	if err := json.Unmarshal(downloadRaw, &collision); err != nil {
		t.Fatalf("decode replace transfer target-changed collision response %q: %v", downloadRaw, err)
	}
	if collision.Status != "collision" {
		t.Fatalf("replace transfer target-changed collision response status = %q, want %q: %s", collision.Status, "collision", downloadRaw)
	}
	if strings.TrimSpace(collision.DecisionID) == "" {
		t.Fatalf("replace transfer target-changed collision response decision_id is empty: %s", downloadRaw)
	}
	if collision.Filename != surguiCollisionReplaceFilename {
		t.Fatalf("replace transfer target-changed collision response filename = %q, want server-provided %q: %s", collision.Filename, surguiCollisionReplaceFilename, downloadRaw)
	}
	decisionID := collision.DecisionID
	t.Cleanup(func() {
		collisionDecisions.mu.Lock()
		delete(collisionDecisions.decisions, decisionID)
		collisionDecisions.mu.Unlock()
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
	if err != nil {
		t.Fatalf("subscribe to replace transfer target-changed terminal events: %v", err)
	}
	t.Cleanup(terminalCleanup)

	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      decisionAction,
	})
	if err != nil {
		t.Fatalf("marshal replace transfer target-changed decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusOK {
		t.Fatalf("POST /collision-decision with action %q returned %d, want 200 with status %q: %s", decisionAction, decisionCode, "queued", decisionRaw)
	}
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(decisionRaw, &queued); err != nil {
		t.Fatalf("decode replace transfer target-changed decision response %q: %v", decisionRaw, err)
	}
	if queued.Status != "queued" {
		t.Fatalf("replace transfer target-changed decision response status = %q, want %q: %s", queued.Status, "queued", decisionRaw)
	}
	if strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("replace transfer target-changed decision response id is empty: %s", decisionRaw)
	}
	if queued.Filename != surguiCollisionReplaceFilename {
		t.Fatalf("replace transfer target-changed decision response filename = %q, want original %q: %s", queued.Filename, surguiCollisionReplaceFilename, decisionRaw)
	}
	assertCollisionDecisionNoEcho(t, "replace transfer target-changed decision", decisionRaw, decisionID, collisionURL, secretHeaderName, secretHeaderValue, originAuthValue)
	if collisionDecisionPending(decisionID) {
		t.Fatalf("replace transfer target-changed decision %q remained pending after a successful decision", decisionID)
	}

	workingPath := originalPath + types.IncompleteSuffix
	if _, err := os.Stat(workingPath); err != nil {
		t.Fatalf("fixture: expected working reservation %s after queueing: %v", workingPath, err)
	}

	select {
	case <-downloadStarted:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the controlled replacement transfer to reach the origin server")
	}

	retainedDir := t.TempDir()
	retainedPath := filepath.Join(retainedDir, surguiCollisionReplaceFilename)
	if err := os.Rename(originalPath, retainedPath); err != nil {
		t.Fatalf("atomically retain original destination during the blocked transfer: %v", err)
	}
	changedBytes := []byte("different regular file written after the replacement was queued")
	if err := os.WriteFile(originalPath, changedBytes, 0o600); err != nil {
		t.Fatalf("write changed destination during the blocked transfer: %v", err)
	}

	release()

	terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
	if terminal.Type != types.EventError {
		t.Fatalf("target-changed replacement completed instead of failing: terminal event type = %d, want %d (%s); error type %T, error text %v", terminal.Type, types.EventError, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}

	changedAfter, err := os.ReadFile(originalPath)
	if err != nil {
		t.Fatalf("read changed destination after target-changed replacement failed: %v (terminal event type %s, error type %T, error text %v)", err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(changedAfter, changedBytes) {
		t.Fatalf("changed destination bytes = %q, want untouched changed object %q", changedAfter, changedBytes)
	}

	retainedAfter, err := os.ReadFile(retainedPath)
	if err != nil {
		t.Fatalf("read retained original after target-changed replacement failed: %v", err)
	}
	if !bytes.Equal(retainedAfter, originalBytes) {
		t.Fatalf("retained original bytes = %q, want unchanged sentinel %q", retainedAfter, originalBytes)
	}

	entries, err := os.ReadDir(collisionDir)
	if err != nil {
		t.Fatalf("enumerate collision destination after target-changed replacement failed: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.Contains(entry.Name(), backupInfix) {
			continue
		}
		contents, readErr := os.ReadFile(filepath.Join(collisionDir, entry.Name()))
		if readErr != nil {
			t.Fatalf("read replacement backup %s: %v", entry.Name(), readErr)
		}
		if bytes.Equal(contents, changedBytes) {
			t.Fatalf("target-changed replacement created a backup of the wrong object: %s", entry.Name())
		}
	}

	workingBytes, err := os.ReadFile(workingPath)
	if err != nil {
		t.Fatalf("expected failed target-changed replacement to retain working file %s: %v (terminal event type %s, error type %T, error text %v)", workingPath, err, types.EventTypeToString(terminal.Type), terminal.Err, terminal.Err)
	}
	if !bytes.Equal(workingBytes, payload) {
		t.Fatalf("retained working download = %q, want origin payload %q", workingBytes, payload)
	}
}

func TestSurguiCollisionReplacementTargetSnapshotRejectsSymlinkAndWorkingOnly(t *testing.T) {
	dir := t.TempDir()
	const filename = "surgui-collision-snapshot-target.bin"
	targetPath := filepath.Join(dir, filename)
	contents := []byte("replacement snapshot target contents")
	if err := os.WriteFile(targetPath, contents, 0o600); err != nil {
		t.Fatalf("seed snapshot target: %v", err)
	}

	snapshot := captureCollisionReplacementTarget(dir, filename, false)
	if snapshot == nil {
		t.Fatal("regular target was not captured")
	}
	unchanged := &pendingCollisionDecision{destinationPath: dir, filename: filename, replacementTarget: snapshot}
	if collisionReplacementTargetChanged(unchanged) {
		t.Fatal("unchanged regular target was reported as changed")
	}
	if captureCollisionReplacementTarget(dir, filename, true) != nil {
		t.Fatal("active target should be unavailable for replacement")
	}

	if err := os.Remove(targetPath); err != nil {
		t.Fatalf("remove snapshot target: %v", err)
	}
	workingPath := targetPath + types.IncompleteSuffix
	if err := os.WriteFile(workingPath, []byte("working bytes"), 0o600); err != nil {
		t.Fatalf("seed working-only snapshot: %v", err)
	}
	if captureCollisionReplacementTarget(dir, filename, false) != nil {
		t.Fatal("working-only target should be unavailable for replacement")
	}
	workingOnly := &pendingCollisionDecision{destinationPath: dir, filename: filename}
	if !collisionReplacementTargetChanged(workingOnly) {
		t.Fatal("unavailable working-only target was not reported as changed")
	}
	if err := os.Remove(workingPath); err != nil {
		t.Fatalf("remove working-only snapshot: %v", err)
	}

	realPath := filepath.Join(dir, "surgui-collision-snapshot-real.bin")
	if err := os.WriteFile(realPath, contents, 0o600); err != nil {
		t.Fatalf("seed symlink target: %v", err)
	}
	if err := os.Symlink(realPath, targetPath); err != nil {
		t.Skipf("symlink unavailable on this host: %v", err)
	}
	if captureCollisionReplacementTarget(dir, filename, false) != nil {
		t.Fatal("symlink target should be unavailable for replacement")
	}
	symlinkOnly := &pendingCollisionDecision{destinationPath: dir, filename: filename}
	if !collisionReplacementTargetChanged(symlinkOnly) {
		t.Fatal("unavailable symlink target was not reported as changed")
	}
}

func surguiCollisionRecoveryManifestPath(destination, jobID, marker string) string {
	sum := sha256.Sum256([]byte(jobID + "\x00" + marker))
	return filepath.Join(filepath.Dir(destination), ".surge-recovery-"+hex.EncodeToString(sum[:]))
}

func surguiCollisionRecoveryCandidate(destination, jobID, marker string) string {
	sum := sha256.Sum256([]byte(jobID + "\x00" + marker))
	return destination + ".surge-backup-" + hex.EncodeToString(sum[:])
}

func seedSurguiCollisionRecoveryRecord(t *testing.T, jobID, destination, marker string) {
	t.Helper()
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:       jobID,
		URL:      "https://example.invalid/surgui-recovery",
		URLHash:  store.URLHash("https://example.invalid/surgui-recovery"),
		DestPath: destination,
		Filename: filepath.Base(destination),
		Status:   "completed",
		Artifact: types.ArtifactPolicy{OnExists: "replace", ReplacementID: marker},
	}); err != nil {
		t.Fatalf("seed recovery store record: %v", err)
	}
}

func writeSurguiCollisionRecoveryManifest(t *testing.T, destination, jobID, marker string) string {
	t.Helper()
	createdAt := time.Now().UTC()
	manifestPath := surguiCollisionRecoveryManifestPath(destination, jobID, marker)
	body := []byte(`{"version":1,"created_at":"` + createdAt.Format(time.RFC3339Nano) + `"}`)
	if err := os.WriteFile(manifestPath, body, 0o600); err != nil {
		t.Fatalf("write recovery manifest: %v", err)
	}
	if err := store.PutReplacementRecovery(&store.ReplacementRecoveryRecord{
		Version:     1,
		JobID:       jobID,
		Destination: destination,
		Working:     destination + types.IncompleteSuffix,
		Candidate:   surguiCollisionRecoveryCandidate(destination, jobID, marker),
		Manifest:    manifestPath,
		CreatedAt:   createdAt,
	}); err != nil {
		t.Fatalf("write durable recovery mapping: %v", err)
	}
	return manifestPath
}

func getSurguiCollisionRecovery(t *testing.T, daemon *httptest.Server, authToken, method, target string) (int, []byte) {
	t.Helper()
	request, err := http.NewRequest(method, daemon.URL+target, nil)
	if err != nil {
		t.Fatalf("build %s %s request: %v", method, target, err)
	}
	if authToken != "" {
		request.Header.Set("Authorization", "Bearer "+authToken)
	}
	response, err := daemon.Client().Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, target, err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s %s response: %v", method, target, err)
	}
	return response.StatusCode, raw
}

func TestSurguiCollisionRecoveryLookupRejectsUnauthorized(t *testing.T) {
	const (
		authToken = "surgui-test-token-recovery-unauthorized-0123456789abcdef"
		jobID     = "recovery-unauthorized-job"
		marker    = "recovery-unauthorized-marker"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(destination, []byte("destination bytes"), 0o600); err != nil {
		t.Fatalf("seed destination: %v", err)
	}
	seedSurguiCollisionRecoveryRecord(t, jobID, destination, marker)
	writeSurguiCollisionRecoveryManifest(t, destination, jobID, marker)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	target := "/collision-recovery?id=" + jobID
	for _, tc := range []struct {
		name  string
		token string
	}{
		{name: "missing", token: ""},
		{name: "wrong", token: "surgui-test-token-recovery-wrong-0123456789abcdef"},
	} {
		code, raw := getSurguiCollisionRecovery(t, daemon, tc.token, http.MethodGet, target)
		if code != http.StatusUnauthorized && code != http.StatusForbidden {
			t.Fatalf("%s auth GET /collision-recovery returned %d, want 401 or 403: %s", tc.name, code, raw)
		}
		assertCollisionDecisionNoEcho(t, tc.name+" auth recovery", raw, dir, destination, marker, jobID)
	}
	if data, err := os.ReadFile(destination); err != nil || string(data) != "destination bytes" {
		t.Fatalf("unauthorized lookup mutated the destination: %q %v", data, err)
	}
}

func TestSurguiCollisionRecoveryLookupRejectsWrongMethod(t *testing.T) {
	const (
		authToken = "surgui-test-token-recovery-method-0123456789abcdef"
		jobID     = "recovery-method-job"
		marker    = "recovery-method-marker"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	seedSurguiCollisionRecoveryRecord(t, jobID, destination, marker)
	writeSurguiCollisionRecoveryManifest(t, destination, jobID, marker)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	target := "/collision-recovery?id=" + jobID
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		code, raw := getSurguiCollisionRecovery(t, daemon, authToken, method, target)
		if code != http.StatusMethodNotAllowed {
			t.Fatalf("%s /collision-recovery returned %d, want 405: %s", method, code, raw)
		}
		assertCollisionDecisionNoEcho(t, method+" recovery", raw, dir, destination, marker)
	}
}

func TestSurguiCollisionRecoveryLookupReturnsBasenamesOnly(t *testing.T) {
	const (
		authToken = "surgui-test-token-recovery-basename-0123456789abcdef"
		jobID     = "recovery-basename-job"
		marker    = "recovery-basename-marker"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	working := destination + types.IncompleteSuffix
	candidate := surguiCollisionRecoveryCandidate(destination, jobID, marker)
	for path, contents := range map[string]string{
		destination: "destination bytes",
		working:     "working bytes",
		candidate:   "candidate bytes",
	} {
		if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
			t.Fatalf("seed %s: %v", path, err)
		}
	}
	seedSurguiCollisionRecoveryRecord(t, jobID, destination, marker)
	writeSurguiCollisionRecoveryManifest(t, destination, jobID, marker)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	code, raw := getSurguiCollisionRecovery(t, daemon, authToken, http.MethodGet, "/collision-recovery?id="+jobID)
	if code != http.StatusOK {
		t.Fatalf("GET /collision-recovery returned %d, want 200: %s", code, raw)
	}
	var payload map[string]interface{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode recovery response: %v: %s", err, raw)
	}
	if payload["status"] != "recovery_record_present" {
		t.Fatalf("status = %v, want fixed availability marker", payload["status"])
	}
	if payload["ownership_verified"] != false {
		t.Fatalf("ownership_verified = %v, want false", payload["ownership_verified"])
	}
	for _, key := range []string{"manifest_present", "destination_present", "working_present", "candidate_present"} {
		if payload[key] != true {
			t.Fatalf("%s = %v, want true", key, payload[key])
		}
	}
	if payload["destination_name"] != filepath.Base(destination) ||
		payload["working_name"] != filepath.Base(working) ||
		payload["candidate_name"] != filepath.Base(candidate) {
		t.Fatalf("basenames = %#v, want %q %q %q", payload, filepath.Base(destination), filepath.Base(working), filepath.Base(candidate))
	}
	assertCollisionDecisionNoEcho(t, "basename recovery", raw, dir, jobID, marker, destination, working, candidate)
	if data, err := os.ReadFile(destination); err != nil || string(data) != "destination bytes" {
		t.Fatalf("lookup mutated destination: %q %v", data, err)
	}
}

func TestSurguiCollisionRecoveryLookupMissingOrTamperedIsGeneric(t *testing.T) {
	const (
		authToken = "surgui-test-token-recovery-generic-0123456789abcdef"
		jobID     = "recovery-generic-job"
		marker    = "recovery-generic-marker"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(destination, []byte("destination bytes"), 0o600); err != nil {
		t.Fatalf("seed destination: %v", err)
	}
	seedSurguiCollisionRecoveryRecord(t, jobID, destination, marker)
	manifestPath := writeSurguiCollisionRecoveryManifest(t, destination, jobID, marker)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	code, raw := getSurguiCollisionRecovery(t, daemon, authToken, http.MethodGet, "/collision-recovery?id=missing-recovery-job")
	if code != http.StatusNotFound {
		t.Fatalf("missing recovery record returned %d, want 404: %s", code, raw)
	}
	assertCollisionDecisionNoEcho(t, "missing recovery", raw, dir, destination, marker)

	if err := os.WriteFile(manifestPath, []byte(`{"version":1,"created_at":"not-a-time","destination":"../escape"}`), 0o600); err != nil {
		t.Fatalf("tamper manifest: %v", err)
	}
	code, raw = getSurguiCollisionRecovery(t, daemon, authToken, http.MethodGet, "/collision-recovery?id="+jobID)
	if code != http.StatusNotFound {
		t.Fatalf("tampered recovery record returned %d, want generic 404: %s", code, raw)
	}
	assertCollisionDecisionNoEcho(t, "tampered recovery", raw, dir, destination, marker, manifestPath)

	code, raw = getSurguiCollisionRecovery(t, daemon, authToken, http.MethodGet, "/collision-recovery")
	if code != http.StatusBadRequest {
		t.Fatalf("missing id returned %d, want 400: %s", code, raw)
	}
	if data, err := os.ReadFile(destination); err != nil || string(data) != "destination bytes" {
		t.Fatalf("lookup mutated destination: %q %v", data, err)
	}
}

func TestSurguiCollisionRecoveryLookupAfterRestart(t *testing.T) {
	const (
		authToken = "surgui-test-token-recovery-restart-0123456789abcdef"
		jobID     = "recovery-restart-job"
		marker    = "recovery-restart-marker"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(destination, []byte("destination bytes"), 0o600); err != nil {
		t.Fatalf("seed destination: %v", err)
	}
	seedSurguiCollisionRecoveryRecord(t, jobID, destination, marker)
	writeSurguiCollisionRecoveryManifest(t, destination, jobID, marker)
	if err := store.DeleteState(jobID); err != nil {
		t.Fatalf("remove actual download record before restart: %v", err)
	}
	if record, err := store.GetDownload(jobID); err != nil || record != nil {
		t.Fatalf("download record before restart = %#v (%v), want nil", record, err)
	}

	stateDB := filepath.Join(config.GetStateDir(), "surge.db")
	store.CloseDB()
	store.Configure(stateDB)
	t.Cleanup(store.CloseDB)

	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(daemon.Close)

	code, raw := getSurguiCollisionRecovery(t, daemon, authToken, http.MethodGet, "/collision-recovery?id="+jobID)
	if code != http.StatusOK {
		t.Fatalf("after-restart GET /collision-recovery returned %d, want 200 from persisted store: %s", code, raw)
	}
	var payload map[string]interface{}
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode after-restart recovery response: %v: %s", err, raw)
	}
	if payload["destination_name"] != filepath.Base(destination) || payload["manifest_present"] != true {
		t.Fatalf("after-restart payload = %#v, want basename %q with manifest present", payload, filepath.Base(destination))
	}
	assertCollisionDecisionNoEcho(t, "after-restart recovery", raw, dir, jobID, marker, destination)
}

const (
	surguiCollisionCompletedHistoryFilename = "surgui-completed-history.bin"
	surguiCollisionCompletedHistoryNumbered = "surgui-completed-history (1).bin"
	surguiCollisionActiveDuplicateFilename  = "surgui-active-duplicate.bin"
	surguiCollisionStaleHistoryFilename     = "surgui-stale-downloading-history.bin"
	surguiCollisionStaleHistoryNumbered     = "surgui-stale-downloading-history (1).bin"
)

type surguiCollisionCompletedFixture struct {
	setup           *surguiCollisionAPISetup
	daemon          *httptest.Server
	authToken       string
	dir             string
	filename        string
	originalPath    string
	originalBytes   []byte
	newPayload      []byte
	historyID       string
	historyURL      string
	requestURL      string
	origin          *httptest.Server
	originDownloads *atomic.Int32
}

func closeSurguiCollisionTestServer(t *testing.T, server *httptest.Server) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		server.Close()
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Errorf("timed out closing test server")
	}
}

func postSurguiManagedCollisionAdd(t *testing.T, daemon *httptest.Server, authToken, rawURL string, skipDuplicateWarning bool) (int, []byte) {
	t.Helper()
	fields := map[string]interface{}{
		"url":              rawURL,
		"skip_approval":    false,
		"collision_policy": "ask",
	}
	if skipDuplicateWarning {
		fields["skip_duplicate_warning"] = true
	}
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("marshal managed collision request: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, daemon.URL+"/download", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build managed collision request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+authToken)
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("POST managed collision request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read managed collision response: %v", err)
	}
	return response.StatusCode, raw
}

func postSurguiCollisionDecisionAction(t *testing.T, daemon *httptest.Server, authToken, decisionID, action string) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      action,
	})
	if err != nil {
		t.Fatalf("marshal collision decision request: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, daemon.URL+"/collision-decision", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build collision decision request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	if authToken != "" {
		request.Header.Set("Authorization", "Bearer "+authToken)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s /collision-decision: %v", http.MethodPost, err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read collision decision response: %v", err)
	}
	return response.StatusCode, raw
}

func newSurguiCollisionBoundedOrigin(t *testing.T, filename string, payload []byte) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var actualDownloads atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		if r.Header.Get("Range") == "" {
			actualDownloads.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, origin) })
	return origin, &actualDownloads
}

func setupSurguiCollisionCompletedFixture(t *testing.T, sameURL, warnOnDuplicate bool) *surguiCollisionCompletedFixture {
	t.Helper()
	const authToken = "surgui-test-token-completed-history-0123456789abcdef"
	filename := surguiCollisionCompletedHistoryFilename
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = warnOnDuplicate
		settings.Extension.ExtensionPrompt.Value = false
	})
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	identity := "same-url"
	if !sameURL {
		identity = "different-url"
	}
	historyID := "surgui-completed-history-" + identity + "-warn-" + strconv.FormatBool(warnOnDuplicate)
	originalBytes := []byte("existing completed destination bytes " + identity + " warn=" + strconv.FormatBool(warnOnDuplicate))
	newPayload := []byte("second managed download exact payload after completed history " + identity + " warn=" + strconv.FormatBool(warnOnDuplicate))
	originalPath := filepath.Join(dir, filename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing completed destination: %v", err)
	}

	origin, originDownloads := newSurguiCollisionBoundedOrigin(t, filename, newPayload)
	historyURL := origin.URL + "/completed-history-original"
	requestURL := historyURL
	if !sameURL {
		requestURL = origin.URL + "/completed-history-second-url"
	}
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:          historyID,
		URL:         historyURL,
		URLHash:     store.URLHash(historyURL),
		Filename:    filename,
		OutputPath:  dir,
		DestPath:    originalPath,
		Status:      "completed",
		Downloaded:  int64(len(originalBytes)),
		TotalSize:   int64(len(originalBytes)),
		CompletedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed completed history record: %v", err)
	}
	if exists, err := store.CheckDownloadExists(historyURL); err != nil || !exists {
		t.Fatalf("fixture: completed history for %q was not persisted: exists=%v err=%v", historyURL, exists, err)
	}
	if !sameURL {
		if exists, err := store.CheckDownloadExists(requestURL); err != nil || exists {
			t.Fatalf("fixture: second URL %q unexpectedly matches completed history: exists=%v err=%v", requestURL, exists, err)
		}
	}

	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })
	return &surguiCollisionCompletedFixture{
		setup:           setup,
		daemon:          daemon,
		authToken:       authToken,
		dir:             dir,
		filename:        filename,
		originalPath:    originalPath,
		originalBytes:   originalBytes,
		newPayload:      newPayload,
		historyID:       historyID,
		historyURL:      historyURL,
		requestURL:      requestURL,
		origin:          origin,
		originDownloads: originDownloads,
	}
}

func assertSurguiCollisionCompletedHistoryRow(t *testing.T, fixture *surguiCollisionCompletedFixture) {
	t.Helper()
	record, err := store.GetDownload(fixture.historyID)
	if err != nil || record == nil {
		t.Fatalf("completed history row %q = %#v, want present (err=%v)", fixture.historyID, record, err)
	}
	if record.Status != "completed" ||
		record.URL != fixture.historyURL ||
		record.DestPath != fixture.originalPath ||
		record.Filename != fixture.filename ||
		record.OutputPath != fixture.dir ||
		record.Downloaded != int64(len(fixture.originalBytes)) ||
		record.TotalSize != int64(len(fixture.originalBytes)) ||
		record.CompletedAt <= 0 {
		t.Fatalf("completed history row changed: %#v", record)
	}
}

type surguiCollisionStaleHistoryFixture struct {
	setup           *surguiCollisionAPISetup
	daemon          *httptest.Server
	authToken       string
	dir             string
	filename        string
	originalPath    string
	originalBytes   []byte
	newPayload      []byte
	requestURL      string
	origin          *httptest.Server
	originDownloads *atomic.Int32
	completedRow    *types.DownloadRecord
	staleRow        *types.DownloadRecord
	retainedRows    []*types.DownloadRecord
}

func setupSurguiCollisionStaleHistoryFixture(t *testing.T, includeCompleted, warnOnDuplicate bool) *surguiCollisionStaleHistoryFixture {
	t.Helper()
	const authToken = "surgui-test-token-stale-downloading-0123456789abcdef"
	filename := surguiCollisionStaleHistoryFilename
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = warnOnDuplicate
		settings.Extension.ExtensionPrompt.Value = false
	})
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	originalBytes := []byte("existing destination bytes retained for stale downloading row warn=" + strconv.FormatBool(warnOnDuplicate))
	newPayload := []byte("numbered download_anyway payload after stale downloading row warn=" + strconv.FormatBool(warnOnDuplicate))
	originalPath := filepath.Join(dir, filename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed existing destination for stale history: %v", err)
	}

	origin, originDownloads := newSurguiCollisionBoundedOrigin(t, filename, newPayload)
	requestURL := origin.URL + "/stale-downloading-history-same-url"
	fixture := &surguiCollisionStaleHistoryFixture{
		setup:           setup,
		authToken:       authToken,
		dir:             dir,
		filename:        filename,
		originalPath:    originalPath,
		originalBytes:   originalBytes,
		newPayload:      newPayload,
		requestURL:      requestURL,
		origin:          origin,
		originDownloads: originDownloads,
	}

	completedID := "surgui-stale-history-completed-" + strconv.FormatBool(warnOnDuplicate)
	if includeCompleted {
		if err := store.AddToMasterList(types.DownloadRecord{
			ID:          completedID,
			URL:         requestURL,
			URLHash:     store.URLHash(requestURL),
			Filename:    filename,
			OutputPath:  dir,
			DestPath:    originalPath,
			Status:      "completed",
			Downloaded:  int64(len(originalBytes)),
			TotalSize:   int64(len(originalBytes)),
			CreatedAt:   1700000000,
			CompletedAt: 1700000100,
		}); err != nil {
			t.Fatalf("seed retained completed history record: %v", err)
		}
	}
	staleID := "surgui-stale-history-downloading-" + strconv.FormatBool(warnOnDuplicate)
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:         staleID,
		URL:        requestURL,
		URLHash:    store.URLHash(requestURL),
		Filename:   filename,
		OutputPath: dir,
		DestPath:   originalPath,
		Status:     "downloading",
		Downloaded: 17,
		TotalSize:  4096,
		CreatedAt:  1700000200,
	}); err != nil {
		t.Fatalf("seed stale persisted downloading record: %v", err)
	}

	loadRetained := func(id, label string) *types.DownloadRecord {
		record, err := store.GetDownload(id)
		if err != nil || record == nil {
			t.Fatalf("fixture: retained %s row %q was not persisted: record=%#v err=%v", label, id, record, err)
		}
		return record
	}
	if includeCompleted {
		fixture.completedRow = loadRetained(completedID, "completed history")
		fixture.retainedRows = append(fixture.retainedRows, fixture.completedRow)
	}
	fixture.staleRow = loadRetained(staleID, "stale downloading")
	fixture.retainedRows = append(fixture.retainedRows, fixture.staleRow)

	if exists, err := store.CheckDownloadExists(requestURL); err != nil || !exists {
		t.Fatalf("fixture: persisted history for %q was not found: exists=%v err=%v", requestURL, exists, err)
	}

	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })
	fixture.daemon = daemon
	return fixture
}

func assertSurguiCollisionRetainedHistoryRows(t *testing.T, fixture *surguiCollisionStaleHistoryFixture, additionalRows int) {
	t.Helper()
	for _, want := range fixture.retainedRows {
		got, err := store.GetDownload(want.ID)
		if err != nil || got == nil {
			t.Fatalf("retained historical row %q = %#v (err=%v), want present unchanged", want.ID, got, err)
		}
		if !reflect.DeepEqual(*got, *want) {
			t.Fatalf("retained historical row %q changed:\n got=%#v\nwant=%#v", want.ID, *got, *want)
		}
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list for retained history check: %v", err)
	}
	if len(master.Downloads) != len(fixture.retainedRows)+additionalRows {
		t.Fatalf("master list has %d rows, want %d retained + %d additional: %#v", len(master.Downloads), len(fixture.retainedRows), additionalRows, master.Downloads)
	}
}

func assertSurguiCollisionHistoryIDs(t *testing.T, setup *surguiCollisionAPISetup, wantIDs ...string) {
	t.Helper()
	history, err := setup.service.History()
	if err != nil {
		t.Fatalf("load completed history: %v", err)
	}
	if len(history) != len(wantIDs) {
		t.Fatalf("completed history has %d row(s), want %d: %#v", len(history), len(wantIDs), history)
	}
	gotIDs := make(map[string]bool, len(history))
	for _, record := range history {
		gotIDs[record.ID] = true
	}
	for _, id := range wantIDs {
		if !gotIDs[id] {
			t.Fatalf("completed history lacks %q: %#v", id, history)
		}
	}
}

func assertSurguiCollisionDirFiles(t *testing.T, dir string, want ...string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate directory %s: %v", dir, err)
	}
	if len(entries) != len(want) {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("directory %s entries = %v, want exactly %v", dir, names, want)
	}
	expected := make(map[string]int, len(want))
	for _, name := range want {
		expected[name]++
	}
	for _, entry := range entries {
		if entry.IsDir() {
			t.Fatalf("directory %s contains unexpected directory %s", dir, entry.Name())
		}
		if expected[entry.Name()] != 1 {
			t.Fatalf("directory %s contains unexpected entry %s, want exactly %v", dir, entry.Name(), want)
		}
		expected[entry.Name()]--
	}
}

func waitSurguiCollisionDownloadStatus(t *testing.T, id, want string) *types.DownloadRecord {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var last *types.DownloadRecord
	var lastErr error
	for {
		record, err := store.GetDownload(id)
		last, lastErr = record, err
		if err == nil && record != nil && record.Status == want {
			return record
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for download %q status %q: record=%#v err=%v", id, want, last, lastErr)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitSurguiCollisionWorkingPrefix(t *testing.T, path string, prefix []byte) []byte {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		data, err := os.ReadFile(path)
		if err == nil && len(data) >= len(prefix) && bytes.Equal(data[:len(prefix)], prefix) {
			return append([]byte(nil), data...)
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for working file %s prefix %q (len=%d err=%v)", path, prefix, len(data), err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func surguiCollisionPendingDecisionCount() int {
	collisionDecisions.mu.Lock()
	defer collisionDecisions.mu.Unlock()
	return len(collisionDecisions.decisions)
}

type surguiCollisionHeldOrigin struct {
	server             *httptest.Server
	started            chan struct{}
	releaseCh          chan struct{}
	releaseOnce        sync.Once
	actualRequests     atomic.Int32
	activeTransfers    atomic.Int32
	maxActiveTransfers atomic.Int32
	payload            []byte
	prefix             []byte
}

func (o *surguiCollisionHeldOrigin) release() {
	o.releaseOnce.Do(func() { close(o.releaseCh) })
}

func newSurguiCollisionHeldOrigin(t *testing.T, filename string, payload []byte) *surguiCollisionHeldOrigin {
	t.Helper()
	if len(payload) < 2 {
		t.Fatal("held origin payload must have at least two bytes")
	}
	o := &surguiCollisionHeldOrigin{
		started:   make(chan struct{}),
		releaseCh: make(chan struct{}),
		payload:   append([]byte(nil), payload...),
		prefix:    append([]byte(nil), payload[:len(payload)/2]...),
	}
	var startedOnce sync.Once
	writeHeaders := func(w http.ResponseWriter) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+filename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(o.payload)))
	}
	o.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.Header.Get("Range") != "" {
			writeHeaders(w)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(o.payload)
			return
		}
		o.actualRequests.Add(1)
		active := o.activeTransfers.Add(1)
		defer o.activeTransfers.Add(-1)
		for {
			maxActive := o.maxActiveTransfers.Load()
			if active <= maxActive || o.maxActiveTransfers.CompareAndSwap(maxActive, active) {
				break
			}
		}
		writeHeaders(w)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(o.prefix)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		startedOnce.Do(func() { close(o.started) })
		timer := time.NewTimer(20 * time.Second)
		defer timer.Stop()
		select {
		case <-o.releaseCh:
		case <-r.Context().Done():
			return
		case <-timer.C:
			return
		}
		_, _ = w.Write(o.payload[len(o.prefix):])
	}))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, o.server) })
	t.Cleanup(o.release)
	return o
}

func TestSurguiCollisionCompletedHistoryDownloadAnyway(t *testing.T) {
	cases := []struct {
		name            string
		sameURL         bool
		warnOnDuplicate bool
	}{
		{name: "same_url_warn_on_duplicate_true", sameURL: true, warnOnDuplicate: true},
		{name: "same_url_warn_on_duplicate_false", sameURL: true, warnOnDuplicate: false},
		{name: "different_url_same_filename_warn_on_duplicate_true", sameURL: false, warnOnDuplicate: true},
		{name: "different_url_same_filename_warn_on_duplicate_false", sameURL: false, warnOnDuplicate: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiCollisionCompletedFixture(t, tc.sameURL, tc.warnOnDuplicate)
			code, raw := postSurguiManagedCollisionAdd(t, fixture.daemon, fixture.authToken, fixture.requestURL, false)
			if code != http.StatusConflict {
				t.Fatalf("POST /download completed-history collision returned %d, want 409: %s", code, raw)
			}
			decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
			t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
			if resolvedName != fixture.filename {
				t.Fatalf("collision filename = %q, want %q: %s", resolvedName, fixture.filename, raw)
			}
			if !collisionDecisionPending(decisionID) {
				t.Fatalf("collision decision %q was not pending after the prompt", decisionID)
			}
			originalAfterPrompt, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfterPrompt, fixture.originalBytes) {
				t.Fatalf("original destination changed after collision prompt: %q %v", originalAfterPrompt, err)
			}
			if got := fixture.originDownloads.Load(); got != 0 {
				t.Fatalf("collision prompt started %d origin download(s), want 0", got)
			}
			assertSurguiCollisionCompletedHistoryRow(t, fixture)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			terminalStream, terminalCleanup, err := fixture.setup.service.StreamEvents(ctx)
			if err != nil {
				t.Fatalf("subscribe to completed-history events: %v", err)
			}
			t.Cleanup(terminalCleanup)

			decisionCode, decisionRaw := postSurguiCollisionDecisionAction(t, fixture.daemon, fixture.authToken, decisionID, "download_anyway")
			if decisionCode != http.StatusOK {
				t.Fatalf("POST /collision-decision download_anyway returned %d, want 200: %s", decisionCode, decisionRaw)
			}
			var queued struct {
				Status   string `json:"status"`
				ID       string `json:"id"`
				Filename string `json:"filename"`
			}
			if err := json.Unmarshal(decisionRaw, &queued); err != nil {
				t.Fatalf("decode download_anyway response %q: %v", decisionRaw, err)
			}
			if queued.Status != "queued" || strings.TrimSpace(queued.ID) == "" || queued.ID == fixture.historyID {
				t.Fatalf("download_anyway response = %#v, want queued with a new id", queued)
			}
			if queued.Filename != surguiCollisionCompletedHistoryNumbered {
				t.Fatalf("download_anyway filename = %q, want %q", queued.Filename, surguiCollisionCompletedHistoryNumbered)
			}
			if collisionDecisionPending(decisionID) {
				t.Fatalf("download_anyway decision %q remained pending", decisionID)
			}

			terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
			if terminal.Type != types.EventComplete {
				t.Fatalf("download_anyway terminal event type = %d, want %d (%s); err=%v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err)
			}
			numberedPath := filepath.Join(fixture.dir, surguiCollisionCompletedHistoryNumbered)
			numberedBytes, err := os.ReadFile(numberedPath)
			if err != nil || !bytes.Equal(numberedBytes, fixture.newPayload) {
				t.Fatalf("numbered second download bytes = %q (err=%v), want exact %q", numberedBytes, err, fixture.newPayload)
			}
			originalAfter, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfter, fixture.originalBytes) {
				t.Fatalf("original destination changed after download_anyway completion: %q %v", originalAfter, err)
			}
			assertSurguiCollisionCompletedHistoryRow(t, fixture)
			assertSurguiCollisionDirFiles(t, fixture.dir, fixture.filename, surguiCollisionCompletedHistoryNumbered)

			record := waitSurguiCollisionDownloadStatus(t, queued.ID, "completed")
			if record.URL != fixture.requestURL || record.Filename != surguiCollisionCompletedHistoryNumbered ||
				record.DestPath != numberedPath || record.Downloaded != int64(len(fixture.newPayload)) ||
				record.TotalSize != int64(len(fixture.newPayload)) {
				t.Fatalf("completed second record = %#v", record)
			}
			master, err := store.LoadMasterList()
			if err != nil {
				t.Fatalf("load master list after download_anyway: %v", err)
			}
			if len(master.Downloads) != 2 {
				t.Fatalf("master list has %d rows, want historical + second: %#v", len(master.Downloads), master.Downloads)
			}
			if got := len(fixture.setup.pool.GetAll()); got != 0 {
				t.Fatalf("pool retained %d record(s) after download_anyway completion", got)
			}
			if got := fixture.originDownloads.Load(); got != 1 {
				t.Fatalf("download_anyway made %d origin download(s), want exactly 1", got)
			}
		})
	}
}

func TestSurguiCollisionStalePersistedDownloadingRowDownloadAnyway(t *testing.T) {
	cases := []struct {
		name             string
		includeCompleted bool
		warnOnDuplicate  bool
	}{
		{name: "completed_and_stale_downloading_same_url_warn_true", includeCompleted: true, warnOnDuplicate: true},
		{name: "completed_and_stale_downloading_same_url_warn_false", includeCompleted: true, warnOnDuplicate: false},
		{name: "stale_downloading_only_same_url_warn_true", includeCompleted: false, warnOnDuplicate: true},
		{name: "stale_downloading_only_same_url_warn_false", includeCompleted: false, warnOnDuplicate: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiCollisionStaleHistoryFixture(t, tc.includeCompleted, tc.warnOnDuplicate)
			if fixture.staleRow.Status != "downloading" || fixture.staleRow.URL != fixture.requestURL {
				t.Fatalf("fixture stale persisted row = %#v, want downloading for %q", fixture.staleRow, fixture.requestURL)
			}
			if got := fixture.setup.pool.ActiveCount(); got != 0 {
				t.Fatalf("fixture active pool count = %d, want 0 (no active transfer or finalization)", got)
			}
			if poolRows := fixture.setup.pool.GetAll(); len(poolRows) != 0 {
				t.Fatalf("fixture active pool = %#v, want empty (no active transfer or finalization)", poolRows)
			}
			assertSurguiCollisionRetainedHistoryRows(t, fixture, 0)
			wantHistoryBefore := []string(nil)
			if fixture.completedRow != nil {
				wantHistoryBefore = append(wantHistoryBefore, fixture.completedRow.ID)
			}
			assertSurguiCollisionHistoryIDs(t, fixture.setup, wantHistoryBefore...)

			code, raw := postSurguiManagedCollisionAdd(t, fixture.daemon, fixture.authToken, fixture.requestURL, false)
			if bytes.Contains(raw, []byte("Download rejected: Duplicate download detected (Headless mode)")) {
				t.Fatalf("stale persisted downloading row caused misleading active duplicate rejection: %d %s", code, raw)
			}
			if code != http.StatusConflict {
				t.Fatalf("POST /download with stale persisted downloading row returned %d, want 409 collision prompt: %s", code, raw)
			}
			decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
			t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
			if resolvedName != fixture.filename {
				t.Fatalf("collision filename = %q, want %q: %s", resolvedName, fixture.filename, raw)
			}
			if !collisionDecisionPending(decisionID) {
				t.Fatalf("collision decision %q was not pending after the prompt", decisionID)
			}
			originalAfterPrompt, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfterPrompt, fixture.originalBytes) {
				t.Fatalf("original destination changed after collision prompt: %q %v", originalAfterPrompt, err)
			}
			if got := fixture.originDownloads.Load(); got != 0 {
				t.Fatalf("collision prompt started %d origin download(s), want 0", got)
			}
			if got := fixture.setup.pool.ActiveCount(); got != 0 {
				t.Fatalf("stale persisted row activated pool count %d during collision prompt, want 0", got)
			}
			assertSurguiCollisionRetainedHistoryRows(t, fixture, 0)
			assertSurguiCollisionHistoryIDs(t, fixture.setup, wantHistoryBefore...)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			terminalStream, terminalCleanup, err := fixture.setup.service.StreamEvents(ctx)
			if err != nil {
				t.Fatalf("subscribe to stale-history events: %v", err)
			}
			t.Cleanup(terminalCleanup)

			decisionCode, decisionRaw := postSurguiCollisionDecisionAction(t, fixture.daemon, fixture.authToken, decisionID, "download_anyway")
			if decisionCode != http.StatusOK {
				t.Fatalf("POST /collision-decision download_anyway returned %d, want 200: %s", decisionCode, decisionRaw)
			}
			var queued struct {
				Status   string `json:"status"`
				ID       string `json:"id"`
				Filename string `json:"filename"`
			}
			if err := json.Unmarshal(decisionRaw, &queued); err != nil {
				t.Fatalf("decode download_anyway response %q: %v", decisionRaw, err)
			}
			if queued.Status != "queued" || strings.TrimSpace(queued.ID) == "" ||
				queued.ID == fixture.staleRow.ID || (fixture.completedRow != nil && queued.ID == fixture.completedRow.ID) {
				t.Fatalf("download_anyway response = %#v, want queued with a new id", queued)
			}
			if queued.Filename != surguiCollisionStaleHistoryNumbered {
				t.Fatalf("download_anyway filename = %q, want %q", queued.Filename, surguiCollisionStaleHistoryNumbered)
			}
			if collisionDecisionPending(decisionID) {
				t.Fatalf("download_anyway decision %q remained pending", decisionID)
			}

			terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
			if terminal.Type != types.EventComplete {
				t.Fatalf("download_anyway terminal event type = %d, want %d (%s); err=%v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err)
			}
			numberedPath := filepath.Join(fixture.dir, surguiCollisionStaleHistoryNumbered)
			numberedBytes, err := os.ReadFile(numberedPath)
			if err != nil || !bytes.Equal(numberedBytes, fixture.newPayload) {
				t.Fatalf("numbered download_anyway bytes = %q (err=%v), want exact %q", numberedBytes, err, fixture.newPayload)
			}
			originalAfter, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfter, fixture.originalBytes) {
				t.Fatalf("original destination changed after download_anyway completion: %q %v", originalAfter, err)
			}
			workingPath := filepath.Join(fixture.dir, fixture.filename+types.IncompleteSuffix)
			if _, err := os.Stat(workingPath); !os.IsNotExist(err) {
				t.Fatalf("download_anyway left working file %s: %v", workingPath, err)
			}
			assertSurguiCollisionDirFiles(t, fixture.dir, fixture.filename, surguiCollisionStaleHistoryNumbered)

			record := waitSurguiCollisionDownloadStatus(t, queued.ID, "completed")
			if record.URL != fixture.requestURL || record.Filename != surguiCollisionStaleHistoryNumbered ||
				record.DestPath != numberedPath || record.Downloaded != int64(len(fixture.newPayload)) ||
				record.TotalSize != int64(len(fixture.newPayload)) {
				t.Fatalf("completed numbered record = %#v", record)
			}
			assertSurguiCollisionRetainedHistoryRows(t, fixture, 1)
			wantHistoryAfter := append([]string{queued.ID}, wantHistoryBefore...)
			assertSurguiCollisionHistoryIDs(t, fixture.setup, wantHistoryAfter...)
			if got := fixture.setup.pool.ActiveCount(); got != 0 {
				t.Fatalf("pool active count = %d after download_anyway completion, want 0", got)
			}
			if got := len(fixture.setup.pool.GetAll()); got != 0 {
				t.Fatalf("pool retained %d record(s) after download_anyway completion", got)
			}
			if got := fixture.originDownloads.Load(); got != 1 {
				t.Fatalf("download_anyway made %d origin download(s), want exactly 1", got)
			}
		})
	}
}

func TestSurguiCollisionCompletedHistoryReplace(t *testing.T) {
	cases := []struct {
		name            string
		sameURL         bool
		warnOnDuplicate bool
	}{
		{name: "same_url_warn_on_duplicate_true", sameURL: true, warnOnDuplicate: true},
		{name: "same_url_warn_on_duplicate_false", sameURL: true, warnOnDuplicate: false},
		{name: "different_url_same_filename_warn_on_duplicate_true", sameURL: false, warnOnDuplicate: true},
		{name: "different_url_same_filename_warn_on_duplicate_false", sameURL: false, warnOnDuplicate: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiCollisionCompletedFixture(t, tc.sameURL, tc.warnOnDuplicate)
			code, raw := postSurguiManagedCollisionAdd(t, fixture.daemon, fixture.authToken, fixture.requestURL, false)
			if code != http.StatusConflict {
				t.Fatalf("POST /download completed-history collision returned %d, want 409: %s", code, raw)
			}
			decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
			t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
			if resolvedName != fixture.filename {
				t.Fatalf("collision filename = %q, want %q: %s", resolvedName, fixture.filename, raw)
			}
			assertSurguiCollisionCompletedHistoryRow(t, fixture)

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			terminalStream, terminalCleanup, err := fixture.setup.service.StreamEvents(ctx)
			if err != nil {
				t.Fatalf("subscribe to completed-history replacement events: %v", err)
			}
			t.Cleanup(terminalCleanup)

			decisionCode, decisionRaw := postSurguiCollisionDecisionAction(t, fixture.daemon, fixture.authToken, decisionID, "replace")
			if decisionCode != http.StatusOK {
				t.Fatalf("POST /collision-decision replace returned %d, want 200: %s", decisionCode, decisionRaw)
			}
			var queued struct {
				Status   string `json:"status"`
				ID       string `json:"id"`
				Filename string `json:"filename"`
			}
			if err := json.Unmarshal(decisionRaw, &queued); err != nil {
				t.Fatalf("decode replace response %q: %v", decisionRaw, err)
			}
			if queued.Status != "queued" || strings.TrimSpace(queued.ID) == "" || queued.ID == fixture.historyID {
				t.Fatalf("replace response = %#v, want queued with a new id", queued)
			}
			if queued.Filename != fixture.filename {
				t.Fatalf("replace filename = %q, want original %q", queued.Filename, fixture.filename)
			}
			if collisionDecisionPending(decisionID) {
				t.Fatalf("replace decision %q remained pending", decisionID)
			}

			terminal := waitSurguiTerminalEvent(t, terminalStream, queued.ID, 15*time.Second)
			if terminal.Type != types.EventComplete {
				t.Fatalf("replace terminal event type = %d, want %d (%s); err=%v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err)
			}
			finalBytes, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(finalBytes, fixture.newPayload) {
				t.Fatalf("replacement destination bytes = %q (err=%v), want exact %q", finalBytes, err, fixture.newPayload)
			}
			assertSurguiCollisionCompletedHistoryRow(t, fixture)

			record := waitSurguiCollisionDownloadStatus(t, queued.ID, "completed")
			if record.URL != fixture.requestURL || record.Filename != fixture.filename ||
				record.DestPath != fixture.originalPath || record.Downloaded != int64(len(fixture.newPayload)) ||
				record.TotalSize != int64(len(fixture.newPayload)) {
				t.Fatalf("completed replacement record = %#v", record)
			}
			marker := record.Artifact.ReplacementID
			if marker == "" {
				marker = terminal.Artifact.ReplacementID
			}
			if marker == "" {
				t.Fatalf("completed replacement record %q carries no replacement marker", queued.ID)
			}
			expectedBackupPath := surguiCollisionRecoveryCandidate(fixture.originalPath, queued.ID, marker)
			expectedBackupBytes, err := os.ReadFile(expectedBackupPath)
			if err != nil || !bytes.Equal(expectedBackupBytes, fixture.originalBytes) {
				t.Fatalf("replacement backup bytes = %q (err=%v), want original %q", expectedBackupBytes, err, fixture.originalBytes)
			}
			expectedManifestPath := surguiCollisionRecoveryManifestPath(fixture.originalPath, queued.ID, marker)
			if info, err := os.Stat(expectedManifestPath); err != nil || !info.Mode().IsRegular() {
				t.Fatalf("replacement manifest %s = %#v (err=%v), want regular file", expectedManifestPath, info, err)
			}
			assertSurguiCollisionDirFiles(t, fixture.dir,
				fixture.filename,
				filepath.Base(expectedBackupPath),
				filepath.Base(expectedManifestPath))
			if _, err := os.Stat(filepath.Join(fixture.dir, surguiCollisionCompletedHistoryNumbered)); !os.IsNotExist(err) {
				t.Fatalf("replacement unexpectedly created numbered destination: %v", err)
			}
			master, err := store.LoadMasterList()
			if err != nil {
				t.Fatalf("load master list after replace: %v", err)
			}
			if len(master.Downloads) != 2 {
				t.Fatalf("master list has %d rows, want historical + replacement: %#v", len(master.Downloads), master.Downloads)
			}
			if got := len(fixture.setup.pool.GetAll()); got != 0 {
				t.Fatalf("pool retained %d record(s) after replacement completion", got)
			}
			if got := fixture.originDownloads.Load(); got != 1 {
				t.Fatalf("replace made %d origin download(s), want exactly 1", got)
			}
		})
	}
}

func TestSurguiCollisionCompletedHistoryCancel(t *testing.T) {
	cases := []struct {
		name            string
		sameURL         bool
		warnOnDuplicate bool
	}{
		{name: "same_url_warn_on_duplicate_true", sameURL: true, warnOnDuplicate: true},
		{name: "same_url_warn_on_duplicate_false", sameURL: true, warnOnDuplicate: false},
		{name: "different_url_same_filename_warn_on_duplicate_true", sameURL: false, warnOnDuplicate: true},
		{name: "different_url_same_filename_warn_on_duplicate_false", sameURL: false, warnOnDuplicate: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiCollisionCompletedFixture(t, tc.sameURL, tc.warnOnDuplicate)
			code, raw := postSurguiManagedCollisionAdd(t, fixture.daemon, fixture.authToken, fixture.requestURL, false)
			if code != http.StatusConflict {
				t.Fatalf("POST /download completed-history collision returned %d, want 409: %s", code, raw)
			}
			decisionID, resolvedName := decodeSurguiCollisionPrompt(t, raw)
			t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
			if resolvedName != fixture.filename {
				t.Fatalf("collision filename = %q, want %q: %s", resolvedName, fixture.filename, raw)
			}
			originalAfterPrompt, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfterPrompt, fixture.originalBytes) {
				t.Fatalf("original destination changed after collision prompt: %q %v", originalAfterPrompt, err)
			}

			cancelCode, cancelRaw := postSurguiCollisionDecisionAction(t, fixture.daemon, fixture.authToken, decisionID, "cancel")
			if cancelCode != http.StatusOK {
				t.Fatalf("POST /collision-decision cancel returned %d, want 200: %s", cancelCode, cancelRaw)
			}
			var cancelled map[string]interface{}
			if err := json.Unmarshal(cancelRaw, &cancelled); err != nil {
				t.Fatalf("decode cancel response %q: %v", cancelRaw, err)
			}
			if len(cancelled) != 1 || cancelled["status"] != "cancelled" {
				t.Fatalf("cancel response = %#v, want exactly status=cancelled", cancelled)
			}
			if collisionDecisionPending(decisionID) {
				t.Fatalf("cancel decision %q remained pending", decisionID)
			}
			replayCode, replayRaw := postSurguiCollisionDecisionAction(t, fixture.daemon, fixture.authToken, decisionID, "cancel")
			if replayCode != http.StatusNotFound && replayCode != http.StatusGone {
				t.Fatalf("replayed cancel returned %d, want 404 or 410: %s", replayCode, replayRaw)
			}

			originalAfterCancel, err := os.ReadFile(fixture.originalPath)
			if err != nil || !bytes.Equal(originalAfterCancel, fixture.originalBytes) {
				t.Fatalf("original destination changed after cancel: %q %v", originalAfterCancel, err)
			}
			assertSurguiCollisionCompletedHistoryRow(t, fixture)
			assertSurguiCollisionDirFiles(t, fixture.dir, fixture.filename)
			if got := fixture.originDownloads.Load(); got != 0 {
				t.Fatalf("cancel triggered %d origin download(s), want 0", got)
			}
			if got := len(fixture.setup.pool.GetAll()); got != 0 {
				t.Fatalf("cancel queued %d pool record(s), want 0", got)
			}
			master, err := store.LoadMasterList()
			if err != nil {
				t.Fatalf("load master list after cancel: %v", err)
			}
			if len(master.Downloads) != 1 || master.Downloads[0].ID != fixture.historyID {
				t.Fatalf("master list after cancel = %#v, want only historical row %q", master.Downloads, fixture.historyID)
			}
		})
	}
}

func TestSurguiCollisionActiveDuplicateBlocked(t *testing.T) {
	const authToken = "surgui-test-token-active-duplicate-0123456789abcdef"
	cases := []struct {
		name                 string
		warnOnDuplicate      bool
		skipDuplicateWarning bool
	}{
		{name: "warn_on_duplicate_true_skip_false", warnOnDuplicate: true, skipDuplicateWarning: false},
		{name: "warn_on_duplicate_false_skip_false", warnOnDuplicate: false, skipDuplicateWarning: false},
		{name: "warn_on_duplicate_true_skip_true", warnOnDuplicate: true, skipDuplicateWarning: true},
		{name: "warn_on_duplicate_false_skip_true", warnOnDuplicate: false, skipDuplicateWarning: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			filename := surguiCollisionActiveDuplicateFilename
			originalPath := filepath.Join(dir, filename)
			workingPath := originalPath + types.IncompleteSuffix
			numberedPath := filepath.Join(dir, "surgui-active-duplicate (1).bin")
			payload := []byte("active duplicate origin payload held at the transfer barrier for exact state checks")
			setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
				settings.General.WarnOnDuplicate.Value = tc.warnOnDuplicate
				settings.Extension.ExtensionPrompt.Value = false
			})
			previousProgram := serverProgram
			serverProgram = nil
			t.Cleanup(func() { serverProgram = previousProgram })

			origin := newSurguiCollisionHeldOrigin(t, filename, payload)
			daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
			t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })

			requestURL := origin.server.URL + "/active-duplicate"
			firstCode, firstRaw := postSurguiManagedCollisionAdd(t, daemon, authToken, requestURL, tc.skipDuplicateWarning)
			if firstCode != http.StatusOK {
				t.Fatalf("first POST /download returned %d, want 200: %s", firstCode, firstRaw)
			}
			var first struct {
				Status   string `json:"status"`
				ID       string `json:"id"`
				Filename string `json:"filename"`
			}
			if err := json.Unmarshal(firstRaw, &first); err != nil {
				t.Fatalf("decode first queued response %q: %v", firstRaw, err)
			}
			if first.Status != "queued" || strings.TrimSpace(first.ID) == "" || first.Filename != filename {
				t.Fatalf("first queued response = %#v, want queued id with filename %q", first, filename)
			}

			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			terminalStream, terminalCleanup, err := setup.service.StreamEvents(ctx)
			if err != nil {
				t.Fatalf("subscribe to active duplicate events: %v", err)
			}
			t.Cleanup(terminalCleanup)

			select {
			case <-origin.started:
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for the first transfer to reach the held barrier")
			}
			workingSnapshot := waitSurguiCollisionWorkingPrefix(t, workingPath, origin.prefix)
			waitSurguiCollisionDownloadStatus(t, first.ID, "downloading")
			poolRecords := setup.pool.GetAll()
			if len(poolRecords) != 1 || poolRecords[0].ID != first.ID ||
				poolRecords[0].URL != requestURL || poolRecords[0].DestPath != originalPath ||
				poolRecords[0].Filename != filename {
				t.Fatalf("pool before duplicate = %#v, want only first active record", poolRecords)
			}
			pendingBefore := surguiCollisionPendingDecisionCount()

			secondCode, secondRaw := postSurguiManagedCollisionAdd(t, daemon, authToken, requestURL, tc.skipDuplicateWarning)
			var second struct {
				Status     string `json:"status"`
				Message    string `json:"message"`
				DecisionID string `json:"decision_id"`
			}
			if err := json.Unmarshal(secondRaw, &second); err != nil {
				t.Fatalf("decode duplicate response %q: %v", secondRaw, err)
			}
			if second.DecisionID != "" {
				t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, second.DecisionID) })
			}
			if secondCode != http.StatusConflict {
				t.Errorf("active duplicate POST /download returned %d, want 409 duplicate rejection: %s", secondCode, secondRaw)
			}
			if second.Status != "error" || second.Message != "Download rejected: Duplicate download detected (Headless mode)" {
				t.Errorf("active duplicate response = %s, want exact duplicate rejection with status=error", secondRaw)
			}
			if second.DecisionID != "" {
				t.Errorf("active duplicate response returned collision decision_id, want no collision option: %s", secondRaw)
			}
			if got := surguiCollisionPendingDecisionCount(); got != pendingBefore {
				t.Errorf("active duplicate created %d pending collision decision(s), want %d", got-pendingBefore, pendingBefore)
			}
			if got := origin.actualRequests.Load(); got != 1 {
				t.Errorf("active duplicate caused %d actual origin download request(s), want exactly 1", got)
			}
			if got := origin.maxActiveTransfers.Load(); got != 1 {
				t.Errorf("max simultaneous origin transfers = %d, want 1", got)
			}
			if got := origin.activeTransfers.Load(); got != 1 {
				t.Errorf("active origin transfers before release = %d, want 1", got)
			}
			workingAfter, err := os.ReadFile(workingPath)
			if err != nil || !bytes.Equal(workingAfter, workingSnapshot) {
				t.Errorf("active duplicate changed working file bytes: got %q (err=%v), want %q", workingAfter, err, workingSnapshot)
			}
			if _, err := os.Stat(originalPath); !os.IsNotExist(err) {
				t.Errorf("active duplicate created final destination while first transfer was held: %v", err)
			}
			if _, err := os.Stat(numberedPath); !os.IsNotExist(err) {
				t.Errorf("active duplicate created numbered destination while first transfer was held: %v", err)
			}
			assertSurguiCollisionDirFiles(t, dir, filename+types.IncompleteSuffix)
			poolAfterDuplicate := setup.pool.GetAll()
			if len(poolAfterDuplicate) != 1 || poolAfterDuplicate[0].ID != first.ID {
				t.Errorf("pool after active duplicate = %#v, want only first record", poolAfterDuplicate)
			}
			masterBeforeRelease, err := store.LoadMasterList()
			if err != nil {
				t.Fatalf("load master list before release: %v", err)
			}
			if len(masterBeforeRelease.Downloads) != 1 ||
				masterBeforeRelease.Downloads[0].ID != first.ID ||
				masterBeforeRelease.Downloads[0].URL != requestURL ||
				masterBeforeRelease.Downloads[0].DestPath != originalPath ||
				masterBeforeRelease.Downloads[0].Filename != filename ||
				masterBeforeRelease.Downloads[0].Status != "downloading" {
				t.Errorf("master list after active duplicate = %#v, want only first downloading record", masterBeforeRelease.Downloads)
			}
			listBeforeRelease, err := setup.service.List()
			if err != nil {
				t.Fatalf("list before release: %v", err)
			}
			if len(listBeforeRelease) != 1 ||
				listBeforeRelease[0].ID != first.ID ||
				listBeforeRelease[0].URL != requestURL ||
				listBeforeRelease[0].Filename != filename ||
				listBeforeRelease[0].Status != "downloading" ||
				listBeforeRelease[0].DestPath != originalPath {
				t.Errorf("service list after active duplicate = %#v, want only first downloading record", listBeforeRelease)
			}

			origin.release()
			terminal := waitSurguiTerminalEvent(t, terminalStream, first.ID, 15*time.Second)
			if terminal.Type != types.EventComplete {
				t.Fatalf("first active transfer terminal event type = %d, want %d (%s); err=%v", terminal.Type, types.EventComplete, types.EventTypeToString(terminal.Type), terminal.Err)
			}
			finalBytes, err := os.ReadFile(originalPath)
			if err != nil || !bytes.Equal(finalBytes, payload) {
				t.Fatalf("first transfer final bytes = %q (err=%v), want exact %q", finalBytes, err, payload)
			}
			if _, err := os.Stat(workingPath); !os.IsNotExist(err) {
				t.Fatalf("first transfer left working file %s: %v", workingPath, err)
			}
			completed := waitSurguiCollisionDownloadStatus(t, first.ID, "completed")
			if completed.URL != requestURL || completed.DestPath != originalPath ||
				completed.Filename != filename || completed.Downloaded != int64(len(payload)) ||
				completed.TotalSize != int64(len(payload)) {
				t.Fatalf("completed first record = %#v", completed)
			}
			if got := len(setup.pool.GetAll()); got != 0 {
				t.Fatalf("pool retained %d record(s) after first transfer completed", got)
			}
			if got := origin.maxActiveTransfers.Load(); got != 1 {
				t.Fatalf("max simultaneous origin transfers over whole test = %d, want 1", got)
			}
			if got := origin.actualRequests.Load(); got != 1 {
				t.Fatalf("origin received %d actual download request(s), want exactly 1", got)
			}
		})
	}
}

// TestSurguiCollisionDecisionReplayActiveDuplicateBlocked covers a pending
// collision decision whose URL has since become active through another
// request. The download_anyway replay must not admit a second same-URL
// download just because it does not carry collision_policy=ask.
func TestSurguiCollisionDecisionReplayActiveDuplicateBlocked(t *testing.T) {
	const (
		authToken      = "surgui-test-token-replay-active-duplicate-0123456789abcdef"
		filename       = "surgui-replay-active-duplicate.bin"
		numbered       = "surgui-replay-active-duplicate (1).bin"
		activeFilename = "surgui-replay-active-existing.bin"
	)
	setup := setupSurguiCollisionAPI(t, t.TempDir())
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })
	client := daemon.Client()

	postDownload := func(fields map[string]interface{}) (int, []byte) {
		t.Helper()
		body, err := json.Marshal(fields)
		if err != nil {
			t.Fatalf("marshal download request: %v", err)
		}
		request, err := http.NewRequest(http.MethodPost, daemon.URL+"/download", bytes.NewReader(body))
		if err != nil {
			t.Fatalf("build download request: %v", err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+authToken)
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("POST /download: %v", err)
		}
		raw, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if err != nil {
			t.Fatalf("read download response: %v", err)
		}
		return response.StatusCode, raw
	}

	payload := []byte("replay active duplicate origin payload held at the transfer barrier")
	origin := newSurguiCollisionHeldOrigin(t, filename, payload)
	collisionURL := origin.server.URL + "/replay-active-duplicate"

	collisionDir := t.TempDir()
	originalBytes := []byte("existing destination bytes must remain unchanged during replay")
	originalPath := filepath.Join(collisionDir, filename)
	if err := os.WriteFile(originalPath, originalBytes, 0o600); err != nil {
		t.Fatalf("seed collision destination: %v", err)
	}

	promptCode, promptRaw := postDownload(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   collisionDir,
		"filename":               filename,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if promptCode != http.StatusConflict {
		t.Fatalf("POST /download collision prompt returned %d, want 409: %s", promptCode, promptRaw)
	}
	decisionID, resolvedName := decodeSurguiCollisionPrompt(t, promptRaw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
	if resolvedName != filename {
		t.Fatalf("collision prompt filename = %q, want %q: %s", resolvedName, filename, promptRaw)
	}
	if !collisionDecisionPending(decisionID) {
		t.Fatalf("collision decision %q was not pending after the prompt", decisionID)
	}

	activeDir := t.TempDir()
	activeCode, activeRaw := postDownload(map[string]interface{}{
		"url":                    collisionURL,
		"path":                   activeDir,
		"filename":               activeFilename,
		"skip_duplicate_warning": true,
		"skip_approval":          false,
	})
	if activeCode != http.StatusOK {
		t.Fatalf("active same-URL download returned %d, want 200: %s", activeCode, activeRaw)
	}
	var active struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(activeRaw, &active); err != nil {
		t.Fatalf("decode active download response %q: %v", activeRaw, err)
	}
	if active.Status != "queued" || strings.TrimSpace(active.ID) == "" || active.Filename != activeFilename {
		t.Fatalf("active download response = %#v, want queued %q", active, activeFilename)
	}
	select {
	case <-origin.started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the active same-URL transfer to reach the held barrier")
	}
	activeWorkingPath := filepath.Join(activeDir, activeFilename) + types.IncompleteSuffix
	waitSurguiCollisionWorkingPrefix(t, activeWorkingPath, origin.prefix)
	waitSurguiCollisionDownloadStatus(t, active.ID, "downloading")

	beforePool := setup.pool.GetAll()
	if len(beforePool) != 1 || beforePool[0].ID != active.ID ||
		strings.TrimRight(beforePool[0].URL, "/") != strings.TrimRight(collisionURL, "/") {
		t.Fatalf("pool before collision replay = %#v, want only active %q", beforePool, active.ID)
	}

	if !collisionDecisionPending(decisionID) {
		t.Fatalf("collision decision %q was not pending before replay", decisionID)
	}
	pendingBeforeReplay := surguiCollisionPendingDecisionCount()
	decisionBody, err := json.Marshal(map[string]string{
		"decision_id": decisionID,
		"action":      "download_anyway",
	})
	if err != nil {
		t.Fatalf("marshal download_anyway decision request: %v", err)
	}
	decisionCode, decisionRaw := postCollisionDecisionForTest(t, daemon, authToken, http.MethodPost, decisionBody)
	if decisionCode != http.StatusConflict {
		t.Fatalf("collision decision replay while same URL active returned %d, want 409 duplicate rejection: %s", decisionCode, decisionRaw)
	}
	if collisionDecisionPending(decisionID) {
		t.Errorf("collision decision replay did not consume pending decision %q", decisionID)
	}
	if got := surguiCollisionPendingDecisionCount(); got != pendingBeforeReplay-1 {
		t.Errorf("collision decision replay left %d pending decision(s), want %d after consuming %q", got, pendingBeforeReplay-1, decisionID)
	}
	var duplicate map[string]string
	if err := json.Unmarshal(decisionRaw, &duplicate); err != nil {
		t.Fatalf("decode collision decision duplicate rejection %q: %v", decisionRaw, err)
	}
	if len(duplicate) != 2 ||
		duplicate["status"] != "error" ||
		duplicate["message"] != "Download rejected: Duplicate download detected (Headless mode)" {
		t.Errorf("collision decision replay response = %s, want exact duplicate rejection with status=error", decisionRaw)
	}
	assertCollisionDecisionNoEcho(t, "collision decision replay", decisionRaw, decisionID, collisionURL)
	if got := origin.actualRequests.Load(); got != 1 {
		t.Errorf("collision decision replay caused %d actual origin download request(s), want exactly 1", got)
	}
	if got := origin.activeTransfers.Load(); got != 1 {
		t.Errorf("collision decision replay changed active origin transfers to %d, want 1", got)
	}

	var sameURLPool []types.DownloadRecord
	for _, record := range setup.pool.GetAll() {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(collisionURL, "/") {
			sameURLPool = append(sameURLPool, record)
		}
	}
	if len(sameURLPool) != 1 || sameURLPool[0].ID != active.ID {
		t.Errorf("collision decision replay while same URL active produced %d same-URL pool record(s) %#v, want only active %q; decision response %d %s",
			len(sameURLPool), sameURLPool, active.ID, decisionCode, decisionRaw)
	}

	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list after collision replay: %v", err)
	}
	var sameURLMaster []types.DownloadRecord
	for _, record := range master.Downloads {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(collisionURL, "/") {
			sameURLMaster = append(sameURLMaster, record)
		}
	}
	if len(sameURLMaster) != 1 || sameURLMaster[0].ID != active.ID {
		t.Errorf("collision decision replay while same URL active produced %d same-URL master record(s) %#v, want only active %q; decision response %d %s",
			len(sameURLMaster), sameURLMaster, active.ID, decisionCode, decisionRaw)
	}

	numberedPath := filepath.Join(collisionDir, numbered)
	if _, err := os.Stat(numberedPath + types.IncompleteSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("collision decision replay created numbered working reservation %s: %v", numberedPath+types.IncompleteSuffix, err)
	}
	if _, err := os.Stat(numberedPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("collision decision replay created numbered destination %s: %v", numberedPath, err)
	}
	afterOriginal, err := os.ReadFile(originalPath)
	if err != nil || !bytes.Equal(afterOriginal, originalBytes) {
		t.Errorf("original collision destination changed after replay: got %q (err=%v), want %q", afterOriginal, err, originalBytes)
	}
}

func postSurguiAttemptDownload(t *testing.T, daemon *httptest.Server, authToken, requestID string, fields map[string]interface{}) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(fields)
	if err != nil {
		t.Fatalf("marshal attempt request failed")
	}
	target := daemon.URL + "/download"
	if requestID != "" {
		target += "?id=" + requestID
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build attempt request failed")
	}
	request.Header.Set("Content-Type", "application/json")
	if authToken != "" {
		request.Header.Set("Authorization", "Bearer "+authToken)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("POST attempt request failed")
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read attempt response failed")
	}
	return response.StatusCode, raw
}

func deleteSurguiAttemptRecord(t *testing.T, daemon *httptest.Server, authToken, id string) (int, []byte) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodDelete, daemon.URL+"/delete?id="+id, nil)
	if err != nil {
		t.Fatalf("build delete request failed")
	}
	if authToken != "" {
		request.Header.Set("Authorization", "Bearer "+authToken)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("DELETE attempt request failed")
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read delete response failed")
	}
	return response.StatusCode, raw
}

func waitSurguiAttemptRecordAbsent(t *testing.T, id string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		record, err := store.GetDownload(id)
		if err == nil && record == nil {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for retired record to be absent")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func decodeSurguiAttemptQueued(t *testing.T, raw []byte) (string, string) {
	t.Helper()
	var queued struct {
		Status   string `json:"status"`
		ID       string `json:"id"`
		Filename string `json:"filename"`
	}
	if err := json.Unmarshal(raw, &queued); err != nil {
		t.Fatalf("decode queued response failed")
	}
	if queued.Status != "queued" || strings.TrimSpace(queued.ID) == "" {
		t.Fatalf("queued response missing id/status")
	}
	return queued.ID, queued.Filename
}

func TestSurguiAttemptSameURLUniqueIDsAndSafeRemoval(t *testing.T) {
	const authToken = "surgui-test-token-attempt-unique-0123456789abcdef"
	const filename = "surgui-attempt-repeat.bin"
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = true
		settings.Extension.ExtensionPrompt.Value = false
	})
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	payload := []byte("unique attempt payload after same URL completed history")
	origin, _ := newSurguiCollisionBoundedOrigin(t, filename, payload)
	requestURL := origin.URL + "/same-url"
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })

	fields := map[string]interface{}{
		"url":                    requestURL,
		"skip_approval":          false,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
	}
	code, raw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if code != http.StatusOK {
		t.Fatalf("first add returned %d, want 200", code)
	}
	firstID, firstFilename := decodeSurguiAttemptQueued(t, raw)
	if firstFilename != filename {
		t.Fatalf("first filename = %q, want %q", firstFilename, filename)
	}
	waitSurguiCollisionDownloadStatus(t, firstID, "completed")
	firstPath := filepath.Join(dir, filename)
	if data, err := os.ReadFile(firstPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("first completed file missing or changed")
	}

	// Same URL after completed history must queue a new attempt with a new id.
	promptCode, promptRaw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if promptCode != http.StatusConflict {
		t.Fatalf("same-URL second add returned %d, want 409 collision prompt", promptCode)
	}
	decisionID, promptName := decodeSurguiCollisionPrompt(t, promptRaw)
	t.Cleanup(func() { deletePendingCollisionDecisionForTest(t, decisionID) })
	if promptName != filename {
		t.Fatalf("collision prompt filename = %q, want %q", promptName, filename)
	}
	decisionCode, decisionRaw := postSurguiCollisionDecisionAction(t, daemon, authToken, decisionID, "download_anyway")
	if decisionCode != http.StatusOK {
		t.Fatalf("download_anyway returned %d, want 200", decisionCode)
	}
	secondID, secondFilename := decodeSurguiAttemptQueued(t, decisionRaw)
	if secondID == firstID {
		t.Fatal("repeat same URL reused the completed history id")
	}
	if secondFilename == firstFilename {
		t.Fatalf("repeat same URL reused completed filename %q; want distinct file", firstFilename)
	}
	waitSurguiCollisionDownloadStatus(t, secondID, "completed")
	secondPath := filepath.Join(dir, secondFilename)
	if data, err := os.ReadFile(secondPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("second completed file missing or changed")
	}
	if data, err := os.ReadFile(firstPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("first completed file changed after second same-URL attempt")
	}

	// Removing the completed history record must retain its final user file and
	// leave the newer attempt's record/file untouched.
	deleteCode, _ := deleteSurguiAttemptRecord(t, daemon, authToken, firstID)
	if deleteCode != http.StatusOK {
		t.Fatalf("delete completed record returned %d, want 200", deleteCode)
	}
	waitSurguiAttemptRecordAbsent(t, firstID)
	if data, err := os.ReadFile(firstPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("delete removed or changed completed user file")
	}
	if record, err := store.GetDownload(secondID); err != nil || record == nil || record.Status != "completed" {
		t.Fatalf("delete affected newer completed record")
	}
	if data, err := os.ReadFile(secondPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("delete affected newer completed file")
	}

	// Fresh caller-provided ids remain API-compatible, but reusing an existing
	// provided id fails closed without overwriting the existing attempt.
	customID := "surgui-attempt-custom-fresh"
	customDir := t.TempDir()
	customFields := map[string]interface{}{
		"url":                    requestURL,
		"path":                   customDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	customCode, customRaw := postSurguiAttemptDownload(t, daemon, authToken, customID, customFields)
	if customCode != http.StatusOK {
		t.Fatalf("fresh provided id add returned %d, want 200", customCode)
	}
	gotCustomID, _ := decodeSurguiAttemptQueued(t, customRaw)
	if gotCustomID != customID {
		t.Fatal("fresh provided id was not preserved")
	}
	waitSurguiCollisionDownloadStatus(t, customID, "completed")
	customPath := filepath.Join(customDir, filename)
	if data, err := os.ReadFile(customPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("fresh provided id completed file missing or changed")
	}
	reuseDir := t.TempDir()
	reuseFields := map[string]interface{}{
		"url":                    requestURL,
		"path":                   reuseDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	reuseCode, _ := postSurguiAttemptDownload(t, daemon, authToken, customID, reuseFields)
	if reuseCode != http.StatusConflict {
		t.Fatalf("reused provided id returned %d, want 409", reuseCode)
	}
	if record, err := store.GetDownload(customID); err != nil || record == nil || record.Status != "completed" || record.DestPath != customPath {
		t.Fatalf("reused provided id overwrote existing attempt record")
	}
	if data, err := os.ReadFile(customPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("reused provided id changed existing completed file")
	}
	entries, err := os.ReadDir(reuseDir)
	if err != nil {
		t.Fatalf("enumerate rejected reuse directory failed")
	}
	if len(entries) != 0 {
		t.Fatalf("reused provided id left artifacts in rejected destination")
	}
}

const surguiAttemptAdmissionAPITeardownTimeout = 10 * time.Second

type surguiAttemptAdmissionAPIFixture struct {
	daemon           *httptest.Server
	origin           *httptest.Server
	authToken        string
	stateRoot        string
	stateDir         string
	downloadDir      string
	admissionPath    string
	restoreStoreHook func()
}

type surguiSavedEnvValue struct {
	value string
	set   bool
}

func setupSurguiAttemptAdmissionAPIFixture(t *testing.T, authToken string) *surguiAttemptAdmissionAPIFixture {
	t.Helper()
	stateRoot, err := os.MkdirTemp("", "surgui-admission-api-*")
	if err != nil {
		t.Fatalf("create admission API fixture state root: %v", err)
	}
	envKeys := []string{
		"APPDATA", "USERPROFILE", "SystemRoot",
		"XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME", "XDG_CACHE_HOME", "XDG_RUNTIME_DIR", "HOME",
	}
	savedEnv := make(map[string]surguiSavedEnvValue, len(envKeys))
	for _, key := range envKeys {
		value, set := os.LookupEnv(key)
		savedEnv[key] = surguiSavedEnvValue{value: value, set: set}
		if err := os.Setenv(key, stateRoot); err != nil {
			t.Fatalf("set admission API fixture env %s: %v", key, err)
		}
	}
	if runtime.GOOS == "windows" {
		systemRoot := os.Getenv("SURGUI_COLLISION_TEST_SYSTEM_ROOT")
		if systemRoot == "" {
			t.Fatal("admission API test requires saved system root")
		}
		if err := os.Setenv("SystemRoot", systemRoot); err != nil {
			t.Fatalf("set admission API fixture Windows SystemRoot: %v", err)
		}
	}

	previousSettings := globalSettings
	previousLifecycle := GlobalLifecycle
	previousService := GlobalService
	previousPool := GlobalPool
	previousProgressCh := GlobalProgressCh
	previousCleanup := GlobalLifecycleCleanup
	previousProgram := serverProgram
	previousCheckUserService := checkUserServiceRunning

	checkUserServiceRunning = func() bool { return false }
	serverProgram = nil
	resetGlobalShutdownCoordinatorForTest(nil)
	resetGlobalEnqueueContext()
	if err := config.EnsureDirs(); err != nil {
		t.Fatalf("EnsureDirs failed: %v", err)
	}
	store.CloseDB()
	store.Configure(filepath.Join(config.GetStateDir(), "surge.db"))

	stateDir := config.GetStateDir()
	downloadDir := filepath.Join(stateRoot, "downloads")
	settings := config.DefaultSettings()
	settings.General.WarnOnDuplicate.Value = false
	settings.Extension.ExtensionPrompt.Value = false
	settings.General.DownloadCompleteNotification.Value = false
	setGlobalSettings(settings)

	eventBus := orchestrator.NewEventBus()
	pool := scheduler.New(eventBus.InputCh, 1)
	getAll := func() []types.DownloadRecord { return pool.GetAll() }
	lifecycle := orchestrator.NewLifecycleManager(pool, eventBus, settings, buildActiveDownloadChecker(getAll))
	localService := service.NewLocalDownloadService(lifecycle)
	streamCounter := &surguiCollisionLifecycleStreamCounter{LocalDownloadService: localService}
	stream, closeStream, err := streamCounter.StreamLifecycleEvents(context.Background())
	if err != nil {
		t.Fatalf("start admission API lifecycle stream: %v", err)
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		lifecycle.StartEventWorker(stream)
	}()
	var cleanupWorkerOnce sync.Once
	cleanupWorker := func() { cleanupWorkerOnce.Do(closeStream) }
	GlobalProgressCh = eventBus.InputCh
	GlobalPool = pool
	GlobalLifecycle = lifecycle
	GlobalService = streamCounter
	setLifecycleCleanupForTest(cleanupWorker)

	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, "", streamCounter)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(mux))))
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
	}))
	fixture := &surguiAttemptAdmissionAPIFixture{
		daemon:        daemon,
		origin:        origin,
		authToken:     authToken,
		stateRoot:     stateRoot,
		stateDir:      stateDir,
		downloadDir:   downloadDir,
		admissionPath: filepath.Join(stateDir, "admission-commit.gob"),
	}
	t.Cleanup(func() {
		bounded := func(what string, fn func()) bool {
			done := make(chan struct{})
			go func() {
				defer close(done)
				fn()
			}()
			timer := time.NewTimer(surguiAttemptAdmissionAPITeardownTimeout)
			defer timer.Stop()
			select {
			case <-done:
				return true
			case <-timer.C:
				t.Errorf("timed out waiting for %s; leaving global hooks and state un-restored while goroutines may be live", what)
				return false
			}
		}
		if !bounded("daemon server close", daemon.Close) {
			return
		}
		if !bounded("origin server close", origin.Close) {
			return
		}
		if !bounded("lifecycle stream cleanup", cleanupWorker) {
			return
		}
		if !bounded("lifecycle event worker shutdown", func() { <-workerDone }) {
			return
		}
		if !bounded("lifecycle manager shutdown", lifecycle.Shutdown) {
			return
		}
		if fixture.restoreStoreHook != nil {
			fixture.restoreStoreHook()
			fixture.restoreStoreHook = nil
		}
		resetGlobalShutdownCoordinatorForTest(nil)
		globalSettingsMu.Lock()
		globalSettings = previousSettings
		globalSettingsMu.Unlock()
		GlobalLifecycle = previousLifecycle
		GlobalService = previousService
		GlobalPool = previousPool
		GlobalProgressCh = previousProgressCh
		GlobalLifecycleCleanup = previousCleanup
		serverProgram = previousProgram
		checkUserServiceRunning = previousCheckUserService
		for key, saved := range savedEnv {
			if saved.set {
				if err := os.Setenv(key, saved.value); err != nil {
					t.Errorf("restore admission API fixture env %s: %v", key, err)
				}
			} else if err := os.Unsetenv(key); err != nil {
				t.Errorf("unset admission API fixture env %s: %v", key, err)
			}
		}
		store.CloseDB()
		if err := resetSharedStateDB(); err != nil {
			t.Errorf("restore shared Surge test state: %v", err)
		}
		if err := os.RemoveAll(stateRoot); err != nil {
			t.Errorf("remove admission API fixture state root: %v", err)
		}
	})
	assertSurguiCollisionLifecycleWorkerStartsOnce(t, streamCounter, lifecycle)
	return fixture
}

func TestSurguiAdmissionRealLifecycleCorrelation(t *testing.T) {
	const token = "surgui-test-token-admission-correlation-0123456789abcdef"
	const canonical = "123e4567-e89b-12d3-a456-426614174000"
	for _, tc := range []struct {
		name, id   string
		correlated bool
	}{
		{"canonical", canonical, true},
		{"missing", "", false},
		{"uppercase", strings.ToUpper(canonical), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiAttemptAdmissionAPIFixture(t, token)
			var calls atomic.Int32
			fixture.restoreStoreHook = store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
				if path == fixture.admissionPath {
					calls.Add(1)
					return fmt.Errorf("sensitive admission path %s: %w", path, store.ErrParentSyncUncertain)
				}
				return real(path)
			})
			code, raw := postSurguiAttemptDownload(t, fixture.daemon, token, tc.id, map[string]interface{}{
				"url": fixture.origin.URL + "/unknown", "path": fixture.downloadDir,
				"filename": "unknown.bin", "skip_approval": true, "skip_duplicate_warning": true,
			})
			if calls.Load() != 1 || code != http.StatusServiceUnavailable {
				t.Fatalf("sync calls=%d status=%d body=%s", calls.Load(), code, raw)
			}
			if tc.correlated {
				var got map[string]string
				if err := json.Unmarshal(raw, &got); err != nil || !reflect.DeepEqual(got, map[string]string{"code": "admission_outcome_unknown", "id": tc.id}) {
					t.Fatalf("correlated response=%s, err=%v", raw, err)
				}
			} else if string(raw) != "download admission could not be confirmed\n" {
				t.Fatalf("uncorrelated response=%q", raw)
			}
			fixture.restoreStoreHook()
			fixture.restoreStoreHook = nil
			if tc.correlated {
				state, err := store.AdmissionState(tc.id)
				if err != nil || state != store.AdmissionIntent {
					t.Fatalf("caller admission intent state=%q, err=%v", state, err)
				}
			}
			master, err := store.LoadMasterList()
			if err != nil || len(master.Downloads) != 0 {
				t.Fatalf("unknown outcome fabricated history: %#v, %v", master, err)
			}
		})
	}
	t.Run("committed-not-scheduled", func(t *testing.T) {
		fixture := setupSurguiAttemptAdmissionAPIFixture(t, token)
		pool := GlobalPool
		var syncCalls, workerDone atomic.Int32
		pool.SetWorkerDoneHookForTest(func() { workerDone.Add(1) })
		commitReached := make(chan struct{})
		releaseCommit := make(chan struct{})
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releaseCommit) }) }
		t.Cleanup(release)
		fixture.restoreStoreHook = store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
			if err := real(path); err != nil {
				return err
			}
			if path == fixture.admissionPath && syncCalls.Add(1) == 2 {
				close(commitReached)
				select {
				case <-releaseCommit:
				case <-time.After(10 * time.Second):
					return errors.New("commit barrier timed out")
				}
			}
			return nil
		})
		// The closed bus makes queued publication fail after commit. The sync
		// barrier observes the scheduler's reserved, not-yet-runnable entry.
		GlobalLifecycle.GetEventBus().Shutdown()
		body, err := json.Marshal(map[string]interface{}{
			"url": fixture.origin.URL + "/committed", "path": fixture.downloadDir,
			"filename": "committed.bin", "skip_approval": true, "skip_duplicate_warning": true,
		})
		if err != nil {
			t.Fatal(err)
		}
		request, err := http.NewRequest(http.MethodPost, fixture.daemon.URL+"/download?id="+canonical, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+token)
		type result struct {
			code int
			raw  []byte
			err  error
		}
		results := make(chan result, 1)
		go func() {
			response, err := (&http.Client{Timeout: 15 * time.Second}).Do(request)
			if err != nil {
				results <- result{err: err}
				return
			}
			defer response.Body.Close()
			raw, err := io.ReadAll(response.Body)
			results <- result{code: response.StatusCode, raw: raw, err: err}
		}()
		select {
		case <-commitReached:
		case <-time.After(10 * time.Second):
			t.Fatal("commit barrier not reached")
		}
		status := pool.GetStatus(canonical)
		if status == nil || status.ID != canonical || status.Status != "queued" || pool.RemovalSettled(canonical) {
			t.Fatalf("commit-barrier scheduler status=%#v", status)
		}
		release()
		var response result
		select {
		case response = <-results:
		case <-time.After(15 * time.Second):
			t.Fatal("admission response not returned")
		}
		if response.err != nil {
			t.Fatal(response.err)
		}
		code, raw := response.code, response.raw
		var got map[string]string
		if err := json.Unmarshal(raw, &got); code != http.StatusServiceUnavailable || err != nil || !reflect.DeepEqual(got, map[string]string{"code": "admission_committed_not_scheduled", "id": canonical}) {
			t.Fatalf("committed response=%d %s, err=%v", code, raw, err)
		}
		state, err := store.AdmissionState(canonical)
		if err != nil || state != store.AdmissionCommitted {
			t.Fatalf("admission state=%q, err=%v", state, err)
		}
		record, err := store.GetDownload(canonical)
		if err != nil || record == nil || record.ID != canonical {
			t.Fatalf("committed record=%#v, err=%v", record, err)
		}
		master, err := store.LoadMasterList()
		if err != nil || len(master.Downloads) != 1 || master.Downloads[0].ID != canonical {
			t.Fatalf("committed history=%#v, err=%v", master, err)
		}
		if !pool.RemovalSettled(canonical) || pool.GetStatus(canonical) != nil || pool.ActiveCount() != 0 || len(pool.GetAll()) != 0 || workerDone.Load() != 0 {
			t.Fatalf("committed attempt remained scheduled or ran: settled=%v status=%#v active=%d workerDone=%d", pool.RemovalSettled(canonical), pool.GetStatus(canonical), pool.ActiveCount(), workerDone.Load())
		}
	})
}

type surguiBatchInterruptedService struct {
	service.DownloadService
	cause error
	urls  []string
}

func (s *surguiBatchInterruptedService) Add(url, path, filename string, mirrors []string, headers map[string]string, explicit bool, workers int, chunk int64) (string, error) {
	s.urls = append(s.urls, url)
	if len(s.urls) == 1 {
		const id = "confirmed-batch-fixture"
		if err := store.AddToMasterList(types.DownloadRecord{ID: id, URL: url, Filename: filename, Status: "queued"}); err != nil {
			return "", err
		}
		return id, nil
	}
	return "", fmt.Errorf("sensitive fallback path /private/batch: %w", s.cause)
}

func TestSurguiAdmissionBatchStopsAfterAmbiguousItem(t *testing.T) {
	setupIsolatedCmdState(t)
	restoreCollisionTestSystemRoot(t)
	oldLifecycle, oldService, oldPool := GlobalLifecycle, GlobalService, GlobalPool
	GlobalLifecycle, GlobalService, GlobalPool = nil, nil, nil
	t.Cleanup(func() { GlobalLifecycle, GlobalService, GlobalPool = oldLifecycle, oldService, oldPool })
	globalSettings = config.DefaultSettings()
	for _, tc := range []struct {
		name, code string
		cause      error
	}{
		{"unknown", "admission_outcome_unknown", store.ErrAdmissionOutcomeUnknown},
		{"committed", "admission_committed_not_scheduled", orchestrator.ErrAdmissionCommittedNotScheduled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := &surguiBatchInterruptedService{cause: tc.cause}
			mux := http.NewServeMux()
			registerHTTPRoutes(mux, 0, t.TempDir(), fixture)
			body := `{"skip_approval":true,"downloads":[{"url":"https://example.invalid/first","filename":"first.bin"},{"url":"https://example.invalid/second","filename":"second.bin"},{"url":"https://example.invalid/later","filename":"later.bin"}]}`
			recorder := httptest.NewRecorder()
			mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/download/batch", strings.NewReader(body)))
			var got map[string]interface{}
			want := map[string]interface{}{"code": tc.code, "index": float64(1), "count": float64(1), "message": "Batch admission interrupted; do not automatically retry.", "prior_results": []interface{}{map[string]interface{}{"index": float64(0), "outcome": "queued"}}}
			if err := json.Unmarshal(recorder.Body.Bytes(), &got); recorder.Code != http.StatusServiceUnavailable || err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("batch response=%d %s, err=%v", recorder.Code, recorder.Body.String(), err)
			}
			wantURLs := []string{"https://example.invalid/first", "https://example.invalid/second"}
			if !reflect.DeepEqual(fixture.urls, wantURLs) {
				t.Fatalf("enqueue calls=%v, want exactly %v", fixture.urls, wantURLs)
			}
			master, err := store.LoadMasterList()
			if err != nil || len(master.Downloads) != 1 || master.Downloads[0].ID != "confirmed-batch-fixture" {
				t.Fatalf("batch history=%#v, err=%v", master, err)
			}
		})
	}
}

func TestSurguiAdmissionMixedBatchRealLifecycle(t *testing.T) {
	const token = "surgui-test-token-mixed-batch-0123456789abcdef"
	fixture := setupSurguiAttemptAdmissionAPIFixture(t, token)
	var firstRequests, secondRequests, laterRequests, injected atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/first":
			firstRequests.Add(1)
		case "/second":
			secondRequests.Add(1)
		case "/later":
			laterRequests.Add(1)
		}
		w.Header().Set("Content-Length", "1")
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(origin.Close)
	fixture.restoreStoreHook = store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
		if path == fixture.admissionPath {
			frame, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			// The registry header is magic(8), version(4), length(8), digest(32).
			// A second entry can only be the second batch item's new intent.
			if len(frame) >= 56 && string(frame[:8]) == "SURGADM1" && binary.BigEndian.Uint32(frame[52:56]) == 2 && injected.CompareAndSwap(0, 1) {
				return fmt.Errorf("private batch state %s: %w", path, store.ErrParentSyncUncertain)
			}
		}
		return real(path)
	})
	body, err := json.Marshal(map[string]interface{}{
		"path": fixture.downloadDir, "skip_approval": true,
		"downloads": []map[string]string{
			{"url": origin.URL + "/first", "filename": "first.bin"},
			{"url": origin.URL + "/second", "filename": "second.bin"},
			{"url": origin.URL + "/later", "filename": "later.bin"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	request, err := http.NewRequest(http.MethodPost, fixture.daemon.URL+"/download/batch", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := (&http.Client{Timeout: 20 * time.Second}).Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	want := map[string]interface{}{"code": "admission_outcome_unknown", "index": float64(1), "count": float64(1), "message": "Batch admission interrupted; do not automatically retry.", "prior_results": []interface{}{map[string]interface{}{"index": float64(0), "outcome": "queued"}}}
	if err := json.Unmarshal(raw, &got); response.StatusCode != http.StatusServiceUnavailable || err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("mixed batch response=%d %s err=%v", response.StatusCode, raw, err)
	}
	if injected.Load() != 1 || firstRequests.Load() == 0 || secondRequests.Load() == 0 || laterRequests.Load() != 0 {
		t.Fatalf("probes first=%d second=%d later=%d injected=%d", firstRequests.Load(), secondRequests.Load(), laterRequests.Load(), injected.Load())
	}
	fixture.restoreStoreHook()
	fixture.restoreStoreHook = nil
	master, err := store.LoadMasterList()
	if err != nil || len(master.Downloads) != 1 || master.Downloads[0].URL != origin.URL+"/first" {
		t.Fatalf("mixed batch fabricated or lost history: %#v, %v", master, err)
	}
	entries, err := os.ReadDir(fixture.downloadDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), "later.bin") {
			t.Fatalf("later item created artifact %q", entry.Name())
		}
	}
}

type surguiBatchPriorOutcomeService struct {
	service.DownloadService
	urls []string
}

func (s *surguiBatchPriorOutcomeService) Add(url, path, filename string, mirrors []string, headers map[string]string, explicit bool, workers int, chunk int64) (string, error) {
	s.urls = append(s.urls, url)
	switch len(s.urls) {
	case 1:
		return "", errors.New("private ordinary failure /secret/path")
	case 2:
		return "private-success-id", nil
	default:
		return "", fmt.Errorf("private uncertain error: %w", store.ErrAdmissionOutcomeUnknown)
	}
}

func TestSurguiAdmissionBatchPriorResultsPrivacy(t *testing.T) {
	setupIsolatedCmdState(t)
	restoreCollisionTestSystemRoot(t)
	oldLifecycle, oldService, oldPool := GlobalLifecycle, GlobalService, GlobalPool
	GlobalLifecycle, GlobalService, GlobalPool = nil, nil, nil
	t.Cleanup(func() { GlobalLifecycle, GlobalService, GlobalPool = oldLifecycle, oldService, oldPool })
	globalSettings = config.DefaultSettings()
	fixture := &surguiBatchPriorOutcomeService{}
	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, t.TempDir(), fixture)
	body := `{"skip_approval":true,"downloads":[{"url":"https://example.invalid/ordinary","filename":"one.bin"},{"url":"https://example.invalid/success","filename":"two.bin"},{"url":"https://example.invalid/uncertain","filename":"three.bin"},{"url":"https://example.invalid/later","filename":"four.bin"}]}`
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/download/batch", strings.NewReader(body)))
	var got map[string]interface{}
	want := map[string]interface{}{
		"code": "admission_outcome_unknown", "index": float64(2), "count": float64(1),
		"message": "Batch admission interrupted; do not automatically retry.",
		"prior_results": []interface{}{
			map[string]interface{}{"index": float64(0), "outcome": "error_returned"},
			map[string]interface{}{"index": float64(1), "outcome": "queued"},
		},
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &got); recorder.Code != http.StatusServiceUnavailable || err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("prior results response=%d %s err=%v", recorder.Code, recorder.Body.String(), err)
	}
	wantURLs := []string{"https://example.invalid/ordinary", "https://example.invalid/success", "https://example.invalid/uncertain"}
	if !reflect.DeepEqual(fixture.urls, wantURLs) {
		t.Fatalf("enqueue calls=%v, want %v", fixture.urls, wantURLs)
	}
}

func TestSurguiAdmissionBatchNoFabricatedHistory(t *testing.T) {
	const token = "surgui-test-token-batch-admission-0123456789abcdef"
	for _, tc := range []struct {
		name      string
		committed bool
	}{{"unknown", false}, {"committed", true}} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := setupSurguiAttemptAdmissionAPIFixture(t, token)
			var calls atomic.Int32
			if tc.committed {
				GlobalLifecycle.GetEventBus().Shutdown()
			} else {
				fixture.restoreStoreHook = store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
					if path == fixture.admissionPath {
						calls.Add(1)
						return fmt.Errorf("private batch path %s: %w", path, store.ErrParentSyncUncertain)
					}
					return real(path)
				})
			}
			body, err := json.Marshal(map[string]interface{}{
				"path": fixture.downloadDir, "skip_approval": true,
				"downloads": []map[string]string{{"url": fixture.origin.URL + "/batch-private", "filename": "batch.bin"}},
			})
			if err != nil {
				t.Fatal(err)
			}
			request, err := http.NewRequest(http.MethodPost, fixture.daemon.URL+"/download/batch", bytes.NewReader(body))
			if err != nil {
				t.Fatal(err)
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+token)
			response, err := (&http.Client{Timeout: 15 * time.Second}).Do(request)
			if err != nil {
				t.Fatal(err)
			}
			defer response.Body.Close()
			raw, err := io.ReadAll(response.Body)
			if err != nil {
				t.Fatal(err)
			}
			var got map[string]interface{}
			code := "admission_outcome_unknown"
			if tc.committed {
				code = "admission_committed_not_scheduled"
			}
			want := map[string]interface{}{"code": code, "index": float64(0), "count": float64(0), "message": "Batch admission interrupted; do not automatically retry.", "prior_results": []interface{}{}}
			if err := json.Unmarshal(raw, &got); response.StatusCode != http.StatusServiceUnavailable || err != nil || !reflect.DeepEqual(got, want) {
				t.Fatalf("batch response=%d %s, err=%v", response.StatusCode, raw, err)
			}
			if !tc.committed {
				if calls.Load() != 1 {
					t.Fatalf("sync calls=%d, want one admission attempt", calls.Load())
				}
				fixture.restoreStoreHook()
				fixture.restoreStoreHook = nil
			}
			master, err := store.LoadMasterList()
			if err != nil {
				t.Fatal(err)
			}
			if !tc.committed && len(master.Downloads) != 0 {
				t.Fatalf("unknown batch fabricated history: %#v", master.Downloads)
			}
			if tc.committed {
				if len(master.Downloads) != 1 {
					t.Fatalf("committed batch history=%#v", master.Downloads)
				}
				state, err := store.AdmissionState(master.Downloads[0].ID)
				if err != nil || state != store.AdmissionCommitted {
					t.Fatalf("batch committed state=%q err=%v", state, err)
				}
			}
		})
	}
}

func TestSurguiAttemptEnqueueIntentFailureAPIRedaction(t *testing.T) {
	const authToken = "surgui-test-token-attempt-intent-api-redaction-0123456789abcdef"
	const (
		requestID = "surgui-attempt-api-redaction"
		filename  = "api-redacted-admission.bin"
	)
	fixture := setupSurguiAttemptAdmissionAPIFixture(t, authToken)
	const (
		redactionSentinel = "SURGUI_SENSITIVE_API_ADMISSION_SENTINEL_2c55"
		causeSentinel     = "SURGUI_SENSITIVE_API_ADMISSION_CAUSE_SENTINEL_8d4e"
	)
	sensitivePath := filepath.Join(fixture.stateDir, "private-state-dir", redactionSentinel+".gob")
	var syncHookCalls atomic.Int32
	fixture.restoreStoreHook = store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
		if syncPath != fixture.admissionPath {
			return real(syncPath)
		}
		syncHookCalls.Add(1)
		return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, causeSentinel, sensitivePath)
	})

	code, raw := postSurguiAttemptDownload(t, fixture.daemon, fixture.authToken, requestID, map[string]interface{}{
		"url":                    fixture.origin.URL + "/api-redacted-admission",
		"path":                   fixture.downloadDir,
		"filename":               filename,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	})
	if calls := syncHookCalls.Load(); calls != 1 {
		t.Fatalf("admission sync hook calls = %d, want exactly 1", calls)
	}
	if code != http.StatusServiceUnavailable {
		t.Fatalf("download API admission failure returned %d, want 503 (body %q)", code, raw)
	}
	const expectedMessage = "download admission could not be confirmed"
	if got := string(raw); got != expectedMessage+"\n" {
		t.Fatalf("download API admission failure response = %q, want exact sanitized admission result %q", got, expectedMessage+"\n")
	}
	for _, sensitive := range []string{redactionSentinel, sensitivePath, fixture.stateRoot, fixture.stateDir, causeSentinel, "injected admission"} {
		if bytes.Contains(raw, []byte(sensitive)) {
			t.Fatalf("download API leaked sensitive value %q in %q", sensitive, raw)
		}
	}
	workingPath := filepath.Join(fixture.downloadDir, filename) + types.IncompleteSuffix
	if info, err := os.Lstat(workingPath); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("download API admission failure did not retain working reservation: %v %v", info, err)
	}
	if _, err := os.Lstat(filepath.Join(fixture.downloadDir, filename)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("download API admission failure created final destination: %v", err)
	}
	entries, err := os.ReadDir(fixture.downloadDir)
	if err != nil || len(entries) != 1 || entries[0].Name() != filename+types.IncompleteSuffix {
		t.Fatalf("download API admission failure changed destination artifacts: %v %v", entries, err)
	}
	if record, err := store.GetDownload(requestID); err != nil || record != nil {
		t.Fatalf("download API admission failure persisted target record: %#v %v", record, err)
	}
	if _, err := os.Lstat(filepath.Join(fixture.stateDir, "details", requestID+".gob")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("download API admission failure persisted target detail: %v", err)
	}
}

func TestSurguiAttemptRetirementFenceAndNewerArtifactProtection(t *testing.T) {
	const authToken = "surgui-test-token-attempt-retire-0123456789abcdef"
	const filename = "surgui-attempt-retire.bin"
	const oldID = "surgui-attempt-old-retired"
	const oldURL = "https://example.invalid/old-attempt"
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = false
		settings.Extension.ExtensionPrompt.Value = false
	})
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:         oldID,
		URL:        oldURL,
		URLHash:    store.URLHash(oldURL),
		Filename:   filename,
		OutputPath: dir,
		DestPath:   target,
		Status:     "error",
	}); err != nil {
		t.Fatalf("seed old attempt record failed")
	}

	payload := []byte("new attempt held payload that delayed stale events must not touch")
	origin := newSurguiCollisionHeldOrigin(t, filename, payload)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })

	fields := map[string]interface{}{
		"url":                    origin.server.URL + "/new-attempt",
		"skip_approval":          false,
		"collision_policy":       "ask",
		"skip_duplicate_warning": true,
	}
	code, raw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if code != http.StatusOK {
		t.Fatalf("new attempt add returned %d, want 200", code)
	}
	newID, _ := decodeSurguiAttemptQueued(t, raw)
	if newID == oldID {
		t.Fatal("new attempt reused old attempt id")
	}
	select {
	case <-origin.started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for new attempt transfer to start")
	}
	workingSnapshot := waitSurguiCollisionWorkingPrefix(t, working, origin.prefix)
	waitSurguiCollisionDownloadStatus(t, newID, "downloading")

	// Active duplicate blocking remains intact for the same URL.
	dupCode, dupRaw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if dupCode != http.StatusConflict {
		t.Fatalf("active duplicate returned %d, want 409", dupCode)
	}
	if !bytes.Contains(dupRaw, []byte("Download rejected: Duplicate download detected (Headless mode)")) {
		t.Fatal("active duplicate did not return the exact duplicate rejection")
	}
	if bytes.Contains(dupRaw, []byte("decision_id")) {
		t.Fatal("active duplicate incorrectly created a collision decision")
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, workingSnapshot) {
		t.Fatalf("active duplicate changed working artifact")
	}

	// A removal event for an active attempt must fail closed.
	if err := setup.service.Publish(types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: newID,
		Filename:   filename,
		DestPath:   target,
		Completed:  false,
	}); err != nil {
		t.Fatalf("publish active removal event failed")
	}
	// Removing the old record while the newer path owner is active must delete
	// only the old row, not the new attempt's working artifact.
	if err := setup.service.Delete(oldID); err != nil {
		t.Fatalf("delete old attempt failed")
	}
	waitSurguiAttemptRecordAbsent(t, oldID)
	if record, err := store.GetDownload(newID); err != nil || record == nil || record.Status != "downloading" {
		t.Fatalf("removal event affected active newer attempt record")
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, workingSnapshot) {
		t.Fatalf("removal event deleted or changed newer working artifact")
	}

	// Delayed queued/start/error/pause/completion/removal events for the retired
	// attempt must neither recreate its row nor affect the later attempt.
	delayed := []types.DownloadEvent{
		{Type: types.EventQueued, DownloadID: oldID, URL: oldURL, Filename: filename, DestPath: target},
		{Type: types.EventStarted, DownloadID: oldID, URL: oldURL, Filename: filename, DestPath: target},
		{Type: types.EventError, DownloadID: oldID, URL: oldURL, Filename: filename, DestPath: target, Err: errors.New("delayed stale failure")},
		{Type: types.EventPaused, DownloadID: oldID, URL: oldURL, Filename: filename, DestPath: target, State: &types.DownloadRecord{
			ID: oldID, URL: oldURL, DestPath: target, Filename: filename, TotalSize: int64(len(payload)), Downloaded: 1,
		}},
		{Type: types.EventComplete, DownloadID: oldID, Filename: filename, DestPath: target, Total: int64(len(payload))},
		{Type: types.EventRemoved, DownloadID: oldID, Filename: filename, DestPath: target, Completed: false},
	}
	for _, event := range delayed {
		if err := setup.service.Publish(event); err != nil {
			t.Fatalf("publish delayed stale event failed")
		}
	}
	origin.release()

	// The new attempt may complete immediately after release; wait for its
	// authoritative persisted completion and verify the delayed events were
	// drained before it.
	completed := waitSurguiCollisionDownloadStatus(t, newID, "completed")
	if completed.DestPath != target || completed.Downloaded != int64(len(payload)) {
		t.Fatalf("new attempt completed record has wrong destination/size")
	}
	if data, err := os.ReadFile(target); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("new attempt final file missing or changed")
	}
	if _, err := os.Stat(working); !os.IsNotExist(err) {
		t.Fatalf("new attempt working file remained after completion")
	}
	if old, err := store.GetDownload(oldID); err != nil || old != nil {
		t.Fatalf("delayed stale event recreated retired record")
	}

	// Reusing the retired id in this process fails closed and leaves no artifacts.
	reuseDir := t.TempDir()
	reuseFields := map[string]interface{}{
		"url":                    origin.server.URL + "/new-attempt",
		"path":                   reuseDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	reuseCode, _ := postSurguiAttemptDownload(t, daemon, authToken, oldID, reuseFields)
	if reuseCode != http.StatusConflict {
		t.Fatalf("retired id reuse returned %d, want 409", reuseCode)
	}
	if old, err := store.GetDownload(oldID); err != nil || old != nil {
		t.Fatalf("retired id reuse recreated retired record")
	}
	entries, err := os.ReadDir(reuseDir)
	if err != nil {
		t.Fatalf("enumerate retired id reuse directory failed")
	}
	if len(entries) != 0 {
		t.Fatalf("retired id reuse left artifacts in rejected destination")
	}
}

func TestSurguiAttemptLegacyRestartAndSafeRemoval(t *testing.T) {
	const authToken = "surgui-test-token-attempt-legacy-0123456789abcdef"
	const filename = "surgui-attempt-legacy.bin"
	const legacyID = "surgui-attempt-legacy-completed"
	const legacyURL = "https://example.invalid/legacy-completed"
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir, func(settings *config.Settings) {
		settings.General.WarnOnDuplicate.Value = true
		settings.Extension.ExtensionPrompt.Value = false
	})
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	legacyPath := filepath.Join(dir, filename)
	legacyBytes := []byte("legacy completed user file bytes")
	if err := os.WriteFile(legacyPath, legacyBytes, 0o600); err != nil {
		t.Fatalf("seed legacy file failed")
	}
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:          legacyID,
		URL:         legacyURL,
		URLHash:     store.URLHash(legacyURL),
		Filename:    filename,
		OutputPath:  dir,
		DestPath:    legacyPath,
		Status:      "completed",
		Downloaded:  int64(len(legacyBytes)),
		TotalSize:   int64(len(legacyBytes)),
		CompletedAt: time.Now().Unix(),
	}); err != nil {
		t.Fatalf("seed legacy record failed")
	}

	stateDir := config.GetStateDir()
	store.CloseDB()
	store.Configure(filepath.Join(stateDir, "surge.db"))
	legacy, err := store.GetDownload(legacyID)
	if err != nil || legacy == nil || legacy.Status != "completed" || legacy.DestPath != legacyPath {
		t.Fatalf("legacy completed record did not survive store reload")
	}
	statuses, err := setup.service.List()
	if err != nil {
		t.Fatalf("list after simulated restart failed")
	}
	foundLegacy := false
	for _, status := range statuses {
		if status.ID == legacyID && status.Status == "completed" && status.DestPath == legacyPath {
			foundLegacy = true
			break
		}
	}
	if !foundLegacy {
		t.Fatal("legacy completed record was not listed after simulated restart")
	}

	payload := []byte("new attempt payload beside legacy record")
	origin, _ := newSurguiCollisionBoundedOrigin(t, filename, payload)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })
	newDir := t.TempDir()
	fields := map[string]interface{}{
		"url":                    origin.URL + "/legacy-new",
		"path":                   newDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	collisionCode, _ := postSurguiAttemptDownload(t, daemon, authToken, legacyID, fields)
	if collisionCode != http.StatusConflict {
		t.Fatalf("provided id colliding with legacy record returned %d, want 409", collisionCode)
	}
	if record, err := store.GetDownload(legacyID); err != nil || record == nil || record.Status != "completed" || record.DestPath != legacyPath {
		t.Fatalf("legacy record changed after provided id collision")
	}
	if data, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(data, legacyBytes) {
		t.Fatalf("legacy file changed after provided id collision")
	}

	newCode, newRaw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if newCode != http.StatusOK {
		t.Fatalf("new attempt beside legacy record returned %d, want 200", newCode)
	}
	newID, _ := decodeSurguiAttemptQueued(t, newRaw)
	if newID == legacyID {
		t.Fatal("new attempt reused legacy record id")
	}
	waitSurguiCollisionDownloadStatus(t, newID, "completed")
	if data, err := os.ReadFile(filepath.Join(newDir, filename)); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("new attempt beside legacy record did not complete correctly")
	}

	deleteCode, _ := deleteSurguiAttemptRecord(t, daemon, authToken, legacyID)
	if deleteCode != http.StatusOK {
		t.Fatalf("delete legacy completed record returned %d, want 200", deleteCode)
	}
	waitSurguiAttemptRecordAbsent(t, legacyID)
	if data, err := os.ReadFile(legacyPath); err != nil || !bytes.Equal(data, legacyBytes) {
		t.Fatalf("delete removed or changed legacy completed user file")
	}
	if record, err := store.GetDownload(newID); err != nil || record == nil || record.Status != "completed" {
		t.Fatalf("delete legacy record affected newer attempt record")
	}

	store.CloseDB()
	store.Configure(filepath.Join(stateDir, "surge.db"))
	if old, err := store.GetDownload(legacyID); err != nil || old != nil {
		t.Fatalf("deleted legacy record reappeared after store reload")
	}
	if state, err := store.AttemptIdentityState(legacyID); err != nil || state != store.AttemptRetirementRetired {
		t.Fatalf("retired legacy identity after reload = %q (%v), want retired", state, err)
	}
	if current, err := store.GetDownload(newID); err != nil || current == nil || current.Status != "completed" {
		t.Fatalf("new attempt did not survive store reload")
	}
	staleDir := t.TempDir()
	staleFields := map[string]interface{}{
		"url":                    origin.URL + "/legacy-new",
		"path":                   staleDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	staleCode, _ := postSurguiAttemptDownload(t, daemon, authToken, legacyID, staleFields)
	if staleCode != http.StatusConflict {
		t.Fatalf("stale request reusing retired legacy id after restart returned %d, want 409", staleCode)
	}
	if entries, err := os.ReadDir(staleDir); err != nil || len(entries) != 0 {
		t.Fatalf("stale retired-id request left artifacts after restart: %v %v", entries, err)
	}
	if old, err := store.GetDownload(legacyID); err != nil || old != nil {
		t.Fatalf("stale retired-id request recreated legacy record")
	}

	customID := "surgui-attempt-fresh-provided"
	customDir := t.TempDir()
	customFields := map[string]interface{}{
		"url":                    origin.URL + "/fresh-provided",
		"path":                   customDir,
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	customCode, customRaw := postSurguiAttemptDownload(t, daemon, authToken, customID, customFields)
	if customCode != http.StatusOK {
		t.Fatalf("fresh provided id beside legacy returned %d, want 200", customCode)
	}
	gotCustomID, _ := decodeSurguiAttemptQueued(t, customRaw)
	if gotCustomID != customID {
		t.Fatal("fresh provided id was not preserved after reload")
	}
	waitSurguiCollisionDownloadStatus(t, customID, "completed")
	if data, err := os.ReadFile(filepath.Join(customDir, filename)); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("fresh provided id did not complete correctly after reload")
	}
}

func TestSurguiAttemptDefaultFinalizationRejectsLateDestinationAndRetainsFiles(t *testing.T) {
	const authToken = "surgui-test-token-attempt-default-finalize-0123456789abcdef"
	const filename = "surgui-attempt-default-finalize.bin"
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir)
	previousProgram := serverProgram
	serverProgram = nil
	t.Cleanup(func() { serverProgram = previousProgram })

	payload := []byte("default finalization payload that must not replace a late destination")
	origin := newSurguiCollisionHeldOrigin(t, filename, payload)
	daemon := httptest.NewServer(corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux))))
	t.Cleanup(func() { closeSurguiCollisionTestServer(t, daemon) })

	fields := map[string]interface{}{
		"url":                    origin.server.URL + "/default-finalize",
		"skip_approval":          false,
		"skip_duplicate_warning": true,
	}
	code, raw := postSurguiAttemptDownload(t, daemon, authToken, "", fields)
	if code != http.StatusOK {
		t.Fatalf("default add returned %d, want 200: %s", code, raw)
	}
	id, gotFilename := decodeSurguiAttemptQueued(t, raw)
	if gotFilename != filename {
		t.Fatalf("default add filename = %q, want %q", gotFilename, filename)
	}
	select {
	case <-origin.started:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for default transfer to start")
	}
	targetPath := filepath.Join(dir, filename)
	workingPath := targetPath + types.IncompleteSuffix
	waitSurguiCollisionWorkingPrefix(t, workingPath, origin.prefix)
	waitSurguiCollisionDownloadStatus(t, id, "downloading")

	lateUserBytes := []byte("late user destination bytes must never be overwritten")
	if err := os.WriteFile(targetPath, lateUserBytes, 0o600); err != nil {
		t.Fatalf("seed late destination: %v", err)
	}
	origin.release()

	record := waitSurguiCollisionDownloadStatus(t, id, "error")
	if record.ErrorCode != "destination_exists" {
		t.Fatalf("default finalization error code = %q, want destination_exists", record.ErrorCode)
	}
	if record.DestPath != targetPath {
		t.Fatalf("failed finalization destPath = %q, want %q", record.DestPath, targetPath)
	}
	if data, err := os.ReadFile(targetPath); err != nil || !bytes.Equal(data, lateUserBytes) {
		t.Fatalf("default finalization overwrote late user destination: %q %v", data, err)
	}
	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("failed default finalization changed working bytes: %q %v", data, err)
	}

	deleteCode, _ := deleteSurguiAttemptRecord(t, daemon, authToken, id)
	if deleteCode != http.StatusOK {
		t.Fatalf("delete after failed finalization returned %d, want 200", deleteCode)
	}
	waitSurguiAttemptRecordAbsent(t, id)
	if data, err := os.ReadFile(targetPath); err != nil || !bytes.Equal(data, lateUserBytes) {
		t.Fatalf("record removal changed the completed/user destination: %q %v", data, err)
	}
	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("record removal removed or changed the incomplete working file: %q %v", data, err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
		t.Fatalf("retired identity after failed-finalization removal = %q (%v), want retired", state, err)
	}
}

func TestSurguiAttemptPurgeFailsClosedWithoutDeleting(t *testing.T) {
	dir := t.TempDir()
	setup := setupSurguiCollisionAPI(t, dir)

	const id = "surgui-attempt-purge-closed"
	const filename = "purge-closed.bin"
	url := "https://example.invalid/purge-closed"
	finalPath := filepath.Join(dir, filename)
	workingPath := finalPath + types.IncompleteSuffix
	finalBytes := []byte("completed final bytes must survive purge rejection")
	workingBytes := []byte("incomplete working bytes must survive purge rejection")
	if err := os.WriteFile(finalPath, finalBytes, 0o600); err != nil {
		t.Fatalf("seed final file: %v", err)
	}
	if err := os.WriteFile(workingPath, workingBytes, 0o600); err != nil {
		t.Fatalf("seed incomplete file: %v", err)
	}
	record := types.DownloadRecord{
		ID: id, URL: url, URLHash: store.URLHash(url),
		Filename: filename, OutputPath: dir, DestPath: finalPath, Status: "completed",
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	if err := store.SaveStateWithOptions(url, finalPath, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed detail: %v", err)
	}
	if states, err := store.LoadStates([]string{id}); err != nil || states[id] == nil {
		t.Fatalf("detail fixture missing: %#v %v", states, err)
	}

	if err := setup.service.Purge(id); !errors.Is(err, types.ErrFileDeleteUnsupported) {
		t.Fatalf("Purge = %v, want ErrFileDeleteUnsupported", err)
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/purge?id="+id, nil)
	setup.mux.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusConflict {
		t.Fatalf("/purge status = %d, want 409", recorder.Code)
	}
	if current, err := store.GetDownloadStrict(id); err != nil || current == nil || current.Status != "completed" {
		t.Fatalf("rejected Purge changed record: %#v %v", current, err)
	}
	if states, err := store.LoadStates([]string{id}); err != nil || states[id] == nil {
		t.Fatalf("rejected Purge removed detail state: %#v %v", states, err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
		t.Fatalf("rejected Purge changed identity state: %q %v", state, err)
	}
	if data, err := os.ReadFile(finalPath); err != nil || !bytes.Equal(data, finalBytes) {
		t.Fatalf("rejected Purge changed final file: %q %v", data, err)
	}
	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, workingBytes) {
		t.Fatalf("rejected Purge changed incomplete file: %q %v", data, err)
	}

	if err := setup.service.Delete(id); err != nil {
		t.Fatalf("record-only Delete after rejected Purge = %v", err)
	}
	waitSurguiAttemptRecordAbsent(t, id)
	if data, err := os.ReadFile(finalPath); err != nil || !bytes.Equal(data, finalBytes) {
		t.Fatalf("record-only Delete changed final user file: %q %v", data, err)
	}
	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, workingBytes) {
		t.Fatalf("record-only Delete changed incomplete file: %q %v", data, err)
	}
	if states, err := store.LoadStates([]string{id}); err != nil || states[id] != nil {
		t.Fatalf("record-only Delete retained detail state: %#v %v", states, err)
	}
}

func TestSurguiAttemptRecordRemovalHelpRetainsIncompleteFile(t *testing.T) {
	text := rmCmd.Short + "\n" + rmCmd.Long
	if !strings.Contains(rmCmd.Short, "without deleting") {
		t.Fatalf("rm Short does not state files are preserved: %q", rmCmd.Short)
	}
	if !strings.Contains(text, "incomplete .surge working files are preserved") {
		t.Fatalf("rm help does not state incomplete working files are preserved: %q", text)
	}
	if !strings.Contains(text, "--purge is disabled") {
		t.Fatalf("rm help does not state --purge is disabled: %q", text)
	}
	if strings.Contains(text, "unfinished working file") {
		t.Fatalf("rm help still claims unfinished working file deletion: %q", text)
	}
	purgeFlag := rmCmd.Flags().Lookup("purge")
	if purgeFlag == nil || !strings.Contains(purgeFlag.Usage, "Disabled") || !strings.Contains(purgeFlag.Usage, "preserves") {
		t.Fatalf("rm --purge flag help is inconsistent: %+v", purgeFlag)
	}
}

func TestSurguiAttemptStartupIntegrityDefersManagedCleanup(t *testing.T) {
	const managedID = "surgui-startup-managed-deferred"
	const legacyID = "surgui-startup-legacy-deferred"
	const managedName = "startup-managed-deferred.bin"
	const legacyName = "startup-legacy-deferred.bin"
	dir := t.TempDir()
	setupSurguiCollisionAPI(t, dir)
	root := store.StateDirectory()
	managedDest := filepath.Join(dir, managedName)
	legacyDest := filepath.Join(dir, legacyName)
	managedURL := "https://example.invalid/startup-managed-deferred"
	legacyURL := "https://example.invalid/startup-legacy-deferred"
	if err := store.AddToMasterListStrict(types.DownloadRecord{
		ID: managedID, URL: managedURL, URLHash: store.URLHash(managedURL),
		Filename: managedName, OutputPath: dir, DestPath: managedDest,
		Status: "downloading", AdmissionManaged: true,
	}); err != nil {
		t.Fatalf("seed downloading managed master row: %v", err)
	}
	if err := store.AddToMasterList(types.DownloadRecord{
		ID: legacyID, URL: legacyURL, URLHash: store.URLHash(legacyURL),
		Filename: legacyName, OutputPath: dir, DestPath: legacyDest,
		Status: "paused",
	}); err != nil {
		t.Fatalf("seed unrelated legacy master row: %v", err)
	}
	if err := store.SaveStateWithOptions(managedURL, managedDest, &types.DownloadRecord{
		ID: managedID, URL: managedURL, URLHash: store.URLHash(managedURL),
		Filename: managedName, DestPath: managedDest, Status: "downloading",
	}, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed managed detail state: %v", err)
	}
	if err := store.SaveStateWithOptions(legacyURL, legacyDest, &types.DownloadRecord{
		ID: legacyID, URL: legacyURL, URLHash: store.URLHash(legacyURL),
		Filename: legacyName, DestPath: legacyDest, Status: "paused",
	}, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed legacy detail state: %v", err)
	}
	legacyWorking := legacyDest + types.IncompleteSuffix
	legacyWorkingBytes := []byte("unrelated legacy synthetic working bytes")
	if err := os.WriteFile(legacyWorking, legacyWorkingBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated legacy working file: %v", err)
	}
	masterPath := filepath.Join(root, "master.gob")
	managedDetailPath := filepath.Join(root, "details", managedID+".gob")
	legacyDetailPath := filepath.Join(root, "details", legacyID+".gob")
	paths := []string{masterPath, managedDetailPath, legacyDetailPath}
	before := make(map[string][]byte, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read startup deferral fixture before operation: %v", err)
		}
		before[path] = append([]byte(nil), data...)
	}
	normalized, err := store.NormalizeStaleDownloads()
	if normalized != 0 || err == nil || !errors.Is(err, store.ErrStartupCleanupDeferred) {
		t.Fatalf("NormalizeStaleDownloads() = %d, %v; want 0, ErrStartupCleanupDeferred", normalized, err)
	}
	if err.Error() != store.ErrStartupCleanupDeferred.Error() || strings.Contains(err.Error(), root) {
		t.Fatalf("NormalizeStaleDownloads error = %q; want stable sanitized message without paths", err.Error())
	}
	msg := runStartupIntegrityCheck()
	if !strings.Contains(msg, "Startup integrity check failed") || !strings.Contains(msg, store.ErrStartupCleanupDeferred.Error()) {
		t.Fatalf("startup integrity deferral message = %q; want sanitized fail-closed deferral", msg)
	}
	if strings.Contains(msg, root) || strings.Contains(msg, dir) {
		t.Fatalf("startup integrity deferral leaked a state or download path: %q", msg)
	}
	for _, path := range paths {
		after, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(before[path], after) {
			t.Fatalf("deferred startup cleanup changed persisted bytes for %s: %v", path, err)
		}
	}
	managedRecord, err := store.GetDownloadStrict(managedID)
	if err != nil || managedRecord == nil {
		t.Fatalf("deferred startup cleanup lost managed record: %#v %v", managedRecord, err)
	}
	if managedRecord.Status != "downloading" || !managedRecord.AdmissionManaged {
		t.Fatalf("deferred normalization changed managed record: %#v", managedRecord)
	}
	legacyRecord, err := store.GetDownloadStrict(legacyID)
	if err != nil || legacyRecord == nil || legacyRecord.Status != "paused" {
		t.Fatalf("deferred startup cleanup changed unrelated legacy record: %#v %v", legacyRecord, err)
	}
	managedWorking := managedDest + types.IncompleteSuffix
	if _, err := os.Stat(managedWorking); !os.IsNotExist(err) {
		t.Fatalf("deferred startup cleanup created or changed missing managed working file %s: %v", managedWorking, err)
	}
	legacyWorkingAfter, err := os.ReadFile(legacyWorking)
	if err != nil || !bytes.Equal(legacyWorkingAfter, legacyWorkingBytes) {
		t.Fatalf("deferred startup cleanup changed unrelated legacy working file %s: %q, err=%v", legacyWorking, legacyWorkingAfter, err)
	}
}

func TestSurguiAttemptStartupIntegrityRetainsRemovedWorkingFileBesideActive(t *testing.T) {
	t.Run("beside_active", func(t *testing.T) {
		const activeID = "surgui-attempt-startup-integrity-active"
		const removedID = "surgui-attempt-startup-integrity-removed"
		const activeName = "startup-integrity-active.bin"
		const removedName = "startup-integrity-removed.bin"
		dir := t.TempDir()
		setup := setupSurguiCollisionAPI(t, dir)
		activeTarget := filepath.Join(dir, activeName)
		removedTarget := filepath.Join(dir, removedName)
		activeWorking := activeTarget + types.IncompleteSuffix
		removedWorking := removedTarget + types.IncompleteSuffix
		activeBytes := []byte("active working bytes that startup integrity must retain")
		removedBytes := []byte("removed record working bytes retained intentionally beside another record")
		if err := os.WriteFile(activeWorking, activeBytes, 0o600); err != nil {
			t.Fatalf("seed active working file: %v", err)
		}
		if err := os.WriteFile(removedWorking, removedBytes, 0o600); err != nil {
			t.Fatalf("seed intentionally retained working file: %v", err)
		}
		activeURL := "https://example.invalid/startup-active"
		removedURL := "https://example.invalid/startup-removed"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: activeID, URL: activeURL, URLHash: store.URLHash(activeURL),
			Filename: activeName, OutputPath: dir, DestPath: activeTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed active record: %v", err)
		}
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: removedID, URL: removedURL, URLHash: store.URLHash(removedURL),
			Filename: removedName, OutputPath: dir, DestPath: removedTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed removed record: %v", err)
		}

		if err := setup.service.Delete(removedID); err != nil {
			t.Fatalf("record-only Delete of removed record = %v", err)
		}
		waitSurguiAttemptRecordAbsent(t, removedID)
		if record, err := store.GetDownloadStrict(activeID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("active record changed before startup integrity: %#v %v", record, err)
		}
		if data, err := os.ReadFile(removedWorking); err != nil || !bytes.Equal(data, removedBytes) {
			t.Fatalf("record removal changed intentionally retained .surge bytes: %q %v", data, err)
		}

		msg := runStartupIntegrityCheck()
		if msg != "" {
			t.Fatalf("startup integrity with healthy active record = %q, want no removal message", msg)
		}
		if record, err := store.GetDownloadStrict(activeID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("startup integrity changed active record: %#v %v", record, err)
		}
		if record, err := store.GetDownloadStrict(removedID); err != nil || record != nil {
			t.Fatalf("startup integrity recreated removed record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(activeWorking); err != nil || !bytes.Equal(data, activeBytes) {
			t.Fatalf("startup integrity changed active working bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(removedWorking); err != nil || !bytes.Equal(data, removedBytes) {
			t.Fatalf("startup integrity deleted or changed retained removed-record working bytes: %q %v", data, err)
		}
	})

	t.Run("shared_path_retained_partial", func(t *testing.T) {
		const activeID = "surgui-attempt-startup-shared-active"
		const removedID = "surgui-attempt-startup-shared-removed"
		const sharedName = "startup-shared-pathname.bin"
		dir := t.TempDir()
		setup := setupSurguiCollisionAPI(t, dir)
		sharedTarget := filepath.Join(dir, sharedName)
		sharedWorking := sharedTarget + types.IncompleteSuffix
		activeOriginal := []byte("active record bytes before another attempt retained the path")
		retainedBytes := []byte("removed attempt partial bytes intentionally retained at the same pathname")
		if err := os.WriteFile(sharedWorking, activeOriginal, 0o600); err != nil {
			t.Fatalf("seed active working file: %v", err)
		}
		activeURL := "https://example.invalid/startup-shared-active"
		removedURL := "https://example.invalid/startup-shared-removed"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: activeID, URL: activeURL, URLHash: store.URLHash(activeURL),
			Filename: sharedName, OutputPath: dir, DestPath: sharedTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed active record: %v", err)
		}
		activeRecord := &types.DownloadRecord{
			ID: activeID, URL: activeURL, DestPath: sharedTarget,
			Filename: sharedName, Status: "paused",
		}
		if err := store.SaveState(activeURL, sharedTarget, activeRecord); err != nil {
			t.Fatalf("seed active detail hash: %v", err)
		}
		removedRecord := &types.DownloadRecord{
			ID: removedID, URL: removedURL, DestPath: sharedTarget,
			Filename: sharedName, Status: "paused",
		}
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: removedID, URL: removedURL, URLHash: store.URLHash(removedURL),
			Filename: sharedName, OutputPath: dir, DestPath: sharedTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed removed record: %v", err)
		}
		if err := store.SaveStateWithOptions(removedURL, sharedTarget, removedRecord, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed removed detail: %v", err)
		}
		// The removed attempt's retained partial occupies the same pathname
		// after its record is gone, so the active record's stored hash differs.
		if err := os.WriteFile(sharedWorking, retainedBytes, 0o600); err != nil {
			t.Fatalf("write retained partial bytes: %v", err)
		}
		if err := setup.service.Delete(removedID); err != nil {
			t.Fatalf("record-only Delete of shared-path removed record = %v", err)
		}
		waitSurguiAttemptRecordAbsent(t, removedID)
		if record, err := store.GetDownloadStrict(activeID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("active record changed before shared-path integrity check: %#v %v", record, err)
		}
		if data, err := os.ReadFile(sharedWorking); err != nil || !bytes.Equal(data, retainedBytes) {
			t.Fatalf("record removal changed retained shared-path bytes: %q %v", data, err)
		}

		msg := runStartupIntegrityCheck()
		if !strings.Contains(msg, "removed 1 corrupted downloads") {
			t.Fatalf("startup integrity message = %q, want one corrupted download removed", msg)
		}
		if record, err := store.GetDownloadStrict(activeID); err != nil || record != nil {
			t.Fatalf("hash-mismatched active record remained resumable: %#v %v", record, err)
		}
		if record, err := store.GetDownloadStrict(removedID); err != nil || record != nil {
			t.Fatalf("startup integrity recreated removed shared-path record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(sharedWorking); err != nil || !bytes.Equal(data, retainedBytes) {
			t.Fatalf("startup integrity deleted or changed shared-path retained partial: %q %v", data, err)
		}
		if _, err := os.Stat(sharedTarget); !os.IsNotExist(err) {
			t.Fatalf("startup integrity published a final artifact after hash mismatch: %v", err)
		}
	})

	t.Run("hash_mismatch_later_error_preserves_detail_until_durable", func(t *testing.T) {
		const firstID = "surgui-attempt-integrity-fail-closed"
		const secondID = "surgui-attempt-integrity-later-error"
		const firstName = "integrity-fail-closed.bin"
		const secondName = "integrity-later-error.bin"
		dir := t.TempDir()
		setup := setupSurguiCollisionAPI(t, dir)
		root := store.StateDirectory()
		firstTarget := filepath.Join(dir, firstName)
		secondTarget := filepath.Join(dir, secondName)
		firstWorking := firstTarget + types.IncompleteSuffix
		secondWorking := secondTarget + types.IncompleteSuffix
		original := []byte("original working bytes hashed at pause")
		tampered := []byte("retained working bytes differing from recorded hash")
		secondBytes := []byte("second record working bytes")
		if err := os.WriteFile(firstWorking, original, 0o600); err != nil {
			t.Fatalf("seed first working file: %v", err)
		}
		if err := os.WriteFile(secondWorking, secondBytes, 0o600); err != nil {
			t.Fatalf("seed second working file: %v", err)
		}
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				actualGets.Add(1)
				_, _ = w.Write([]byte("x"))
			}
		}))
		t.Cleanup(origin.Close)
		firstURL := origin.URL + "/first"
		secondURL := origin.URL + "/second"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: firstID, URL: firstURL, URLHash: store.URLHash(firstURL),
			Filename: firstName, OutputPath: dir, DestPath: firstTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed first master record: %v", err)
		}
		firstRecord := &types.DownloadRecord{ID: firstID, URL: firstURL, DestPath: firstTarget, Filename: firstName, Status: "paused"}
		if err := store.SaveState(firstURL, firstTarget, firstRecord); err != nil {
			t.Fatalf("seed first detail hash: %v", err)
		}
		if err := os.WriteFile(firstWorking, tampered, 0o600); err != nil {
			t.Fatalf("tamper first working file: %v", err)
		}
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: secondID, URL: secondURL, URLHash: store.URLHash(secondURL),
			Filename: secondName, OutputPath: dir, DestPath: secondTarget, Status: "paused",
		}); err != nil {
			t.Fatalf("seed second master record: %v", err)
		}
		secondRecord := &types.DownloadRecord{ID: secondID, URL: secondURL, DestPath: secondTarget, Filename: secondName, Status: "paused"}
		if err := store.SaveState(secondURL, secondTarget, secondRecord); err != nil {
			t.Fatalf("seed second detail hash: %v", err)
		}
		// Replace the second working file with a directory so hash verification
		// returns an error after the first mismatch and before master mutation.
		if err := os.Remove(secondWorking); err != nil {
			t.Fatalf("remove second working file: %v", err)
		}
		if err := os.Mkdir(secondWorking, 0o700); err != nil {
			t.Fatalf("block second working file: %v", err)
		}
		firstDetail := filepath.Join(root, "details", firstID+".gob")
		firstDetailBefore, err := os.ReadFile(firstDetail)
		if err != nil {
			t.Fatalf("read first detail before integrity check: %v", err)
		}

		msg := runStartupIntegrityCheck()
		if !strings.Contains(msg, "Startup integrity check failed") {
			t.Fatalf("startup integrity with later error = %q, want fail-closed warning", msg)
		}
		if record, err := store.GetDownloadStrict(firstID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("first master record changed before durable invalidation: %#v %v", record, err)
		}
		if record, err := store.GetDownloadStrict(secondID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("second master record changed before durable invalidation: %#v %v", record, err)
		}
		if data, err := os.ReadFile(firstDetail); err != nil || !bytes.Equal(data, firstDetailBefore) {
			t.Fatalf("first detail/hash was not preserved before durable invalidation: %q %v", data, err)
		}
		if data, err := os.ReadFile(firstWorking); err != nil || !bytes.Equal(data, tampered) {
			t.Fatalf("first .surge bytes changed before durable invalidation: %q %v", data, err)
		}

		if msg := runStartupIntegrityCheck(); !strings.Contains(msg, "Startup integrity check failed") {
			t.Fatalf("repeated startup integrity with later error = %q, want fail-closed warning", msg)
		}
		if record, err := store.GetDownloadStrict(firstID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("repeated integrity check changed surviving master record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(firstDetail); err != nil || !bytes.Equal(data, firstDetailBefore) {
			t.Fatalf("repeated integrity check changed preserved detail/hash: %q %v", data, err)
		}

		store.CloseDB()
		store.Configure(filepath.Join(root, "surge.db"))
		if err := setup.service.Resume(firstID); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("Resume with preserved mismatched hash after restart = %v, want ErrIntegrityMismatch", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("Resume after failed integrity check started %d transfers", got)
		}
		if status := setup.pool.GetStatus(firstID); status != nil {
			t.Fatalf("Resume after failed integrity check admitted task: %+v", status)
		}

		if err := os.Remove(secondWorking); err != nil {
			t.Fatalf("remove second blocking directory: %v", err)
		}
		if err := os.WriteFile(secondWorking, secondBytes, 0o600); err != nil {
			t.Fatalf("restore second working bytes: %v", err)
		}
		msg = runStartupIntegrityCheck()
		if !strings.Contains(msg, "removed 1 corrupted downloads") {
			t.Fatalf("startup integrity after repair = %q, want durable removal of mismatched record", msg)
		}
		if record, err := store.GetDownloadStrict(firstID); err != nil || record != nil {
			t.Fatalf("hash-mismatched record survived durable invalidation: %#v %v", record, err)
		}
		if record, err := store.GetDownloadStrict(secondID); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("repair changed healthy second record: %#v %v", record, err)
		}
		if _, err := os.Stat(firstDetail); !os.IsNotExist(err) {
			t.Fatalf("mismatched detail survived durable invalidation: %v", err)
		}
		if data, err := os.ReadFile(firstWorking); err != nil || !bytes.Equal(data, tampered) {
			t.Fatalf("durable invalidation changed .surge bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(secondWorking); err != nil || !bytes.Equal(data, secondBytes) {
			t.Fatalf("durable invalidation changed second working bytes: %q %v", data, err)
		}

		store.CloseDB()
		store.Configure(filepath.Join(root, "surge.db"))
		if err := setup.service.Resume(firstID); !errors.Is(err, types.ErrNotFound) {
			t.Fatalf("Resume after durable invalidation = %v, want ErrNotFound", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("Resume after durable invalidation started %d transfers", got)
		}
		if status := setup.pool.GetStatus(firstID); status != nil {
			t.Fatalf("Resume after durable invalidation admitted task: %+v", status)
		}
	})

	t.Run("hash_mismatch_master_uncertain_preserves_detail", func(t *testing.T) {
		const id = "surgui-attempt-integrity-master-uncertain"
		const filename = "integrity-master-uncertain.bin"
		dir := t.TempDir()
		setup := setupSurguiCollisionAPI(t, dir)
		root := store.StateDirectory()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		original := []byte("original bytes hashed before tampering")
		tampered := []byte("tampered bytes that must remain unchanged")
		if err := os.WriteFile(working, original, 0o600); err != nil {
			t.Fatalf("seed working file: %v", err)
		}
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				actualGets.Add(1)
				_, _ = w.Write([]byte("x"))
			}
		}))
		t.Cleanup(origin.Close)
		url := origin.URL + "/master-uncertain"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}); err != nil {
			t.Fatalf("seed master record: %v", err)
		}
		record := &types.DownloadRecord{ID: id, URL: url, DestPath: target, Filename: filename, Status: "paused"}
		if err := store.SaveState(url, target, record); err != nil {
			t.Fatalf("seed detail hash: %v", err)
		}
		if err := os.WriteFile(working, tampered, 0o600); err != nil {
			t.Fatalf("tamper working file: %v", err)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil {
			t.Fatalf("read detail before write failure: %v", err)
		}
		masterPath := filepath.Join(root, "master.gob")
		restoreSync := store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
			if path == masterPath {
				return errors.New("injected master write failure")
			}
			return real(path)
		})
		t.Cleanup(restoreSync)
		msg := runStartupIntegrityCheck()
		restoreSync()
		if !strings.Contains(msg, "Startup integrity check failed") {
			t.Fatalf("startup integrity with master write failure = %q, want fail-closed warning", msg)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("master write failure lost or changed detail/hash: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, tampered) {
			t.Fatalf("master write failure changed .surge bytes: %q %v", data, err)
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record != nil {
			t.Fatalf("visible master after rename-then-sync failure = %#v %v, want absent record", record, err)
		}

		store.CloseDB()
		store.Configure(filepath.Join(root, "surge.db"))
		if err := setup.service.Resume(id); !errors.Is(err, types.ErrNotFound) {
			t.Fatalf("Resume after master rename-then-sync failure = %v, want ErrNotFound", err)
		}
		if unavailable, err := store.AttemptIDUnavailable(id); err != nil || !unavailable {
			t.Fatalf("preserved detail did not keep identity unavailable: %v %v", unavailable, err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("Resume after master write failure started %d transfers", got)
		}
		if status := setup.pool.GetStatus(id); status != nil {
			t.Fatalf("Resume after master write failure admitted task: %+v", status)
		}
	})
}

func seedSurguiHTTPRetirementRecord(t *testing.T, root, id, filename string) (string, []byte, []byte, []byte) {
	t.Helper()
	target := filepath.Join(root, filename)
	finalBytes := []byte("http conditional retirement final " + id)
	partialBytes := []byte("http conditional retirement partial " + id)
	backupBytes := []byte("http conditional retirement backup " + id)
	for path, data := range map[string][]byte{
		target:                          finalBytes,
		target + types.IncompleteSuffix: partialBytes,
		target + ".backup":              backupBytes,
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("seed http retirement file %s: %v", path, err)
		}
	}
	url := "https://example.invalid/" + id
	record := types.DownloadRecord{
		ID:         id,
		URL:        url,
		URLHash:    store.URLHash(url),
		Filename:   filename,
		OutputPath: root,
		DestPath:   target,
		Status:     "paused",
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed http retirement master: %v", err)
	}
	if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed http retirement detail: %v", err)
	}
	return target, finalBytes, partialBytes, backupBytes
}

func assertSurguiHTTPRetirementFiles(t *testing.T, target string, finalBytes, partialBytes, backupBytes []byte) {
	t.Helper()
	for path, want := range map[string][]byte{
		target:                          finalBytes,
		target + types.IncompleteSuffix: partialBytes,
		target + ".backup":              backupBytes,
	} {
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("http retirement changed file %s: got %q err=%v want %q", path, got, err, want)
		}
	}
}

func TestSurguiRecordRetirementHTTPConditionalPreservesFilesAndRejectsReplacement(t *testing.T) {
	const authToken = "surgui-test-token-conditional-retire-0123456789abcdef"
	root := t.TempDir()
	setup := setupSurguiCollisionAPI(t, root)
	handler := corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux)))
	request := func(method, target, token, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		if token != "" {
			r.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}
	lookup := func(id string) (int, string, string) {
		t.Helper()
		w := request(http.MethodGet, "/download/incarnation?id="+url.QueryEscape(id), authToken, "")
		if got := w.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("lookup Cache-Control = %q, want no-store", got)
		}
		var payload struct {
			ID          string `json:"id"`
			Incarnation string `json:"incarnation"`
		}
		if w.Code == http.StatusOK {
			if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
				t.Fatalf("decode lookup response: %v", err)
			}
			if payload.ID != id || payload.Incarnation == "" {
				t.Fatalf("lookup payload = %#v, want id %q with non-empty incarnation", payload, id)
			}
		}
		return w.Code, payload.Incarnation, w.Body.String()
	}
	listRow := func(id string) (types.DownloadStatus, string) {
		t.Helper()
		w := request(http.MethodGet, "/list", authToken, "")
		if got := w.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("list Cache-Control = %q, want no-store", got)
		}
		if w.Code != http.StatusOK {
			t.Fatalf("GET /list = %d, want 200: %s", w.Code, w.Body.String())
		}
		var rows []types.DownloadStatus
		if err := json.Unmarshal(w.Body.Bytes(), &rows); err != nil {
			t.Fatalf("decode /list snapshot: %v", err)
		}
		for _, row := range rows {
			if row.ID == id {
				return row, w.Body.String()
			}
		}
		t.Fatalf("GET /list snapshot missing row %q: %s", id, w.Body.String())
		return types.DownloadStatus{}, w.Body.String()
	}
	retire := func(id, incarnation string) *httptest.ResponseRecorder {
		t.Helper()
		body, err := json.Marshal(map[string]string{"incarnation": incarnation})
		if err != nil {
			t.Fatalf("marshal retire body: %v", err)
		}
		w := request(http.MethodPost, "/download/retire?id="+url.QueryEscape(id), authToken, string(body))
		if got := w.Header().Get("Cache-Control"); got != "no-store" {
			t.Fatalf("retire Cache-Control = %q, want no-store", got)
		}
		return w
	}

	if w := request(http.MethodGet, "/download/incarnation?id=unauthorized-id", "", ""); w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthorized lookup = %d, want 401", w.Code)
	}
	if w := request(http.MethodPost, "/download/incarnation?id=unauthorized-id", authToken, ""); w.Code != http.StatusMethodNotAllowed {
		t.Fatalf("wrong-method lookup = %d, want 405", w.Code)
	}
	if w := request(http.MethodGet, "/download/incarnation?id=", authToken, ""); w.Code != http.StatusBadRequest {
		t.Fatalf("empty lookup id = %d, want 400", w.Code)
	}
	if w := request(http.MethodGet, "/download/incarnation?id=x&id=y", authToken, ""); w.Code != http.StatusBadRequest {
		t.Fatalf("duplicate lookup id = %d, want 400", w.Code)
	}

	const originalID = "surgui-http-retire-original"
	originalTarget, originalFinal, originalPartial, originalBackup := seedSurguiHTTPRetirementRecord(t, root, originalID, "http-original.bin")
	originalRow, snapshotBody := listRow(originalID)
	originalToken := originalRow.Incarnation
	if originalToken == "" {
		t.Fatalf("original /list snapshot omitted incarnation: %s", snapshotBody)
	}
	code, lookupToken, lookupBody := lookup(originalID)
	if code != http.StatusOK || lookupToken != originalToken {
		t.Fatalf("original lookup = %d %q (want snapshot token), body=%q lookup=%q", code, lookupToken, snapshotBody, lookupBody)
	}
	if w := retire(originalID, "wrong-incarnation"); w.Code != http.StatusConflict {
		t.Fatalf("invalid token retire = %d %s, want 409", w.Code, w.Body.String())
	}
	if record, err := store.GetDownloadStrict(originalID); err != nil || record == nil || record.Incarnation != originalToken {
		t.Fatalf("invalid token changed original record: %#v %v", record, err)
	}
	if detail, err := store.AttemptDetailExists(originalID); err != nil || !detail {
		t.Fatalf("invalid token changed original detail: %v %v", detail, err)
	}
	assertSurguiHTTPRetirementFiles(t, originalTarget, originalFinal, originalPartial, originalBackup)

	if w := retire(originalID, originalToken); w.Code != http.StatusOK {
		t.Fatalf("correct token retire = %d %s, want 200", w.Code, w.Body.String())
	} else {
		var ack struct {
			Status string `json:"status"`
			ID     string `json:"id"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &ack); err != nil || ack.Status != "record_retired" || ack.ID != originalID {
			t.Fatalf("retire acknowledgment = %s (err=%v)", w.Body.String(), err)
		}
	}
	if record, err := store.GetDownloadStrict(originalID); err != nil || record != nil {
		t.Fatalf("retired original record survived: %#v %v", record, err)
	}
	if detail, err := store.AttemptDetailExists(originalID); err != nil || detail {
		t.Fatalf("retired original detail survived: %v %v", detail, err)
	}
	assertSurguiHTTPRetirementFiles(t, originalTarget, originalFinal, originalPartial, originalBackup)
	if code, _, body := lookup(originalID); code != http.StatusConflict || !strings.Contains(strings.ToLower(body), "retired") {
		t.Fatalf("retired lookup = %d %q, want 409 retired", code, body)
	}

	const replacementID = "surgui-http-retire-replacement"
	oldTarget, oldFinal, oldPartial, oldBackup := seedSurguiHTTPRetirementRecord(t, root, replacementID, "http-replacement-old.bin")
	oldRow, oldSnapshotBody := listRow(replacementID)
	oldToken := oldRow.Incarnation
	if oldToken == "" {
		t.Fatalf("replacement old /list snapshot missing token: %s", oldSnapshotBody)
	}
	if err := store.DeleteState(replacementID); err != nil {
		t.Fatalf("remove old replacement fixture: %v", err)
	}
	newTarget, newFinal, newPartial, newBackup := seedSurguiHTTPRetirementRecord(t, root, replacementID, "http-replacement-new.bin")
	newRow, newSnapshotBody := listRow(replacementID)
	newToken := newRow.Incarnation
	if newToken == "" || newToken == oldToken || newRow.Filename != "http-replacement-new.bin" {
		t.Fatalf("replacement /list snapshot = %#v, want distinct token from %q; body=%s", newRow, oldToken, newSnapshotBody)
	}
	if w := retire(replacementID, oldToken); w.Code != http.StatusConflict {
		t.Fatalf("old snapshot token retire of replacement = %d %s, want 409", w.Code, w.Body.String())
	}
	if record, err := store.GetDownloadStrict(replacementID); err != nil || record == nil || record.Incarnation != newToken || record.DestPath != newTarget || record.Filename != "http-replacement-new.bin" {
		t.Fatalf("old snapshot token changed replacement record: %#v %v", record, err)
	}
	if detail, err := store.AttemptDetailExists(replacementID); err != nil || !detail {
		t.Fatalf("old snapshot token changed replacement detail: %v %v", detail, err)
	}
	assertSurguiHTTPRetirementFiles(t, oldTarget, oldFinal, oldPartial, oldBackup)
	assertSurguiHTTPRetirementFiles(t, newTarget, newFinal, newPartial, newBackup)
	if w := retire(replacementID, newToken); w.Code != http.StatusOK {
		t.Fatalf("new token retire = %d %s, want 200", w.Code, w.Body.String())
	}
	if record, err := store.GetDownloadStrict(replacementID); err != nil || record != nil {
		t.Fatalf("retired replacement record survived: %#v %v", record, err)
	}
	assertSurguiHTTPRetirementFiles(t, oldTarget, oldFinal, oldPartial, oldBackup)
	assertSurguiHTTPRetirementFiles(t, newTarget, newFinal, newPartial, newBackup)
}

func TestSurguiRecordRetirementHTTPUnsupportedPendingAndMissingFailClosed(t *testing.T) {
	unsupportedMux := http.NewServeMux()
	registerHTTPRoutes(unsupportedMux, 0, "", &httpAPITestService{})
	for _, request := range []*http.Request{
		httptest.NewRequest(http.MethodGet, "/download/incarnation?id=record-id", nil),
		httptest.NewRequest(http.MethodPost, "/download/retire?id=record-id", strings.NewReader(`{"incarnation":"token"}`)),
	} {
		recorder := httptest.NewRecorder()
		unsupportedMux.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNotImplemented {
			t.Fatalf("unsupported service %s %s = %d %s, want 501", request.Method, request.URL.Path, recorder.Code, recorder.Body.String())
		}
	}

	const authToken = "surgui-test-token-conditional-retire-pending-0123456789abcdef"
	root := t.TempDir()
	setup := setupSurguiCollisionAPI(t, root)
	handler := corsMiddleware(authMiddleware(authToken, limitAPIRequestBody(setup.mux)))
	request := func(method, target, body string) *httptest.ResponseRecorder {
		t.Helper()
		r := httptest.NewRequest(method, target, strings.NewReader(body))
		if body != "" {
			r.Header.Set("Content-Type", "application/json")
		}
		r.Header.Set("Authorization", "Bearer "+authToken)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		return w
	}

	const missingID = "surgui-http-retire-missing"
	if w := request(http.MethodGet, "/download/incarnation?id="+url.QueryEscape(missingID), ""); w.Code != http.StatusNotFound {
		t.Fatalf("missing lookup = %d %s, want 404", w.Code, w.Body.String())
	}
	if w := request(http.MethodPost, "/download/retire?id="+url.QueryEscape(missingID), `{"incarnation":"00000000-0000-4000-8000-000000000000"}`); w.Code != http.StatusNotFound {
		t.Fatalf("missing retire = %d %s, want 404", w.Code, w.Body.String())
	}

	const pendingID = "surgui-http-retire-pending"
	pendingTarget, pendingFinal, pendingPartial, pendingBackup := seedSurguiHTTPRetirementRecord(t, root, pendingID, "http-pending.bin")
	lookupRecorder := request(http.MethodGet, "/download/incarnation?id="+url.QueryEscape(pendingID), "")
	if lookupRecorder.Code != http.StatusOK {
		t.Fatalf("pending fixture lookup = %d %s", lookupRecorder.Code, lookupRecorder.Body.String())
	}
	var lookupPayload struct {
		Incarnation string `json:"incarnation"`
	}
	if err := json.Unmarshal(lookupRecorder.Body.Bytes(), &lookupPayload); err != nil || lookupPayload.Incarnation == "" {
		t.Fatalf("decode pending fixture lookup: %v %s", err, lookupRecorder.Body.String())
	}
	if err := store.BeginAttemptRetirement(pendingID); err != nil {
		t.Fatalf("seed pending retirement marker: %v", err)
	}
	if w := request(http.MethodGet, "/download/incarnation?id="+url.QueryEscape(pendingID), ""); w.Code != http.StatusConflict || !strings.Contains(strings.ToLower(w.Body.String()), "pending") {
		t.Fatalf("pending lookup = %d %s, want 409 pending", w.Code, w.Body.String())
	}
	listRecorder := request(http.MethodGet, "/list", "")
	if listRecorder.Code != http.StatusOK {
		t.Fatalf("pending GET /list = %d %s", listRecorder.Code, listRecorder.Body.String())
	}
	var pendingRows []types.DownloadStatus
	if err := json.Unmarshal(listRecorder.Body.Bytes(), &pendingRows); err != nil {
		t.Fatalf("decode pending /list snapshot: %v %s", err, listRecorder.Body.String())
	}
	foundPending := false
	for _, row := range pendingRows {
		if row.ID != pendingID {
			continue
		}
		foundPending = true
		if row.Incarnation != "" {
			t.Fatalf("pending /list snapshot exposed incarnation for retiring row: %q", row.Incarnation)
		}
	}
	if !foundPending {
		t.Fatalf("pending /list snapshot omitted row: %s", listRecorder.Body.String())
	}
	if w := request(http.MethodPost, "/download/retire?id="+url.QueryEscape(pendingID), `{"incarnation":"`+lookupPayload.Incarnation+`"}`); w.Code != http.StatusConflict || !strings.Contains(strings.ToLower(w.Body.String()), "pending") {
		t.Fatalf("pending retire = %d %s, want 409 pending", w.Code, w.Body.String())
	}
	if record, err := store.GetDownloadStrict(pendingID); err != nil || record == nil {
		t.Fatalf("pending failure changed record: %#v %v", record, err)
	}
	if detail, err := store.AttemptDetailExists(pendingID); err != nil || !detail {
		t.Fatalf("pending failure changed detail: %v %v", detail, err)
	}
	assertSurguiHTTPRetirementFiles(t, pendingTarget, pendingFinal, pendingPartial, pendingBackup)
}
