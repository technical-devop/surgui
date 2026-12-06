package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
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
	surguiCollisionAskServerFilename  = "surgui-collision-actual.bin"
	surguiCollisionLateServerFilename = "surgui-collision-late.bin"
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

func setupSurguiCollisionAPI(t *testing.T, defaultDownloadDir string) *surguiCollisionAPISetup {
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
		if GlobalLifecycleCleanup != nil {
			GlobalLifecycleCleanup()
			GlobalLifecycleCleanup = nil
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
	GlobalService = localService

	stream, streamCleanup, err := localService.StreamLifecycleEvents(context.Background())
	if err != nil {
		t.Fatalf("open lifecycle event stream: %v", err)
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		lifecycle.StartEventWorker(stream)
	}()
	t.Cleanup(func() {
		streamCleanup()
		<-workerDone
	})

	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, "", localService)

	return &surguiCollisionAPISetup{mux: mux, pool: pool, service: localService}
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
		t.Fatalf("read late destination after terminal state: %v", err)
	}
	if !bytes.Equal(finalBytes, sentinel) {
		t.Fatalf("late destination sentinel was overwritten: got %q, want %q (terminal event type %d)", finalBytes, sentinel, terminal.Type)
	}

	if terminal.Type != types.EventError {
		t.Fatalf("late destination collision completed instead of failing: terminal event type = %d, want %d (%s)", terminal.Type, types.EventError, types.EventTypeToString(terminal.Type))
	}

	workingBytes, err := os.ReadFile(workingPath)
	if err != nil {
		t.Fatalf("expected failed collision to retain working file %s: %v", workingPath, err)
	}
	if !bytes.Equal(workingBytes, payload) {
		t.Fatalf("retained working file = %q, want origin payload %q", workingBytes, payload)
	}
}
