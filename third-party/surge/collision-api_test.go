package cmd

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/orchestrator"
	"github.com/SurgeDM/Surge/internal/scheduler"
	"github.com/SurgeDM/Surge/internal/service"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

const surguiCollisionAskServerFilename = "surgui-collision-actual.bin"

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
	setupIsolatedCmdState(t)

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
	settings.General.DefaultDownloadDir.Value = t.TempDir()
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

	mux := http.NewServeMux()
	registerHTTPRoutes(mux, 0, "", localService)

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
