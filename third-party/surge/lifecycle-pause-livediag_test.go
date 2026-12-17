// SURGUI CI DIAGNOSTIC FIXTURE -- NEVER MERGE INTO PRODUCT SOURCES.
//
// In-process actual runtime pause observation using production initialization
// (initializeRootLocalRuntime), the production GlobalService/GlobalLifecycle/
// GlobalPool wiring, and the real live scheduler. It is not a separately
// launched daemon and is not evidence that pause/resume or authorization
// handling is safe. The production seam used is the per-manager EventPaused
// before/after diagnostic probe installed only on the ignored staged copy by
// lifecycle-pause-diagnostic.patch; no event bus bridge or second lifecycle
// subscriber is added by the fixture.
//
// All synthetic state and files live under a per-test temp root configured
// through isolated HOME/XDG/settings/store/downloads before runtime init. All
// waits and teardown are bounded; the isolated test process hard-exits if
// shutdown ownership cannot be proven.
package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
	"github.com/SurgeDM/Surge/internal/utils"
)

const surguiPauseDiagPayload = "CI_DIAG:lifecycle_live_scheduler_pause runtime_label=in-process_actual_runtime production_initialization=initializeRootLocalRuntime production_service=GlobalService production_lifecycle=GlobalLifecycle production_pool=GlobalPool real_scheduler=true single_production_worker=true standalone_daemon=false production_http_route=true pause_route=production_http active_transfer_before_pause=true origin_transfer_held_before_pause=true incomplete_file_before_pause=present pre_pause_master_status=downloading pause_response_bounded=true pause_response_status=200 pause_ack_while_persistence_gate_held=true persistence_gate=event_paused_pre_persist event_identity=exact event_state_present=true event_state_dest_confined=true event_downloaded_zero=true pool_status_while_gate_held=paused master_status_while_gate_held=downloading worker_detail_state_while_gate_held=present incomplete_file_while_gate_held=present post_ack_handler_returned=true post_ack_master_status=paused post_ack_detail_state=present incomplete_file_after=present gate_released_before_teardown=true authorization_safety_evidence=false"

type surguiPauseExpected struct {
	id          string
	destPath    string
	payloadSize int64
}

func surguiPauseSameEvent(a, b types.DownloadEvent) bool {
	if a.Type != b.Type ||
		a.DownloadID != b.DownloadID ||
		a.Filename != b.Filename ||
		a.DestPath != b.DestPath ||
		a.Downloaded != b.Downloaded ||
		a.Workers != b.Workers ||
		a.MinChunkSize != b.MinChunkSize ||
		a.RateLimit != b.RateLimit ||
		a.RateLimitSet != b.RateLimitSet {
		return false
	}
	if (a.State == nil) != (b.State == nil) {
		return false
	}
	if a.State != nil && !reflect.DeepEqual(a.State, b.State) {
		return false
	}
	return true
}

func TestSurguiLifecycleLiveSchedulerPause(t *testing.T) {
	surguiLiveRestoreSystemRoot(t)

	tempRoot, downloadsDir, restoreXDG, err := surguiLivePrepareIsolation(t)
	if err != nil {
		t.Fatalf("prepare isolated paths: %v", err)
	}

	prevState := store.StateDirectory()
	var (
		runtimeTouched bool
		origin         *surguiLiveOrigin
		apiClient      *http.Client
		httpListener   net.Listener
		listenerOwned  bool
		httpServer     *http.Server
		httpTracker    *surguiLiveHandlerTracker
		httpDone       chan struct{}
		httpPort       int
		httpStarted    bool
		pauseCancel    context.CancelFunc
		pauseStarted   bool
		pauseDone      chan struct{}
		pauseResult    surguiLiveHTTPResult
		beforeCh       chan types.DownloadEvent
		afterCh        chan types.DownloadEvent
		eventReleaseCh chan types.DownloadEvent
		releaseOnce    sync.Once
		expectedPause  atomic.Pointer[surguiPauseExpected]
		heldEvent      atomic.Pointer[types.DownloadEvent]
		gateEntered    atomic.Bool
		gateReleased   atomic.Bool
		hookErrCh      chan string
		restoreProbe   func()
	)

	abortTeardown := func(reason string) {
		fmt.Fprintf(os.Stderr, "CI_DIAG:lifecycle_pause_live_scheduler_teardown_unproven reason=%s\n", reason)
		os.Exit(1)
	}
	abortPreGate := func(reason string) {
		fmt.Fprintf(os.Stderr, "CI_DIAG:lifecycle_pause_live_scheduler_pre_gate_unproven reason=%s\n", reason)
		os.Exit(1)
	}

	defer func() {
		if eventReleaseCh != nil && !gateReleased.Load() {
			if gateEntered.Load() {
				held := heldEvent.Load()
				if held == nil || !gateReleased.CompareAndSwap(false, true) {
					abortTeardown("persistence-gate-unreleased")
				}
				select {
				case eventReleaseCh <- *held:
				default:
					abortTeardown("persistence-gate-unreleased")
				}
			} else if pauseStarted {
				abortTeardown("persistence-gate-unreleased")
			}
		}
		if pauseCancel != nil {
			pauseCancel()
		}
		if apiClient != nil {
			apiClient.CloseIdleConnections()
		}
		if pauseStarted && pauseDone != nil {
			if !surguiLiveWaitDone(pauseDone, surguiLiveDiagWait) {
				abortTeardown("pause-handler")
			}
		}
		if httpStarted {
			if httpTracker == nil || httpServer == nil {
				abortTeardown("http-handler-tracker-missing")
			}
			if !listenerOwned || httpListener == nil {
				abortTeardown("http-listener-ownership")
			}
			if err := httpListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				abortTeardown("http-listener-close")
			}
			httpTracker.stop()
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), surguiLiveDiagWait)
			shutdownErr := httpServer.Shutdown(shutdownCtx)
			shutdownCancel()
			if shutdownErr != nil && !errors.Is(shutdownErr, net.ErrClosed) {
				abortTeardown("http-server-shutdown")
			}
			if !surguiLiveWaitDone(httpDone, surguiLiveDiagWait) {
				abortTeardown("http-serve-goroutine")
			}
			listenerOwned = false
			if err := httpTracker.waitStoppedAndIdle(surguiLiveDiagWait); err != nil {
				abortTeardown("http-handlers")
			}
			removeActivePort()
		} else if listenerOwned {
			if httpListener == nil {
				abortTeardown("http-listener-ownership")
			}
			if err := httpListener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
				abortTeardown("http-listener-close")
			}
			listenerOwned = false
		} else if httpListener != nil {
			abortTeardown("http-listener-ownership")
		}
		if origin != nil {
			if err := origin.closeBounded(surguiLiveDiagWait); err != nil {
				abortTeardown("origin-shutdown")
			}
		}
		if runtimeTouched {
			shutdownDone := make(chan struct{})
			go func() {
				defer close(shutdownDone)
				_ = executeGlobalShutdown("CI pause live scheduler diagnostic cleanup")
			}()
			if !surguiLiveWaitDone(shutdownDone, surguiLiveDiagWait) {
				abortTeardown("runtime-shutdown")
			}
		}
		if restoreProbe != nil {
			restoreProbe()
			restoreProbe = nil
		}
		if hookErrCh != nil {
			draining := true
			for draining {
				select {
				case message := <-hookErrCh:
					t.Errorf("diagnostic seam: %s", message)
				default:
					draining = false
				}
			}
		}
		utils.CloseDebug()
		restoreXDG()
		store.CloseDB()
		if prevState != "" {
			store.Configure(filepath.Join(prevState, "surge.db"))
		}
		if err := os.RemoveAll(tempRoot); err != nil {
			t.Errorf("remove isolated temp root: %v", err)
		}
	}()

	pathChecks := []struct {
		label string
		path  string
	}{
		{"surge-dir", config.GetSurgeDir()},
		{"state-dir", config.GetStateDir()},
		{"logs-dir", config.GetLogsDir()},
		{"runtime-dir", config.GetRuntimeDir()},
		{"themes-dir", config.GetThemesDir()},
		{"settings-path", config.GetSettingsPath()},
		{"downloads-dir", config.GetDownloadsDir()},
	}
	for _, check := range pathChecks {
		if !surguiLivePathUnder(tempRoot, check.path) {
			t.Fatalf("resolved %s escaped isolated temp root", check.label)
		}
	}
	if !surguiLivePathUnder(tempRoot, downloadsDir) {
		t.Fatal("configured downloads dir escaped isolated temp root")
	}

	settings := config.DefaultSettings()
	settings.General.DefaultDownloadDir.Value = downloadsDir
	settings.General.WarnOnDuplicate.Value = false
	settings.General.DownloadCompleteNotification.Value = false
	settings.General.AutoResume.Value = false
	settings.Network.MaxConnectionsPerDownload.Value = 1
	settings.Network.MaxConcurrentDownloads.Value = 1
	settings.Categories.CategoryEnabled.Value = false
	settings.Extension.ExtensionPrompt.Value = false
	if err := os.MkdirAll(config.GetSurgeDir(), 0o700); err != nil {
		t.Fatalf("create isolated settings dir: %v", err)
	}
	if err := config.SaveSettings(settings); err != nil {
		t.Fatalf("write isolated settings: %v", err)
	}
	if !surguiLivePathUnder(tempRoot, config.GetSettingsPath()) {
		t.Fatal("settings path escaped isolated temp root")
	}

	store.CloseDB()
	runtimeTouched = true
	if err := initializeRootLocalRuntime(); err != nil {
		t.Fatalf("initialize production local runtime: %v", err)
	}
	if GlobalService == nil || GlobalLifecycle == nil || GlobalPool == nil || GlobalProgressCh == nil {
		t.Fatal("production runtime globals not initialized")
	}
	if GlobalLifecycle.GetScheduler() != GlobalPool {
		t.Fatal("production lifecycle manager is not wired to production GlobalPool")
	}
	if GlobalLifecycle.GetEventBus() == nil {
		t.Fatal("production lifecycle manager has no event bus")
	}
	if !surguiLivePathUnder(tempRoot, store.StateDirectory()) {
		t.Fatal("configured store state directory escaped isolated temp root")
	}

	httpPort, httpListener, err = bindServerListener(0)
	if err != nil {
		t.Fatalf("bind production HTTP listener: %v", err)
	}
	listenerOwned = true
	if activeBindHost != "127.0.0.1" {
		t.Fatalf("production HTTP bind host = %q, want loopback", activeBindHost)
	}
	saveActivePort(httpPort)
	tokenPath := resolveTokenPath()
	if !surguiLivePathUnder(tempRoot, tokenPath) {
		t.Fatal("resolved auth token path escaped isolated temp root")
	}
	if !surguiLivePathUnder(tempRoot, resolveRuntimeDir()) {
		t.Fatal("resolved runtime dir escaped isolated temp root")
	}
	token := ensureAuthToken()
	if strings.TrimSpace(token) == "" {
		t.Fatal("production auth token is empty")
	}
	fileToken, err := readTokenFromFile(tokenPath)
	if err != nil || strings.TrimSpace(fileToken) == "" {
		t.Fatalf("read production auth token: %v", err)
	}
	if fileToken != token {
		t.Fatal("production auth token file does not match ensured token")
	}

	httpTracker = newSurguiLiveHandlerTracker()
	httpService := GlobalService
	mux := http.NewServeMux()
	registerHTTPRoutes(mux, httpPort, "", httpService)
	productionHandler := corsMiddleware(authMiddleware(token, limitAPIRequestBody(mux)))
	httpServer = &http.Server{
		Handler:           httpTracker.wrap(productionHandler),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	globalHTTPServerMu.Lock()
	globalHTTPServer = httpServer
	globalHTTPServerMu.Unlock()
	httpDone = make(chan struct{})
	httpStarted = true
	go func() {
		defer close(httpDone)
		if serveErr := httpServer.Serve(httpListener); serveErr != nil && serveErr != http.ErrServerClosed && !errors.Is(serveErr, net.ErrClosed) {
			utils.Debug("HTTP server error: %v", serveErr)
		}
	}()

	apiBase := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
	apiClient = &http.Client{Timeout: surguiLiveDiagWait}
	healthDeadline := time.Now().Add(surguiLiveDiagWait)
	healthy := false
	for time.Now().Before(healthDeadline) {
		healthCtx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		res := surguiLiveDoAPIRequest(healthCtx, apiClient, http.MethodGet, apiBase+"/health", "", nil)
		cancel()
		if res.err == nil && res.statusCode == http.StatusOK {
			healthy = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !healthy {
		t.Fatal("production HTTP server did not become healthy within bound")
	}

	const payloadSize = 64 * 1024
	payload := bytes.Repeat([]byte("surgui-live-pause-diagnostic\n"), payloadSize/len("surgui-live-pause-diagnostic\n")+1)
	payload = payload[:payloadSize]
	origin, err = surguiLiveStartOrigin(payload)
	if err != nil {
		t.Fatalf("start loopback controlled origin: %v", err)
	}
	if !strings.HasPrefix(origin.url, "http://127.0.0.1:") {
		t.Fatal("origin URL is not loopback")
	}

	submitBody, err := json.Marshal(map[string]any{
		"url":            origin.url + "/artifact.bin",
		"filename":       "artifact.bin",
		"path":           downloadsDir,
		"skip_approval":  true,
		"workers":        1,
	})
	if err != nil {
		t.Fatalf("encode download request: %v", err)
	}
	submitCtx, submitCancel := context.WithTimeout(context.Background(), surguiLiveDiagWait)
	submitResult := surguiLiveDoAPIRequest(submitCtx, apiClient, http.MethodPost, apiBase+"/download", token, submitBody)
	submitCancel()
	if submitResult.err != nil {
		t.Fatalf("POST /download via production route: %v", submitResult.err)
	}
	if submitResult.statusCode != http.StatusOK {
		t.Fatalf("POST /download status = %d", submitResult.statusCode)
	}
	var submitResponse struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(submitResult.body, &submitResponse); err != nil {
		t.Fatalf("decode /download response: %v", err)
	}
	jobID := submitResponse.ID
	if jobID == "" {
		t.Fatal("production /download route returned empty job ID")
	}

	destPath := filepath.Join(downloadsDir, "artifact.bin")
	incompletePath := destPath + types.IncompleteSuffix
	if !surguiLivePathUnder(tempRoot, destPath) {
		t.Fatal("destination path escaped isolated temp root")
	}
	expectation := &surguiPauseExpected{id: jobID, destPath: destPath, payloadSize: int64(len(payload))}
	if !expectedPause.CompareAndSwap(nil, expectation) {
		t.Fatal("expected pause identity already published")
	}

	activeDeadline := time.Now().Add(surguiLiveDiagWait)
	activeAndHeld := false
	for time.Now().Before(activeDeadline) {
		status := GlobalPool.GetStatus(jobID)
		active := status != nil && status.Status == "downloading"
		if active && origin.held() {
			activeAndHeld = true
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if !activeAndHeld {
		t.Fatal("timed out waiting for same job ID active in production GlobalPool with origin transfer held")
	}
	if info, statErr := os.Lstat(incompletePath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatal("incomplete working file unavailable while transfer held")
	}
	activeRow, err := store.GetDownload(jobID)
	if err != nil || activeRow == nil {
		t.Fatalf("active job row unavailable before pause: row=%+v err=%v", activeRow, err)
	}
	if activeRow.DestPath != destPath {
		t.Fatal("active job row DestPath does not match target")
	}
	if activeRow.Status != "downloading" {
		t.Fatalf("active job row status before pause = %q, want downloading", activeRow.Status)
	}

	beforeCh = make(chan types.DownloadEvent, 1)
	afterCh = make(chan types.DownloadEvent, 1)
	eventReleaseCh = make(chan types.DownloadEvent, 1)
	hookErrCh = make(chan string, 8)
	reportHookErr := func(message string) {
		select {
		case hookErrCh <- message:
		default:
		}
	}
	probe := func(event types.DownloadEvent, phase string) {
		switch phase {
		case "before":
			expected := expectedPause.Load()
			if expected == nil || strings.TrimSpace(expected.id) == "" || strings.TrimSpace(expected.destPath) == "" || expected.payloadSize <= 0 {
				abortPreGate("expected-pause-not-ready")
			}
			if !surguiLivePathUnder(tempRoot, expected.destPath) {
				abortPreGate("expected-dest-not-confined")
			}
			if event.Type != types.EventPaused {
				abortPreGate("event-type-mismatch")
			}
			if event.DownloadID != expected.id {
				abortPreGate("event-id-mismatch")
			}
			if event.Filename != "artifact.bin" {
				abortPreGate("event-filename-mismatch")
			}
			if event.State == nil {
				abortPreGate("event-state-missing")
			}
			if event.State.ID != expected.id {
				abortPreGate("event-state-id-mismatch")
			}
			if event.State.DestPath != expected.destPath {
				abortPreGate("event-state-dest-mismatch")
			}
			if !surguiLivePathUnder(tempRoot, event.State.DestPath) {
				abortPreGate("event-state-dest-not-confined")
			}
			if event.State.Filename != "artifact.bin" {
				abortPreGate("event-state-filename-mismatch")
			}
			if event.State.TotalSize != expected.payloadSize {
				abortPreGate("event-state-total-mismatch")
			}
			if event.Downloaded != 0 || event.State.Downloaded != 0 {
				abortPreGate("event-state-downloaded-nonzero")
			}
			if len(event.State.Tasks) == 0 {
				abortPreGate("event-state-tasks-missing")
			}
			heldCopy := event
			heldEvent.Store(&heldCopy)
			gateEntered.Store(true)
			select {
			case beforeCh <- event:
			case <-time.After(surguiLiveDiagWait):
				abortPreGate("pre-gate-signal-timeout")
			}
			select {
			case released, ok := <-eventReleaseCh:
				if !ok {
					abortPreGate("pre-gate-release-channel-closed")
				}
				if !surguiPauseSameEvent(released, event) {
					abortPreGate("pre-gate-release-not-exact-validated-event")
				}
			case <-time.After(surguiLiveDiagWait):
				abortPreGate("pre-gate-release-timeout")
			}
		case "after":
			select {
			case afterCh <- event:
			case <-time.After(surguiLiveDiagWait):
				reportHookErr("post-handler ack timed out")
			}
		default:
			reportHookErr("unexpected diagnostic phase: " + phase)
		}
	}
	checkHookErr := func() {
		t.Helper()
		select {
		case message := <-hookErrCh:
			t.Fatalf("diagnostic seam: %s", message)
		default:
		}
	}

	restoreProbe = GlobalLifecycle.InstallEventPausedDiagProbe(probe)

	pauseURL := apiBase + "/pause?id=" + url.QueryEscape(jobID)
	pauseCtx, cancelPause := context.WithCancel(context.Background())
	pauseCancel = cancelPause
	pauseDone = make(chan struct{})
	pauseStarted = true
	go func() {
		defer close(pauseDone)
		pauseResult = surguiLiveDoAPIRequest(pauseCtx, apiClient, http.MethodPost, pauseURL, token, nil)
	}()

	var pre types.DownloadEvent
	gateReceived := false
	pauseAcked := false
	waitDeadline := time.Now().Add(surguiLiveDiagWait)
	for !gateReceived || !pauseAcked {
		remaining := time.Until(waitDeadline)
		if remaining <= 0 {
			t.Fatal("timed out waiting for EventPaused pre-persistence gate and Pause response")
		}
		var pauseCh <-chan struct{}
		if !pauseAcked {
			pauseCh = pauseDone
		}
		timer := time.NewTimer(remaining)
		select {
		case pre = <-beforeCh:
			gateReceived = true
			timer.Stop()
		case <-pauseCh:
			pauseAcked = true
			timer.Stop()
		case <-timer.C:
			t.Fatal("timed out waiting for EventPaused pre-persistence gate and Pause response")
		}
	}
	checkHookErr()
	if !gateEntered.Load() || gateReleased.Load() {
		t.Fatal("persistence gate was not held after Pause acknowledgment")
	}
	if pauseResult.err != nil {
		t.Fatalf("POST /pause via production route: %v", pauseResult.err)
	}
	if pauseResult.statusCode != http.StatusOK {
		t.Fatalf("POST /pause status = %d", pauseResult.statusCode)
	}
	var pauseResponse struct {
		Status string `json:"status"`
		ID     string `json:"id"`
	}
	if err := json.Unmarshal(pauseResult.body, &pauseResponse); err != nil {
		t.Fatalf("decode /pause response: %v", err)
	}
	if pauseResponse.Status != "pause_requested" || pauseResponse.ID != jobID {
		t.Fatal("POST /pause did not return exact pause_requested receipt")
	}

	select {
	case event := <-afterCh:
		t.Fatalf("post-handler ack arrived before release: %+v", event)
	default:
	}

	heldRow, err := store.GetDownload(jobID)
	if err != nil || heldRow == nil {
		t.Fatalf("target row unavailable while persistence gate held: row=%+v err=%v", heldRow, err)
	}
	if heldRow.Status != "downloading" {
		t.Fatalf("master status while persistence gate held = %q, want downloading", heldRow.Status)
	}
	if heldRow.DestPath != destPath {
		t.Fatal("target row DestPath changed while persistence gate held")
	}
	heldStates, err := store.LoadStates([]string{jobID})
	if err != nil {
		t.Fatalf("load detail state while persistence gate held: %v", err)
	}
	if heldStates[jobID] == nil {
		t.Fatal("worker detail state missing while persistence gate held")
	}
	if heldStates[jobID].DestPath != destPath {
		t.Fatal("worker detail state DestPath changed while persistence gate held")
	}
	if info, statErr := os.Lstat(incompletePath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatal("incomplete working file unavailable while persistence gate held")
	}

	poolDeadline := time.Now().Add(surguiLiveDiagWait)
	poolPausedWhileHeld := false
	for time.Now().Before(poolDeadline) {
		status := GlobalPool.GetStatus(jobID)
		if status != nil {
			switch status.Status {
			case "paused":
				poolPausedWhileHeld = true
			case "pausing", "downloading":
			default:
				t.Fatalf("unexpected pool status while persistence gate held: %s", status.Status)
			}
		}
		if poolPausedWhileHeld {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !poolPausedWhileHeld {
		t.Fatal("scheduler did not reach paused outcome while persistence gate held")
	}

	releaseOnce.Do(func() {
		gateReleased.Store(true)
		eventReleaseCh <- pre
	})
	var post types.DownloadEvent
	select {
	case post = <-afterCh:
	case <-time.After(surguiLiveDiagWait):
		t.Fatal("timed out waiting for EventPaused post-handler ack")
	}
	checkHookErr()
	if !surguiPauseSameEvent(post, pre) {
		t.Fatal("post-handler ack does not match exact pre-handler EventPaused")
	}

	pausedRow, err := store.GetDownload(jobID)
	if err != nil || pausedRow == nil {
		t.Fatalf("target row unavailable after post-handler ack: row=%+v err=%v", pausedRow, err)
	}
	if pausedRow.Status != "paused" {
		t.Fatalf("master status after post-handler ack = %q, want paused", pausedRow.Status)
	}
	if pausedRow.DestPath != destPath {
		t.Fatal("target row DestPath changed after post-handler ack")
	}
	savedStates, err := store.LoadStates([]string{jobID})
	if err != nil {
		t.Fatalf("load detail state after post-handler ack: %v", err)
	}
	if savedStates[jobID] == nil || savedStates[jobID].DestPath != destPath {
		t.Fatal("worker detail state missing or changed after post-handler ack")
	}
	if info, statErr := os.Lstat(incompletePath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatal("incomplete working file unavailable after post-handler ack")
	}
	if finalStatus := GlobalPool.GetStatus(jobID); finalStatus == nil || finalStatus.Status != "paused" {
		t.Fatal("pool status not paused after post-handler ack")
	}
	if !gateReleased.Load() {
		t.Fatal("persistence gate not released before observation report")
	}

	t.Log(surguiPauseDiagPayload)
}
