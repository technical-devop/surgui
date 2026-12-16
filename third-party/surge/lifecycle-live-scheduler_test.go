// SURGUI CI DIAGNOSTIC FIXTURE -- NEVER MERGE INTO PRODUCT SOURCES.
//
// In-process actual runtime observation using production initialization
// (initializeRootLocalRuntime), the production GlobalService/GlobalLifecycle/
// GlobalPool wiring, and the real live scheduler. It is not a separately
// launched daemon and is not evidence that identity removal or authorization
// handling is safe (in particular for replacement flows). The only production
// seam used is the per-manager EventRemoved before/after diagnostic probe
// installed by lifecycle-removed-barrier-diagnostic.patch; no event bus bridge
// or second lifecycle subscriber is added by the fixture.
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
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
	"github.com/SurgeDM/Surge/internal/utils"
	"github.com/adrg/xdg"
)

const (
	surguiLiveDiagWait          = 10 * time.Second
	surguiLiveDiagSettle        = 2 * time.Second
	surguiLiveDiagSystemRootEnv = "SURGUI_LIFECYCLE_DIAGNOSTIC_SYSTEM_ROOT"
)

func surguiLiveSameIdentity(a, b types.DownloadEvent) bool {
	return a.Type == b.Type &&
		a.DownloadID == b.DownloadID &&
		a.Filename == b.Filename &&
		a.DestPath == b.DestPath &&
		a.Completed == b.Completed
}

type surguiLiveExpectedRemoval struct {
	id       string
	destPath string
}

func surguiLivePathUnder(root, path string) bool {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return false
	}
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return false
	}
	if rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false
	}
	return !filepath.IsAbs(rel)
}

func surguiLiveRestoreSystemRoot(t *testing.T) {
	t.Helper()
	original := os.Getenv(surguiLiveDiagSystemRootEnv)
	if original == "" {
		if runtime.GOOS == "windows" {
			t.Fatal("missing private original SystemRoot environment for live scheduler diagnostic")
		}
		return
	}
	t.Setenv("SystemRoot", original)
}

type surguiLiveXDGSnapshot struct {
	configHome string
	dataHome   string
	stateHome  string
	cacheHome  string
	runtimeDir string
	download   string
	documents  string
	music      string
	videos     string
	pictures   string
}

func (s surguiLiveXDGSnapshot) restore() {
	xdg.ConfigHome = s.configHome
	xdg.DataHome = s.dataHome
	xdg.StateHome = s.stateHome
	xdg.CacheHome = s.cacheHome
	xdg.RuntimeDir = s.runtimeDir
	xdg.UserDirs.Download = s.download
	xdg.UserDirs.Documents = s.documents
	xdg.UserDirs.Music = s.music
	xdg.UserDirs.Videos = s.videos
	xdg.UserDirs.Pictures = s.pictures
}

func surguiLivePrepareIsolation(t *testing.T) (string, string, func(), error) {
	t.Helper()
	tempRoot, err := os.MkdirTemp("", "surgui-live-scheduler-*")
	if err != nil {
		return "", "", nil, fmt.Errorf("create isolated temp root: %w", err)
	}
	tempRoot, err = filepath.Abs(tempRoot)
	if err != nil {
		_ = os.RemoveAll(tempRoot)
		return "", "", nil, fmt.Errorf("resolve isolated temp root: %w", err)
	}

	cleanupOnError := func(cause error) (string, string, func(), error) {
		_ = os.RemoveAll(tempRoot)
		return "", "", nil, cause
	}

	homeDir := filepath.Join(tempRoot, "home")
	appDataDir := filepath.Join(tempRoot, "appdata")
	xdgConfig := filepath.Join(tempRoot, "xdg-config")
	xdgData := filepath.Join(tempRoot, "xdg-data")
	xdgState := filepath.Join(tempRoot, "xdg-state")
	xdgCache := filepath.Join(tempRoot, "xdg-cache")
	xdgRuntime := filepath.Join(tempRoot, "xdg-runtime")
	downloadsDir := filepath.Join(tempRoot, "downloads")
	documentsDir := filepath.Join(tempRoot, "documents")
	musicDir := filepath.Join(tempRoot, "music")
	videosDir := filepath.Join(tempRoot, "videos")
	picturesDir := filepath.Join(tempRoot, "pictures")
	tmpDir := filepath.Join(tempRoot, "tmp")

	for _, dir := range []string{
		homeDir, appDataDir, xdgConfig, xdgData, xdgState, xdgCache, xdgRuntime,
		downloadsDir, documentsDir, musicDir, videosDir, picturesDir, tmpDir,
	} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return cleanupOnError(fmt.Errorf("create isolated directory: %w", err))
		}
	}

	snapshot := surguiLiveXDGSnapshot{
		configHome: xdg.ConfigHome,
		dataHome:   xdg.DataHome,
		stateHome:  xdg.StateHome,
		cacheHome:  xdg.CacheHome,
		runtimeDir: xdg.RuntimeDir,
		download:   xdg.UserDirs.Download,
		documents:  xdg.UserDirs.Documents,
		music:      xdg.UserDirs.Music,
		videos:     xdg.UserDirs.Videos,
		pictures:   xdg.UserDirs.Pictures,
	}

	xdg.ConfigHome = xdgConfig
	xdg.DataHome = xdgData
	xdg.StateHome = xdgState
	xdg.CacheHome = xdgCache
	xdg.RuntimeDir = xdgRuntime
	xdg.UserDirs.Download = downloadsDir
	xdg.UserDirs.Documents = documentsDir
	xdg.UserDirs.Music = musicDir
	xdg.UserDirs.Videos = videosDir
	xdg.UserDirs.Pictures = picturesDir

	t.Setenv("HOME", homeDir)
	t.Setenv("USERPROFILE", homeDir)
	t.Setenv("APPDATA", appDataDir)
	t.Setenv("LOCALAPPDATA", appDataDir)
	t.Setenv("XDG_CONFIG_HOME", xdgConfig)
	t.Setenv("XDG_DATA_HOME", xdgData)
	t.Setenv("XDG_STATE_HOME", xdgState)
	t.Setenv("XDG_CACHE_HOME", xdgCache)
	t.Setenv("XDG_RUNTIME_DIR", xdgRuntime)
	t.Setenv("TMPDIR", tmpDir)
	t.Setenv("TMP", tmpDir)
	t.Setenv("TEMP", tmpDir)

	return tempRoot, downloadsDir, snapshot.restore, nil
}

type surguiLiveHTTPResult struct {
	statusCode int
	body       []byte
	err        error
}

func surguiLiveDoAPIRequest(ctx context.Context, client *http.Client, method, rawURL, token string, body []byte) surguiLiveHTTPResult {
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, rawURL, reader)
	if err != nil {
		return surguiLiveHTTPResult{err: err}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return surguiLiveHTTPResult{err: err}
	}
	defer func() { _ = resp.Body.Close() }()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if readErr != nil {
		return surguiLiveHTTPResult{statusCode: resp.StatusCode, err: readErr}
	}
	return surguiLiveHTTPResult{statusCode: resp.StatusCode, body: data}
}

type surguiLiveHandlerTracker struct {
	mu       sync.Mutex
	active   int
	rejected int
	stopped  bool
	idleCh   chan struct{}
}

func newSurguiLiveHandlerTracker() *surguiLiveHandlerTracker {
	idleCh := make(chan struct{})
	close(idleCh)
	return &surguiLiveHandlerTracker{idleCh: idleCh}
}

func (t *surguiLiveHandlerTracker) wrap(next http.Handler) http.Handler {
	if next == nil {
		next = http.DefaultServeMux
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.enter() {
			http.Error(w, "handler registration stopped", http.StatusServiceUnavailable)
			return
		}
		defer t.leave()
		next.ServeHTTP(w, r)
	})
}

func (t *surguiLiveHandlerTracker) enter() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.stopped {
		t.rejected++
		return false
	}
	if t.active == 0 {
		t.idleCh = make(chan struct{})
	}
	t.active++
	return true
}

func (t *surguiLiveHandlerTracker) leave() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.active <= 0 {
		t.rejected++
		return
	}
	t.active--
	if t.active == 0 {
		close(t.idleCh)
	}
}

func (t *surguiLiveHandlerTracker) stop() {
	t.mu.Lock()
	t.stopped = true
	t.mu.Unlock()
}

func (t *surguiLiveHandlerTracker) waitStoppedAndIdle(timeout time.Duration) error {
	if timeout <= 0 {
		return fmt.Errorf("handler tracker deadline expired before wait")
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		t.mu.Lock()
		if !t.stopped {
			t.mu.Unlock()
			return fmt.Errorf("handler tracker still accepting registrations")
		}
		active := t.active
		rejected := t.rejected
		idleCh := t.idleCh
		t.mu.Unlock()
		if active == 0 {
			if rejected != 0 {
				return fmt.Errorf("%d handler registration(s) attempted after stop", rejected)
			}
			return nil
		}
		select {
		case <-idleCh:
		case <-timer.C:
			return fmt.Errorf("handlers still active after deadline: active=%d rejected=%d", active, rejected)
		}
	}
}

func surguiLiveWaitDone(ch <-chan struct{}, timeout time.Duration) bool {
	if timeout <= 0 {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	}
}

func surguiLiveRemaining(deadline time.Time, what string) (time.Duration, error) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, fmt.Errorf("%s deadline expired", what)
	}
	return remaining, nil
}

type surguiLiveOrigin struct {
	listener    net.Listener
	server      *http.Server
	tracker     *surguiLiveHandlerTracker
	url         string
	payload     []byte
	releaseCh   chan struct{}
	releaseOnce sync.Once
	heldCh      chan struct{}
	heldOnce    sync.Once
	canceledCh  chan struct{}
	cancelOnce  sync.Once
	serveDone   chan struct{}
}

func surguiLiveStartOrigin(payload []byte) (*surguiLiveOrigin, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, fmt.Errorf("bind loopback origin: %w", err)
	}
	tracker := newSurguiLiveHandlerTracker()
	o := &surguiLiveOrigin{
		listener:   ln,
		tracker:    tracker,
		url:        "http://" + ln.Addr().String(),
		payload:    append([]byte(nil), payload...),
		releaseCh:  make(chan struct{}),
		heldCh:     make(chan struct{}),
		canceledCh: make(chan struct{}),
		serveDone:  make(chan struct{}),
	}
	o.server = &http.Server{
		Handler:           tracker.wrap(o),
		ReadHeaderTimeout: 10 * time.Second,
	}
	go func() {
		defer close(o.serveDone)
		_ = o.server.Serve(ln)
	}()
	return o, nil
}

func (o *surguiLiveOrigin) release() {
	o.releaseOnce.Do(func() { close(o.releaseCh) })
}

func (o *surguiLiveOrigin) markHeld() {
	o.heldOnce.Do(func() { close(o.heldCh) })
}

func (o *surguiLiveOrigin) markCanceled() {
	o.cancelOnce.Do(func() { close(o.canceledCh) })
}

func (o *surguiLiveOrigin) held() bool {
	select {
	case <-o.heldCh:
		return true
	default:
		return false
	}
}

func (o *surguiLiveOrigin) canceled() bool {
	select {
	case <-o.canceledCh:
		return true
	default:
		return false
	}
}

func (o *surguiLiveOrigin) closeBounded(timeout time.Duration) error {
	if timeout <= 0 {
		return fmt.Errorf("origin shutdown deadline must be positive")
	}
	if o.tracker == nil {
		return fmt.Errorf("origin handler tracker missing")
	}
	deadline := time.Now().Add(timeout)
	o.tracker.stop()
	o.release()
	if o.server != nil {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		shutdownErr := o.server.Shutdown(ctx)
		cancel()
		if shutdownErr != nil {
			_ = o.server.Close()
			return fmt.Errorf("origin server shutdown: %w", shutdownErr)
		}
	}
	if o.listener != nil {
		_ = o.listener.Close()
	}
	if o.serveDone != nil {
		remaining, err := surguiLiveRemaining(deadline, "origin serve goroutine")
		if err != nil {
			return err
		}
		if !surguiLiveWaitDone(o.serveDone, remaining) {
			return fmt.Errorf("origin serve goroutine did not stop")
		}
	}
	remaining, err := surguiLiveRemaining(deadline, "origin handler drain")
	if err != nil {
		return err
	}
	if err := o.tracker.waitStoppedAndIdle(remaining); err != nil {
		return fmt.Errorf("origin handler tracker: %w", err)
	}
	return nil
}

func surguiLiveParseRange(header string, size int64) (int64, int64, bool) {
	if !strings.HasPrefix(header, "bytes=") {
		return 0, 0, false
	}
	parts := strings.Split(strings.TrimPrefix(header, "bytes="), "-")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, 0, false
	}
	var start, end int64
	if _, err := fmt.Sscanf(parts[0], "%d", &start); err != nil {
		return 0, 0, false
	}
	if _, err := fmt.Sscanf(parts[1], "%d", &end); err != nil {
		return 0, 0, false
	}
	if start < 0 || end < start || start >= size {
		return 0, 0, false
	}
	if end >= size {
		end = size - 1
	}
	return start, end, true
}

func (o *surguiLiveOrigin) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/artifact.bin" {
		http.NotFound(w, r)
		return
	}
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	rangeHeader := r.Header.Get("Range")
	if rangeHeader == "bytes=0-0" {
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes 0-0/%d", len(o.payload)))
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(o.payload[:1])
		return
	}

	o.markHeld()
	select {
	case <-o.releaseCh:
	case <-r.Context().Done():
		o.markCanceled()
		return
	}

	if rangeHeader == "" {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(o.payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(o.payload)
		return
	}
	start, end, ok := surguiLiveParseRange(rangeHeader, int64(len(o.payload)))
	if !ok {
		http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(o.payload)))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", end-start+1))
	w.WriteHeader(http.StatusPartialContent)
	_, _ = w.Write(o.payload[start : end+1])
}

func TestSurguiLifecycleLiveSchedulerRemoval(t *testing.T) {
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
		httpServer     *http.Server
		httpTracker    *surguiLiveHandlerTracker
		httpDone       chan struct{}
		httpPort       int
		httpStarted    bool
		deleteCancel   context.CancelFunc
		deleteStarted  bool
		deleteDone     chan struct{}
		deleteResult   surguiLiveHTTPResult
		beforeCh        chan types.DownloadEvent
		afterCh         chan types.DownloadEvent
		eventReleaseCh  chan types.DownloadEvent
		releaseOnce     sync.Once
		expectedRemoval atomic.Pointer[surguiLiveExpectedRemoval]
		gateEntered     atomic.Bool
		gateReleased    atomic.Bool
		hookErrCh       chan string
		restoreProbe    func()
	)

	abortTeardown := func(reason string) {
		fmt.Fprintf(os.Stderr, "CI_DIAG:lifecycle_live_scheduler_teardown_unproven reason=%s\n", reason)
		os.Exit(1)
	}
	abortPreHandler := func(reason string) {
		fmt.Fprintf(os.Stderr, "CI_DIAG:lifecycle_live_scheduler_pre_handler_gate_unproven reason=%s\n", reason)
		os.Exit(1)
	}

	defer func() {
		if eventReleaseCh != nil && !gateReleased.Load() {
			if deleteStarted || gateEntered.Load() {
				abortTeardown("pre-handler-gate-unreleased")
			}
		}
		if deleteCancel != nil {
			deleteCancel()
		}
		if apiClient != nil {
			apiClient.CloseIdleConnections()
		}
		if deleteStarted && deleteDone != nil {
			if !surguiLiveWaitDone(deleteDone, surguiLiveDiagWait) {
				abortTeardown("delete-handler")
			}
		}
		if httpStarted {
			if httpTracker == nil || httpServer == nil {
				abortTeardown("http-handler-tracker-missing")
			}
			httpTracker.stop()
			shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), surguiLiveDiagWait)
			shutdownErr := httpServer.Shutdown(shutdownCtx)
			shutdownCancel()
			if shutdownErr != nil {
				abortTeardown("http-server-shutdown")
			}
			if !surguiLiveWaitDone(httpDone, surguiLiveDiagWait) {
				abortTeardown("http-serve-goroutine")
			}
			if err := httpTracker.waitStoppedAndIdle(surguiLiveDiagWait); err != nil {
				abortTeardown("http-handlers")
			}
			removeActivePort()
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
				_ = executeGlobalShutdown("CI live scheduler diagnostic cleanup")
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
			t.Fatalf("resolved %s escaped isolated temp root: %q", check.label, check.path)
		}
	}
	if !surguiLivePathUnder(tempRoot, downloadsDir) {
		t.Fatalf("configured downloads dir escaped isolated temp root: %q", downloadsDir)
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
		t.Fatalf("settings path escaped isolated temp root: %q", config.GetSettingsPath())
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
		t.Fatalf("configured store state directory escaped isolated temp root: %q", store.StateDirectory())
	}

	httpPort, httpListener, err = bindServerListener(0)
	if err != nil {
		t.Fatalf("bind production HTTP listener: %v", err)
	}
	if activeBindHost != "127.0.0.1" {
		t.Fatalf("production HTTP bind host = %q, want loopback", activeBindHost)
	}
	saveActivePort(httpPort)
	tokenPath := resolveTokenPath()
	if !surguiLivePathUnder(tempRoot, tokenPath) {
		t.Fatalf("resolved auth token path escaped isolated temp root: %q", tokenPath)
	}
	if !surguiLivePathUnder(tempRoot, resolveRuntimeDir()) {
		t.Fatalf("resolved runtime dir escaped isolated temp root: %q", resolveRuntimeDir())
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
		if serveErr := httpServer.Serve(httpListener); serveErr != nil && serveErr != http.ErrServerClosed {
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
	payload := bytes.Repeat([]byte("surgui-live-scheduler-diagnostic\n"), payloadSize/len("surgui-live-scheduler-diagnostic\n")+1)
	payload = payload[:payloadSize]
	origin, err = surguiLiveStartOrigin(payload)
	if err != nil {
		t.Fatalf("start loopback controlled origin: %v", err)
	}
	if !strings.HasPrefix(origin.url, "http://127.0.0.1:") {
		t.Fatalf("origin URL is not loopback: %q", origin.url)
	}

	const unrelatedID = "surgui-live-scheduler-unrelated"
	unrelatedURL := origin.url + "/unrelated.bin"
	unrelatedDest := filepath.Join(downloadsDir, "unrelated.bin")
	unrelatedRow := types.DownloadRecord{
		ID:         unrelatedID,
		URL:        unrelatedURL,
		URLHash:    store.URLHash(unrelatedURL),
		DestPath:   unrelatedDest,
		Filename:   "unrelated.bin",
		Status:     "paused",
		TotalSize:  123,
		Downloaded: 45,
	}
	if err := store.AddToMasterList(unrelatedRow); err != nil {
		t.Fatalf("seed unrelated synthetic row: %v", err)
	}
	if err := store.SaveStateWithOptions(unrelatedURL, unrelatedDest, &unrelatedRow, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed unrelated detail state: %v", err)
	}
	unrelatedBefore, err := store.GetDownload(unrelatedID)
	if err != nil || unrelatedBefore == nil {
		t.Fatalf("snapshot unrelated synthetic row: row=%+v err=%v", unrelatedBefore, err)
	}
	unrelatedStatesBefore, err := store.LoadStates([]string{unrelatedID})
	if err != nil || unrelatedStatesBefore[unrelatedID] == nil {
		t.Fatalf("snapshot unrelated detail state: err=%v state=%+v", err, unrelatedStatesBefore[unrelatedID])
	}

	sentinelPath := filepath.Join(downloadsDir, "sentinel.bin")
	sentinelBytes := []byte("surgui live scheduler sentinel bytes")
	if err := os.WriteFile(sentinelPath, sentinelBytes, 0o600); err != nil {
		t.Fatalf("seed sentinel file: %v", err)
	}
	assertFileBytes := func(label, path string, want []byte) {
		t.Helper()
		got, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("read %s: %v", label, readErr)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s bytes changed", label)
		}
	}
	assertUnrelatedUnchanged := func(when string) {
		t.Helper()
		row, rowErr := store.GetDownload(unrelatedID)
		if rowErr != nil || !reflect.DeepEqual(row, unrelatedBefore) {
			t.Fatalf("unrelated synthetic row changed %s: row=%+v err=%v", when, row, rowErr)
		}
		states, stateErr := store.LoadStates([]string{unrelatedID})
		if stateErr != nil || !reflect.DeepEqual(states[unrelatedID], unrelatedStatesBefore[unrelatedID]) {
			t.Fatalf("unrelated detail state changed %s: state=%+v err=%v", when, states[unrelatedID], stateErr)
		}
		assertFileBytes("sentinel", sentinelPath, sentinelBytes)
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
			expected := expectedRemoval.Load()
			if expected == nil || strings.TrimSpace(expected.id) == "" || strings.TrimSpace(expected.destPath) == "" {
				abortPreHandler("expected-removal-not-ready")
			}
			if !surguiLivePathUnder(tempRoot, expected.destPath) {
				abortPreHandler("expected-dest-not-confined")
			}
			if event.Type != types.EventRemoved {
				abortPreHandler("event-type-mismatch")
			}
			if event.DownloadID != expected.id {
				abortPreHandler("event-id-mismatch")
			}
			if event.DestPath != expected.destPath {
				abortPreHandler("event-dest-mismatch")
			}
			if !surguiLivePathUnder(tempRoot, event.DestPath) {
				abortPreHandler("event-dest-not-confined")
			}
			gateEntered.Store(true)
			select {
			case beforeCh <- event:
			case <-time.After(surguiLiveDiagWait):
				abortPreHandler("pre-handler-signal-timeout")
			}
			select {
			case released, ok := <-eventReleaseCh:
				if !ok {
					abortPreHandler("pre-handler-release-channel-closed")
				}
				if released.Type != types.EventRemoved ||
					released.DownloadID != expected.id ||
					released.DestPath != expected.destPath ||
					!surguiLivePathUnder(tempRoot, released.DestPath) ||
					!surguiLiveSameIdentity(released, event) {
					abortPreHandler("pre-handler-release-not-exact-validated-event")
				}
			case <-time.After(surguiLiveDiagWait):
				abortPreHandler("pre-handler-release-timeout")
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

	restoreProbe = GlobalLifecycle.InstallEventRemovedDiagProbe(probe)

	submitBody, err := json.Marshal(map[string]any{
		"url":            origin.url + "/artifact.bin",
		"filename":       "artifact.bin",
		"path":           downloadsDir,
		"skip_approval": true,
		"workers":       1,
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
		t.Fatalf("POST /download status = %d body=%q", submitResult.statusCode, string(submitResult.body))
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
		t.Fatalf("destination path escaped isolated temp root: %q", destPath)
	}
	expectation := &surguiLiveExpectedRemoval{id: jobID, destPath: destPath}
	if !expectedRemoval.CompareAndSwap(nil, expectation) {
		t.Fatal("expected removal identity already published")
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
		t.Fatalf("incomplete working file unavailable while transfer held: info=%v err=%v", info, statErr)
	}
	activeRow, err := store.GetDownload(jobID)
	if err != nil || activeRow == nil {
		t.Fatalf("active job row unavailable before delete: row=%+v err=%v", activeRow, err)
	}
	if activeRow.DestPath != destPath {
		t.Fatalf("active job row DestPath = %q, want %q", activeRow.DestPath, destPath)
	}
	assertUnrelatedUnchanged("before delete")

	deleteCtx, cancelDelete := context.WithCancel(context.Background())
	deleteCancel = cancelDelete
	deleteDone = make(chan struct{})
	deleteStarted = true
	deleteURL := apiBase + "/delete?id=" + url.QueryEscape(jobID)
	go func() {
		defer close(deleteDone)
		deleteResult = surguiLiveDoAPIRequest(deleteCtx, apiClient, http.MethodPost, deleteURL, token, nil)
	}()

	var pre types.DownloadEvent
	select {
	case pre = <-beforeCh:
	case <-time.After(surguiLiveDiagWait):
		t.Fatal("timed out waiting for EventRemoved pre-handler gate; production wiring did not deliver EventRemoved (no bridge substituted)")
	}
	checkHookErr()

	select {
	case <-deleteDone:
	case <-time.After(surguiLiveDiagWait):
		t.Fatal("DELETE route response did not return within bound while EventRemoved handler was held")
	}
	checkHookErr()
	if deleteResult.err != nil {
		t.Fatalf("POST /delete via production route: %v", deleteResult.err)
	}
	if deleteResult.statusCode != http.StatusOK {
		t.Fatalf("POST /delete status = %d body=%q", deleteResult.statusCode, string(deleteResult.body))
	}

	expectedEvent := types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: jobID,
		Filename:   "artifact.bin",
		DestPath:   destPath,
		Completed:  false,
	}
	if !reflect.DeepEqual(pre, expectedEvent) {
		t.Fatalf("pre-handler EventRemoved = %+v, want %+v", pre, expectedEvent)
	}
	if pre.Completed {
		t.Fatal("pre-handler EventRemoved marked incomplete job as completed")
	}
	heldRow, err := store.GetDownload(jobID)
	if err != nil || heldRow == nil {
		t.Fatalf("target row unavailable while EventRemoved handler held: row=%+v err=%v", heldRow, err)
	}
	if heldRow.DestPath != destPath {
		t.Fatalf("target row DestPath changed while handler held: got %q want %q", heldRow.DestPath, destPath)
	}
	if info, statErr := os.Lstat(incompletePath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatalf("incomplete working file changed while EventRemoved handler held: info=%v err=%v", info, statErr)
	}
	assertUnrelatedUnchanged("while EventRemoved handler held")
	select {
	case event := <-afterCh:
		t.Fatalf("post-handler ack arrived before release: %+v", event)
	default:
	}

	releaseOnce.Do(func() {
		gateReleased.Store(true)
		eventReleaseCh <- pre
	})
	var post types.DownloadEvent
	select {
	case post = <-afterCh:
	case <-time.After(surguiLiveDiagWait):
		t.Fatal("timed out waiting for EventRemoved post-handler ack")
	}
	checkHookErr()
	if !reflect.DeepEqual(post, pre) {
		t.Fatalf("post-handler ack = %+v, want exact pre-handler event %+v", post, pre)
	}

	assertPostAckState := func(when string) {
		t.Helper()
		row, rowErr := store.GetDownload(jobID)
		if rowErr != nil || row != nil {
			t.Fatalf("target row present %s: row=%+v err=%v", when, row, rowErr)
		}
		states, stateErr := store.LoadStates([]string{jobID})
		if stateErr != nil || states[jobID] != nil {
			t.Fatalf("target detail state present %s: state=%+v err=%v", when, states[jobID], stateErr)
		}
		if _, statErr := os.Lstat(incompletePath); !os.IsNotExist(statErr) {
			t.Fatalf("incomplete working file present %s: err=%v", when, statErr)
		}
		if _, statErr := os.Lstat(destPath); !os.IsNotExist(statErr) {
			t.Fatalf("final destination file present %s: err=%v", when, statErr)
		}
		assertUnrelatedUnchanged(when)
	}
	assertPostAckState("immediately after post-handler ack")

	resurrected := false
	var resurrectedRow *types.DownloadRecord
	settleDeadline := time.Now().Add(surguiLiveDiagSettle)
	for time.Now().Before(settleDeadline) {
		row, rowErr := store.GetDownload(jobID)
		if rowErr != nil {
			t.Fatalf("poll target row for resurrection: %v", rowErr)
		}
		if row != nil {
			resurrected = true
			rowCopy := *row
			resurrectedRow = &rowCopy
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if resurrected {
		t.Fatalf("row resurrection observed after post-handler ack: row=%+v", resurrectedRow)
	}
	assertPostAckState("after bounded settle window")

	originObserved := "request-canceled"
	if !origin.canceled() {
		originObserved = "held-until-cleanup-release"
	}
	t.Logf("CI_DIAG:lifecycle_live_scheduler runtime_label=in-process_actual_runtime production_initialization=initializeRootLocalRuntime production_service=GlobalService production_lifecycle=GlobalLifecycle production_pool=GlobalPool real_scheduler=true single_production_worker=true standalone_daemon=false production_http_route=true pre_event_identity=exact pre_event_completed=false pre_dest=incomplete pre_incomplete_file=present unrelated_row=unchanged unrelated_detail=unchanged sentinel=unchanged delete_response_bounded=true post_ack_handler_returned=true post_ack_row=deleted post_ack_detail=deleted incomplete_file_after=removed final_file_after=absent row_resurrection=none settle_checked=true origin_transfer=%s authorization_safety_evidence=false",
		originObserved)
}
