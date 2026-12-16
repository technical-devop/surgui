// SURGUI CI DIAGNOSTIC FIXTURE -- NEVER MERGE INTO PRODUCT SOURCES.
//
// DB-only service-path observation only; it is not evidence that identity
// removal is safe. This fixture constructs a standalone orchestrator EventBus,
// a LifecycleManager with a nil scheduler, and a LocalDownloadService directly
// over them. It does NOT exercise a running daemon, a live scheduler, or
// production initialization; the actual owned-daemon lifecycle gap remains
// UNVERIFIED by this observation.
//
// This file is copied by the CI-only diagnostic matrix in
// .github/workflows/linux-build.yml into a freshly extracted, product-patched
// staging tree. All synthetic state and files live under a manually managed
// per-run temp directory; all waits and teardown are bounded. The incomplete
// and complete cases are separate top-level tests intended to run in separate
// OS test processes via separate exact -run selectors and bounded -timeout.
// The EventRemoved event is produced by the real LocalDownloadService.Delete
// path, and one production StartEventWorker is registered via the production
// startLifecycleEventWorker helper over StreamLifecycleEvents.
package cmd

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/orchestrator"
	"github.com/SurgeDM/Surge/internal/service"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

// surguiRemovedDiagSystemRootEnv is a private CI-only env var passing the
// original Windows SystemRoot that TestMain replaces with a temp directory.
// The fixture restores it only inside its own process/test and never prints it.
const (
	surguiRemovedDiagWait          = 5 * time.Second
	surguiRemovedDiagSystemRootEnv = "SURGUI_LIFECYCLE_DIAGNOSTIC_SYSTEM_ROOT"
)

func surguiRemovedDiagSameIdentity(a, b types.DownloadEvent) bool {
	return a.Type == b.Type &&
		a.DownloadID == b.DownloadID &&
		a.Filename == b.Filename &&
		a.DestPath == b.DestPath &&
		a.Completed == b.Completed
}

type surguiRemovedDiagCase struct {
	name        string
	id          string
	status      string
	completed   bool
	seedPartial bool
}

func TestSurguiLifecycleRemovedBarrierIncomplete(t *testing.T) {
	surguiRunRemovedBarrierCase(t, surguiRemovedDiagCase{
		name:        "incomplete-cancel-removes-partial-preserves-completed",
		id:          "surgui-diag-removed-incomplete",
		status:      "paused",
		completed:   false,
		seedPartial: true,
	})
}

func TestSurguiLifecycleRemovedBarrierCompleted(t *testing.T) {
	surguiRunRemovedBarrierCase(t, surguiRemovedDiagCase{
		name:        "completed-removal-preserves-completed",
		id:          "surgui-diag-removed-completed",
		status:      "completed",
		completed:   true,
		seedPartial: false,
	})
}

func surguiRestoreDiagSystemRoot(t *testing.T) {
	t.Helper()
	original := os.Getenv(surguiRemovedDiagSystemRootEnv)
	if original == "" {
		if runtime.GOOS == "windows" {
			t.Fatal("missing private original SystemRoot environment for lifecycle diagnostic")
		}
		return
	}
	t.Setenv("SystemRoot", original)
}

func surguiRunRemovedBarrierCase(t *testing.T, tc surguiRemovedDiagCase) {
	t.Helper()
	surguiRestoreDiagSystemRoot(t)

	tempDir, err := os.MkdirTemp("", "surgui-lifecycle-removed-*")
	if err != nil {
		t.Fatalf("create isolated synthetic temp dir: %v", err)
	}

	previousState := store.StateDirectory()
	store.CloseDB()
	store.Configure(filepath.Join(tempDir, "surge.db"))

	var (
		mgr           *orchestrator.LifecycleManager
		restoreProbe  func()
		stopWorker    func()
		workerStarted bool
		releaseCh     chan types.DownloadEvent
		releaseOnce   sync.Once
		deleteDone    chan struct{}
		deleteStarted bool
		deleteErr     error
		hookErrCh     chan string
	)
	abortTeardown := func(reason string) {
		fmt.Fprintf(os.Stderr, "CI_DIAG:lifecycle_removed_teardown_unproven reason=%s\n", reason)
		os.Exit(1)
	}

	defer func() {
		if releaseCh != nil {
			releaseOnce.Do(func() { close(releaseCh) })
		}
		if deleteStarted {
			select {
			case <-deleteDone:
			case <-time.After(surguiRemovedDiagWait):
				abortTeardown("delete-goroutine")
			}
		}
		if mgr != nil {
			teardownDone := make(chan struct{})
			go func() {
				mgr.Shutdown()
				if workerStarted && stopWorker != nil {
					stopWorker()
				}
				close(teardownDone)
			}()
			select {
			case <-teardownDone:
			case <-time.After(surguiRemovedDiagWait):
				abortTeardown("lifecycle-worker")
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
		store.CloseDB()
		if previousState != "" {
			store.Configure(filepath.Join(previousState, "surge.db"))
		}
		if err := os.RemoveAll(tempDir); err != nil {
			t.Errorf("remove isolated synthetic temp dir: %v", err)
		}
	}()

	dataDir := filepath.Join(tempDir, "data")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("create isolated data dir: %v", err)
	}
	destPath := filepath.Join(dataDir, "artifact.bin")
	partialPath := destPath + types.IncompleteSuffix
	sentinelPath := filepath.Join(dataDir, "sentinel.bin")
	completedBytes := []byte("surgui diagnostic completed bytes")
	partialBytes := []byte("surgui diagnostic partial bytes")
	sentinelBytes := []byte("surgui diagnostic sentinel bytes")
	url := "https://example.invalid/" + tc.id

	if err := os.WriteFile(destPath, completedBytes, 0o600); err != nil {
		t.Fatalf("seed completed bytes: %v", err)
	}
	if tc.seedPartial {
		if err := os.WriteFile(partialPath, partialBytes, 0o600); err != nil {
			t.Fatalf("seed partial bytes: %v", err)
		}
	}
	if err := os.WriteFile(sentinelPath, sentinelBytes, 0o600); err != nil {
		t.Fatalf("seed sentinel bytes: %v", err)
	}

	record := types.DownloadRecord{
		ID:         tc.id,
		URL:        url,
		URLHash:    store.URLHash(url),
		DestPath:   destPath,
		Filename:   "artifact.bin",
		Status:     tc.status,
		TotalSize:  int64(len(completedBytes)),
		Downloaded: int64(len(completedBytes)),
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed master record: %v", err)
	}
	if err := store.SaveStateWithOptions(url, destPath, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed detail state: %v", err)
	}
	recordBefore, err := store.GetDownload(tc.id)
	if err != nil || recordBefore == nil {
		t.Fatalf("snapshot seeded master record: record=%+v err=%v", recordBefore, err)
	}
	statesBefore, err := store.LoadStates([]string{tc.id})
	if err != nil {
		t.Fatalf("snapshot seeded detail state: %v", err)
	}
	if statesBefore[tc.id] == nil {
		t.Fatal("seeded detail state missing before observation")
	}

	// DB-only service-path fixture: standalone bus, nil scheduler manager, and
	// a local service directly over them (no daemon/live scheduler/production init).
	bus := orchestrator.NewEventBus()
	mgr = orchestrator.NewLifecycleManager(nil, bus, nil)
	svc := service.NewLocalDownloadService(mgr)

	beforeCh := make(chan types.DownloadEvent, 1)
	afterCh := make(chan types.DownloadEvent, 1)
	releaseCh = make(chan types.DownloadEvent, 1)
	hookErrCh = make(chan string, 4)
	reportHookErr := func(message string) {
		select {
		case hookErrCh <- message:
		default:
		}
	}
	probe := func(event types.DownloadEvent, phase string) {
		switch phase {
		case "before":
			select {
			case beforeCh <- event:
			case <-time.After(surguiRemovedDiagWait):
				reportHookErr("pre-handler signal timed out")
			}
			select {
			case released, ok := <-releaseCh:
				if !ok || !surguiRemovedDiagSameIdentity(released, event) {
					reportHookErr("pre-handler released without exact held event identity")
				}
			case <-time.After(surguiRemovedDiagWait):
				reportHookErr("pre-handler bounded wait expired")
			}
		case "after":
			select {
			case afterCh <- event:
			case <-time.After(surguiRemovedDiagWait):
				reportHookErr("post-handler ack timed out")
			}
		default:
			reportHookErr("unexpected diagnostic phase: " + phase)
		}
	}

	restoreProbe = mgr.InstallEventRemovedDiagProbe(probe)
	workerStop, err := startLifecycleEventWorker(svc, mgr)
	if err != nil {
		t.Fatalf("register production lifecycle worker: %v", err)
	}
	stopWorker = workerStop
	workerStarted = true

	checkHookErr := func() {
		t.Helper()
		select {
		case message := <-hookErrCh:
			t.Fatalf("diagnostic seam: %s", message)
		default:
		}
	}
	assertFileBytes := func(path string, want []byte) {
		t.Helper()
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("read %s: %v", path, err)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("%s bytes = %q, want %q", path, got, want)
		}
	}

	deleteDone = make(chan struct{})
	deleteStarted = true
	go func() {
		defer close(deleteDone)
		deleteErr = svc.Delete(tc.id)
	}()

	var pre types.DownloadEvent
	select {
	case pre = <-beforeCh:
	case <-time.After(surguiRemovedDiagWait):
		t.Fatal("timed out waiting for EventRemoved pre-handler gate")
	}
	checkHookErr()

	select {
	case <-deleteDone:
		if deleteErr != nil {
			t.Fatalf("service.Delete failed: %v", deleteErr)
		}
	case <-time.After(surguiRemovedDiagWait):
		t.Fatal("service.Delete did not return while EventRemoved handler was held")
	}
	checkHookErr()

	expectedEvent := types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: tc.id,
		Filename:   "artifact.bin",
		DestPath:   destPath,
		Completed:  tc.completed,
	}
	if !reflect.DeepEqual(pre, expectedEvent) {
		t.Fatalf("pre-handler EventRemoved = %+v, want %+v", pre, expectedEvent)
	}

	recordWhileHeld, err := store.GetDownload(tc.id)
	if err != nil || recordWhileHeld == nil {
		t.Fatalf("old record unavailable while held: record=%+v err=%v", recordWhileHeld, err)
	}
	if !reflect.DeepEqual(recordWhileHeld, recordBefore) {
		t.Fatalf("old record changed while held: got %+v, want %+v", recordWhileHeld, recordBefore)
	}
	statesWhileHeld, err := store.LoadStates([]string{tc.id})
	if err != nil {
		t.Fatalf("load detail state while held: %v", err)
	}
	if !reflect.DeepEqual(statesWhileHeld[tc.id], statesBefore[tc.id]) {
		t.Fatalf("old detail state changed while held: got %+v, want %+v", statesWhileHeld[tc.id], statesBefore[tc.id])
	}
	assertFileBytes(destPath, completedBytes)
	if tc.seedPartial {
		assertFileBytes(partialPath, partialBytes)
	}
	assertFileBytes(sentinelPath, sentinelBytes)
	select {
	case event := <-afterCh:
		t.Fatalf("post-handler ack arrived before release: %+v", event)
	default:
	}

	releaseOnce.Do(func() { releaseCh <- pre })

	var post types.DownloadEvent
	select {
	case post = <-afterCh:
	case <-time.After(surguiRemovedDiagWait):
		t.Fatal("timed out waiting for EventRemoved post-handler ack")
	}
	checkHookErr()
	if !reflect.DeepEqual(post, pre) {
		t.Fatalf("post-handler ack = %+v, want exact pre-handler event %+v", post, pre)
	}

	if got, err := store.GetDownload(tc.id); err != nil || got != nil {
		t.Fatalf("old record survived post-handler ack: record=%+v err=%v", got, err)
	}
	statesAfter, err := store.LoadStates([]string{tc.id})
	if err != nil {
		t.Fatalf("load detail state after ack: %v", err)
	}
	if statesAfter[tc.id] != nil {
		t.Fatalf("detail state survived post-handler ack: %+v", statesAfter[tc.id])
	}
	if tc.status != "completed" {
		if saved, err := store.LoadState(url, destPath); !errors.Is(err, os.ErrNotExist) || saved != nil {
			t.Fatalf("resume state survived post-handler ack: state=%+v err=%v", saved, err)
		}
	}
	if tc.seedPartial {
		if _, err := os.Lstat(partialPath); !os.IsNotExist(err) {
			t.Fatalf("partial working file survived normal incomplete removal: %v", err)
		}
	}
	assertFileBytes(destPath, completedBytes)
	assertFileBytes(sentinelPath, sentinelBytes)

	partialOutcome := "not-seeded"
	if tc.seedPartial {
		partialOutcome = "removed-by-baseline-handler"
	}
	t.Logf("CI_DIAG:lifecycle_removed_baseline case=%s observation=db_only_service_path standalone_bus=true scheduler=nil daemon=not-running production_initialization=not-exercised pre_record=present post_record=deleted completed_bytes=preserved partial=%s sentinel=preserved actual_owned_daemon_lifecycle_gap=unverified",
		tc.name, partialOutcome)
}
