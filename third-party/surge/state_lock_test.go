package cmd

import (
	"bytes"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

func restoreSurguiStateLockSystemRoot(t *testing.T) {
	t.Helper()
	if runtime.GOOS != "windows" {
		return
	}
	savedSystemRoot := os.Getenv("SURGUI_COLLISION_TEST_SYSTEM_ROOT")
	if savedSystemRoot == "" {
		t.Fatal("state lock test requires saved system root")
	}
	t.Setenv("SystemRoot", savedSystemRoot)
}

func createSurguiStateLockDirLink(t *testing.T, target, link string) {
	t.Helper()
	if err := os.Symlink(target, link); err == nil {
		return
	}
	if runtime.GOOS == "windows" {
		restoreSurguiStateLockSystemRoot(t)
		if err := exec.Command("cmd", "/c", "mklink", "/J", link, target).Run(); err == nil {
			return
		}
	}
	t.Fatal("could not create test directory link")
}

func writeSurguiStateLockBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal("write test bytes failed")
	}
}

func assertSurguiStateLockBytes(t *testing.T, path string, want []byte, message string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, want) {
		t.Fatal(message)
	}
}

type surguiStateLockRoot struct {
	dir    string
	mu     sync.Mutex
	retain bool
}

func newSurguiStateLockRoot(t *testing.T) *surguiStateLockRoot {
	t.Helper()
	dir, err := os.MkdirTemp("", "surgui-state-lock-")
	if err != nil {
		t.Fatal("create state lock fixture root failed")
	}
	root := &surguiStateLockRoot{dir: dir}
	t.Cleanup(func() {
		root.mu.Lock()
		retain := root.retain
		root.mu.Unlock()
		if retain {
			return
		}
		if err := os.RemoveAll(dir); err != nil {
			t.Errorf("remove state lock fixture root failed")
		}
	})
	return root
}

func (r *surguiStateLockRoot) path(parts ...string) string {
	all := append([]string{r.dir}, parts...)
	return filepath.Join(all...)
}

func (r *surguiStateLockRoot) markRetain() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.retain = true
	r.mu.Unlock()
}

func surguiStateLockRandomToken(t *testing.T) string {
	t.Helper()
	raw := make([]byte, 32)
	if _, err := rand.Read(raw); err != nil {
		t.Fatal("generate test token failed")
	}
	return "surgui-test-token-" + hex.EncodeToString(raw)
}

func surguiStateLockIsolatedEnv(t *testing.T, root *surguiStateLockRoot, stateHome, configHome, runtimeBase string, extra ...string) []string {
	t.Helper()
	if root == nil {
		t.Fatal("state lock fixture root unavailable")
	}
	if err := os.MkdirAll(stateHome, 0o755); err != nil {
		t.Fatal("prepare state home failed")
	}
	if err := os.MkdirAll(configHome, 0o755); err != nil {
		t.Fatal("prepare config home failed")
	}
	if err := os.MkdirAll(runtimeBase, 0o755); err != nil {
		t.Fatal("prepare runtime home failed")
	}
	scratch, err := os.MkdirTemp(root.dir, "child-")
	if err != nil {
		t.Fatal("prepare child sandbox failed")
	}
	childTemp := filepath.Join(scratch, "temp")
	childCache := filepath.Join(scratch, "xdg-cache")
	childConfigDirs := filepath.Join(scratch, "xdg-config-dirs")
	childDataDirs := filepath.Join(scratch, "xdg-data-dirs")
	for _, dir := range []string{childTemp, childCache, childConfigDirs, childDataDirs} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal("prepare child sandbox dir failed")
		}
	}
	env := []string{
		"XDG_CONFIG_HOME=" + configHome,
		"XDG_STATE_HOME=" + stateHome,
		"XDG_DATA_HOME=" + configHome,
		"XDG_CACHE_HOME=" + childCache,
		"XDG_RUNTIME_DIR=" + runtimeBase,
		"XDG_CONFIG_DIRS=" + childConfigDirs,
		"XDG_DATA_DIRS=" + childDataDirs,
		"HOME=" + configHome,
		"APPDATA=" + stateHome,
		"LOCALAPPDATA=" + configHome,
		"USERPROFILE=" + configHome,
		"TEMP=" + childTemp,
		"TMP=" + childTemp,
		"TMPDIR=" + childTemp,
	}
	if runtime.GOOS == "windows" {
		trustedSystemRoot := strings.TrimSpace(os.Getenv("SURGUI_COLLISION_TEST_SYSTEM_ROOT"))
		if trustedSystemRoot == "" {
			t.Fatal("state lock test requires saved system root")
		}
		env = append(env,
			"SystemRoot="+trustedSystemRoot,
			"SURGUI_COLLISION_TEST_SYSTEM_ROOT="+trustedSystemRoot,
		)
	}
	env = append(env, extra...)
	return env
}

func TestSurguiStateLockExclusiveAndIndependentStore(t *testing.T) {
	base := t.TempDir()
	storeA := filepath.Join(base, "state-a")
	storeB := filepath.Join(base, "state-b")
	if err := os.MkdirAll(storeA, 0o755); err != nil {
		t.Fatal("create state-a failed")
	}
	lockPathA, err := stateStoreLockPath(storeA)
	if err != nil {
		t.Fatal("resolve state lock path failed")
	}
	sentinel := []byte("lock-sentinel")
	writeSurguiStateLockBytes(t, lockPathA, sentinel)
	beforeInfo, err := os.Stat(lockPathA)
	if err != nil {
		t.Fatal("stat seeded lock file failed")
	}

	first, err := AcquireStateStoreLock(storeA)
	if err != nil {
		t.Fatal("first acquisition failed")
	}

	second, err := AcquireStateStoreLock(storeA)
	if second != nil || !errors.Is(err, ErrStateStoreInUse) {
		t.Fatal("same-store second acquisition did not return ErrStateStoreInUse")
	}

	other, err := AcquireStateStoreLock(storeB)
	if err != nil {
		t.Fatal("independent store acquisition failed")
	}
	if err := other.Release(); err != nil {
		t.Fatal("independent store release failed")
	}

	held, err := AcquireStateStoreLock(storeA)
	if held != nil || !errors.Is(err, ErrStateStoreInUse) {
		t.Fatal("first lock was not preserved after independent release")
	}

	if err := first.Release(); err != nil {
		t.Fatal("first release failed")
	}
	if err := first.Release(); err != nil {
		t.Fatal("idempotent release failed")
	}
	afterInfo, err := os.Stat(lockPathA)
	if err != nil || !os.SameFile(beforeInfo, afterInfo) {
		t.Fatal("lock file was unlinked or replaced on release")
	}
	assertSurguiStateLockBytes(t, lockPathA, sentinel, "lock file content changed on release")

	successor, err := AcquireStateStoreLock(storeA)
	if err != nil {
		t.Fatal("successor acquisition failed")
	}
	if err := successor.Release(); err != nil {
		t.Fatal("successor release failed")
	}
	finalInfo, err := os.Stat(lockPathA)
	if err != nil || !os.SameFile(beforeInfo, finalInfo) {
		t.Fatal("lock file was unlinked or replaced by successor")
	}
	assertSurguiStateLockBytes(t, lockPathA, sentinel, "lock file content changed after successor")
}

func TestSurguiStateLockRestartRetryContentionThenAcquire(t *testing.T) {
	base := t.TempDir()
	storeDir := filepath.Join(base, "retry-state")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal("create retry state dir failed")
	}
	owner, err := AcquireStateStoreLock(storeDir)
	if err != nil {
		t.Fatal("owner lock acquisition failed")
	}
	if lock, err := acquireStateStoreLockWithRetry(storeDir, 0, time.Millisecond); lock != nil || !errors.Is(err, ErrStateStoreInUse) {
		if lock != nil {
			_ = lock.Release()
		}
		_ = owner.Release()
		t.Fatal("zero-timeout retry did not report contention before release")
	}
	type retryResult struct {
		lock *StateStoreLock
		err  error
	}
	resultCh := make(chan retryResult, 1)
	go func() {
		lock, err := acquireStateStoreLockWithRetry(storeDir, 2*time.Second, 10*time.Millisecond)
		resultCh <- retryResult{lock: lock, err: err}
	}()
	select {
	case result := <-resultCh:
		if result.lock != nil {
			_ = result.lock.Release()
		}
		t.Fatal("retry acquired lock before owner release")
	case <-time.After(150 * time.Millisecond):
	}
	if err := owner.Release(); err != nil {
		t.Fatal("owner lock release failed")
	}
	select {
	case result := <-resultCh:
		if result.err != nil || result.lock == nil {
			t.Fatal("retry did not acquire lock after owner release")
		}
		if err := result.lock.Release(); err != nil {
			t.Fatal("retry lock release failed")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("retry acquisition exceeded bound after release")
	}
}

func TestSurguiStateLockRestartRetryTimeout(t *testing.T) {
	base := t.TempDir()
	storeDir := filepath.Join(base, "retry-timeout-state")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal("create retry timeout state dir failed")
	}
	storePath := filepath.Join(storeDir, "master.gob")
	storeBytes := []byte("retry-timeout-store-bytes")
	writeSurguiStateLockBytes(t, storePath, storeBytes)
	owner, err := AcquireStateStoreLock(storeDir)
	if err != nil {
		t.Fatal("timeout owner lock acquisition failed")
	}
	start := time.Now()
	lock, err := acquireStateStoreLockWithRetry(storeDir, 120*time.Millisecond, 10*time.Millisecond)
	elapsed := time.Since(start)
	if lock != nil {
		_ = lock.Release()
		t.Fatal("retry acquired lock while owner held it")
	}
	if !errors.Is(err, ErrStateStoreInUse) {
		t.Fatal("retry timeout did not return ErrStateStoreInUse")
	}
	if elapsed > 2*time.Second {
		t.Fatal("retry timeout exceeded bound")
	}
	assertSurguiStateLockBytes(t, storePath, storeBytes, "store bytes changed during retry timeout")
	if err := owner.Release(); err != nil {
		t.Fatal("timeout owner lock release failed")
	}
}

func TestSurguiStateLockRestartRetryFailsClosedOnNonContention(t *testing.T) {
	base := t.TempDir()
	storeDir := filepath.Join(base, "retry-error-state")
	if err := os.MkdirAll(storeDir, 0o755); err != nil {
		t.Fatal("create retry error state dir failed")
	}
	lockPath, err := stateStoreLockPath(storeDir)
	if err != nil {
		t.Fatal("resolve retry error lock path failed")
	}
	if err := os.Mkdir(lockPath, 0o755); err != nil {
		t.Fatal("create ambiguous lock directory failed")
	}
	start := time.Now()
	lock, err := acquireStateStoreLockWithRetry(storeDir, 2*time.Second, 10*time.Millisecond)
	if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
		if lock != nil {
			_ = lock.Release()
		}
		t.Fatal("non-contention acquisition error did not fail closed")
	}
	if time.Since(start) > time.Second {
		t.Fatal("non-contention acquisition error was retried")
	}
}

func TestSurguiStateLockRestartRetryEnvFlag(t *testing.T) {
	t.Setenv(restartStateLockRetryEnv, "1")
	if !consumeRestartStateLockRetry() {
		t.Fatal("restart retry flag was not recognized")
	}
	if _, present := os.LookupEnv(restartStateLockRetryEnv); present {
		t.Fatal("restart retry flag was not consumed")
	}
	t.Setenv(restartStateLockRetryEnv, "invalid")
	if consumeRestartStateLockRetry() {
		t.Fatal("invalid restart retry flag was accepted")
	}
}

func TestSurguiStateLockCanonicalDirectoryAndAmbiguousFile(t *testing.T) {
	restoreSurguiStateLockSystemRoot(t)
	base := t.TempDir()

	realDir := filepath.Join(base, "real-state")
	if err := os.MkdirAll(realDir, 0o755); err != nil {
		t.Fatal("create real state dir failed")
	}
	linkDir := filepath.Join(base, "linked-state")
	createSurguiStateLockDirLink(t, realDir, linkDir)
	linked, err := AcquireStateStoreLock(linkDir)
	if err != nil {
		t.Fatal("symlinked canonical directory acquisition failed")
	}
	duplicate, err := AcquireStateStoreLock(realDir)
	if duplicate != nil || !errors.Is(err, ErrStateStoreInUse) {
		t.Fatal("canonical alias was not excluded")
	}
	if err := linked.Release(); err != nil {
		t.Fatal("canonical alias release failed")
	}

	dirState := filepath.Join(base, "state-dir-lock")
	if err := os.MkdirAll(dirState, 0o755); err != nil {
		t.Fatal("create directory-lock state failed")
	}
	dirLockPath, err := stateStoreLockPath(dirState)
	if err != nil {
		t.Fatal("resolve directory lock path failed")
	}
	if err := os.Mkdir(dirLockPath, 0o755); err != nil {
		t.Fatal("create ambiguous lock directory failed")
	}
	lock, err := AcquireStateStoreLock(dirState)
	if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
		t.Fatal("directory lock path did not fail closed")
	}
	if info, err := os.Stat(dirLockPath); err != nil || !info.IsDir() {
		t.Fatal("ambiguous lock directory was altered")
	}

	symState := filepath.Join(base, "state-symlink-lock")
	if err := os.MkdirAll(symState, 0o755); err != nil {
		t.Fatal("create symlink-lock state failed")
	}
	symLockPath, err := stateStoreLockPath(symState)
	if err != nil {
		t.Fatal("resolve symlink lock path failed")
	}
	targetPath := filepath.Join(base, "lock-target")
	targetData := []byte("target-data")
	writeSurguiStateLockBytes(t, targetPath, targetData)
	if err := os.Symlink(targetPath, symLockPath); err == nil {
		lock, err := AcquireStateStoreLock(symState)
		if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
			t.Fatal("symlink lock path did not fail closed")
		}
		assertSurguiStateLockBytes(t, targetPath, targetData, "symlink lock target changed")
		if info, err := os.Lstat(symLockPath); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatal("symlink lock path was replaced")
		}
	} else if runtime.GOOS == "windows" {
		targetDir := filepath.Join(base, "lock-target-dir")
		if err := os.MkdirAll(targetDir, 0o755); err != nil {
			t.Fatal("create reparse lock target dir failed")
		}
		createSurguiStateLockDirLink(t, targetDir, symLockPath)
		lock, err := AcquireStateStoreLock(symState)
		if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
			t.Fatal("reparse lock path did not fail closed")
		}
		if info, err := os.Stat(targetDir); err != nil || !info.IsDir() {
			t.Fatal("reparse lock target changed")
		}
		if _, err := os.Lstat(symLockPath); err != nil {
			t.Fatal("reparse lock path was altered")
		}
	} else {
		t.Fatal("could not create lock symlink")
	}

	sharedDir := filepath.Join(base, "shared-details")
	if err := os.MkdirAll(sharedDir, 0o755); err != nil {
		t.Fatal("create shared details dir failed")
	}
	sharedMarker := filepath.Join(sharedDir, "shared.gob")
	sharedData := []byte("shared-detail-bytes")
	writeSurguiStateLockBytes(t, sharedMarker, sharedData)
	detailsLinkState := filepath.Join(base, "state-details-link")
	if err := os.MkdirAll(detailsLinkState, 0o755); err != nil {
		t.Fatal("create details-link state failed")
	}
	detailsLink := filepath.Join(detailsLinkState, "details")
	createSurguiStateLockDirLink(t, sharedDir, detailsLink)
	lock, err = AcquireStateStoreLock(detailsLinkState)
	if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
		t.Fatal("symlinked details subdir did not fail closed")
	}
	assertSurguiStateLockBytes(t, sharedMarker, sharedData, "shared details target changed")
	if _, err := os.Lstat(detailsLink); err != nil {
		t.Fatal("details link was altered")
	}

	masterLinkState := filepath.Join(base, "state-master-link")
	if err := os.MkdirAll(masterLinkState, 0o755); err != nil {
		t.Fatal("create master-link state failed")
	}
	masterTarget := filepath.Join(base, "master-target.gob")
	masterData := []byte("master-target-bytes")
	writeSurguiStateLockBytes(t, masterTarget, masterData)
	masterLinkPath := filepath.Join(masterLinkState, "master.gob")
	if err := os.Symlink(masterTarget, masterLinkPath); err == nil {
		lock, err = AcquireStateStoreLock(masterLinkState)
		if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
			t.Fatal("symlinked master did not fail closed")
		}
		assertSurguiStateLockBytes(t, masterTarget, masterData, "master symlink target changed")
		if info, err := os.Lstat(masterLinkPath); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatal("master symlink was altered")
		}
	} else if runtime.GOOS == "windows" {
		if err := os.Link(masterTarget, masterLinkPath); err != nil {
			t.Fatal("could not create master link fallback")
		}
		lock, err = AcquireStateStoreLock(masterLinkState)
		if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
			t.Fatal("hardlinked master did not fail closed")
		}
		assertSurguiStateLockBytes(t, masterTarget, masterData, "master hardlink target changed")
	} else {
		t.Fatal("could not create master symlink")
	}

	lockHardlinkState := filepath.Join(base, "state-lock-hardlink")
	if err := os.MkdirAll(lockHardlinkState, 0o755); err != nil {
		t.Fatal("create lock-hardlink state failed")
	}
	lockHardlinkPath, err := stateStoreLockPath(lockHardlinkState)
	if err != nil {
		t.Fatal("resolve lock hardlink path failed")
	}
	lockHardlinkTarget := filepath.Join(base, "lock-hardlink-target")
	lockHardlinkData := []byte("hardlinked-lock-bytes")
	writeSurguiStateLockBytes(t, lockHardlinkTarget, lockHardlinkData)
	if err := os.Link(lockHardlinkTarget, lockHardlinkPath); err != nil {
		t.Fatal("create lock hardlink failed")
	}
	lock, err = AcquireStateStoreLock(lockHardlinkState)
	if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
		t.Fatal("hardlinked lock file did not fail closed")
	}
	lockTargetInfo, err := os.Stat(lockHardlinkTarget)
	if err != nil {
		t.Fatal("stat lock hardlink target failed")
	}
	lockLinkInfo, err := os.Stat(lockHardlinkPath)
	if err != nil || !os.SameFile(lockTargetInfo, lockLinkInfo) {
		t.Fatal("lock hardlink was altered")
	}
	assertSurguiStateLockBytes(t, lockHardlinkTarget, lockHardlinkData, "lock hardlink target changed")

	detailHardlinkState := filepath.Join(base, "state-detail-hardlink")
	detailDir := filepath.Join(detailHardlinkState, "details")
	if err := os.MkdirAll(detailDir, 0o755); err != nil {
		t.Fatal("create detail-hardlink state failed")
	}
	detailHardlinkTarget := filepath.Join(base, "detail-hardlink-target")
	detailHardlinkData := []byte("hardlinked-detail-bytes")
	writeSurguiStateLockBytes(t, detailHardlinkTarget, detailHardlinkData)
	detailHardlinkPath := filepath.Join(detailDir, "stale-state-lock-entry.gob")
	if err := os.Link(detailHardlinkTarget, detailHardlinkPath); err != nil {
		t.Fatal("create detail hardlink failed")
	}
	lock, err = AcquireStateStoreLock(detailHardlinkState)
	if lock != nil || !errors.Is(err, ErrStateStoreLockUnavailable) {
		t.Fatal("hardlinked detail file did not fail closed")
	}
	detailTargetInfo, err := os.Stat(detailHardlinkTarget)
	if err != nil {
		t.Fatal("stat detail hardlink target failed")
	}
	detailLinkInfo, err := os.Stat(detailHardlinkPath)
	if err != nil || !os.SameFile(detailTargetInfo, detailLinkInfo) {
		t.Fatal("detail hardlink was altered")
	}
	assertSurguiStateLockBytes(t, detailHardlinkTarget, detailHardlinkData, "detail hardlink target changed")
}

func TestSurguiStateLockRealProcessStartupSameStoreDistinctRuntime(t *testing.T) {
	restoreSurguiStateLockSystemRoot(t)
	root := newSurguiStateLockRoot(t)
	stateHome := root.path("state")
	configHome := root.path("config")
	lockPath, err := stateStoreLockPath(filepath.Join(stateHome, "surge"))
	if err != nil {
		t.Fatal("prepare canonical state dir failed")
	}
	stateDir := filepath.Dir(lockPath)
	lockSentinel := []byte("surgui-state-lock-sentinel")
	writeSurguiStateLockBytes(t, lockPath, lockSentinel)
	lockInfoBefore, err := os.Stat(lockPath)
	if err != nil {
		t.Fatal("stat seeded lock file failed")
	}

	rt1 := root.path("rt1")
	port1 := surguiStateLockFreePort(t)
	first := startSurguiStateLockDaemon(t, root, stateHome, configHome, rt1, port1)
	waitSurguiStateLockDaemonReady(t, first)

	seedEnv := surguiStateLockIsolatedEnv(t, root, stateHome, configHome, root.path("seed-runtime"),
		"SURGUI_TEST_ROLE=seed",
		"SURGUI_TEST_STATE_DIR="+stateDir,
	)
	runSurguiStateLockHelper(t, root, seedEnv, "SURGUI_STATE_LOCK_SEED_OK")

	masterPath := filepath.Join(stateDir, "master.gob")
	detailPath := filepath.Join(stateDir, "details", "stale-state-lock-entry.gob")
	partialPath := filepath.Join(stateDir, "stale.bin"+types.IncompleteSuffix)
	stateOrphanPath := filepath.Join(stateDir, ".tmp-state-lock-orphan")
	detailOrphanPath := filepath.Join(stateDir, "details", ".tmp-state-lock-detail-orphan")
	masterBefore, err := os.ReadFile(masterPath)
	if err != nil {
		t.Fatal("read seeded master failed")
	}
	detailBefore, err := os.ReadFile(detailPath)
	if err != nil {
		t.Fatal("read seeded detail failed")
	}
	partialBefore, err := os.ReadFile(partialPath)
	if err != nil {
		t.Fatal("read seeded partial failed")
	}
	stateOrphanBefore, err := os.ReadFile(stateOrphanPath)
	if err != nil {
		t.Fatal("read seeded state orphan failed")
	}
	detailOrphanBefore, err := os.ReadFile(detailOrphanPath)
	if err != nil {
		t.Fatal("read seeded detail orphan failed")
	}

	configDir := filepath.Join(configHome, "surge")
	if runtime.GOOS == "windows" {
		configDir = stateDir
	}
	if err := os.MkdirAll(configDir, 0o755); err != nil {
		t.Fatal("prepare config dir failed")
	}
	settingsPath := filepath.Join(configDir, "settings.toml")
	keymapPath := filepath.Join(configDir, "keymap.json")
	settingsSentinel := []byte("surgui-settings-sentinel\n")
	keymapSentinel := []byte("surgui-keymap-sentinel\n")
	writeSurguiStateLockBytes(t, settingsPath, settingsSentinel)
	writeSurguiStateLockBytes(t, keymapPath, keymapSentinel)
	assertStoreUnchanged := func() {
		t.Helper()
		assertSurguiStateLockBytes(t, masterPath, masterBefore, "seeded master changed after rejected contender")
		assertSurguiStateLockBytes(t, detailPath, detailBefore, "seeded detail changed after rejected contender")
		assertSurguiStateLockBytes(t, partialPath, partialBefore, "seeded partial bytes changed after rejected contender")
		assertSurguiStateLockBytes(t, stateOrphanPath, stateOrphanBefore, "seeded state cleanup marker changed after rejected contender")
		assertSurguiStateLockBytes(t, detailOrphanPath, detailOrphanBefore, "seeded detail cleanup marker changed after rejected contender")
		assertSurguiStateLockBytes(t, settingsPath, settingsSentinel, "seeded settings changed after rejected contender")
		assertSurguiStateLockBytes(t, keymapPath, keymapSentinel, "seeded keymap changed after rejected contender")
	}

	rt2 := root.path("rt2")
	port2 := surguiStateLockFreePort(t)
	conflictEnv := surguiStateLockIsolatedEnv(t, root, stateHome, configHome, rt2,
		"SURGUI_TEST_ROLE=conflict",
		"SURGUI_TEST_STATE_HOME="+stateHome,
		"SURGUI_TEST_CONFIG_HOME="+configHome,
		"SURGUI_TEST_RUNTIME_DIR="+rt2,
		fmt.Sprintf("SURGUI_TEST_PORT=%d", port2),
	)
	runSurguiStateLockHelper(t, root, conflictEnv, "SURGUI_STATE_LOCK_CONFLICT_OK")
	assertStoreUnchanged()

	managedConflictEnv := surguiStateLockIsolatedEnv(t, root, stateHome, configHome, rt2,
		"SURGUI_TEST_ROLE=conflict-managed",
		"SURGUI_TEST_STATE_HOME="+stateHome,
		"SURGUI_TEST_CONFIG_HOME="+configHome,
		"SURGUI_TEST_RUNTIME_DIR="+rt2,
		fmt.Sprintf("SURGUI_TEST_PORT=%d", port2),
	)
	runSurguiStateLockHelper(t, root, managedConflictEnv, "SURGUI_STATE_LOCK_CONFLICT_OK")
	assertStoreUnchanged()

	resetConflictEnv := surguiStateLockIsolatedEnv(t, root, stateHome, configHome, rt2,
		"SURGUI_TEST_ROLE=conflict-reset-settings",
		"SURGUI_TEST_STATE_HOME="+stateHome,
		"SURGUI_TEST_CONFIG_HOME="+configHome,
		"SURGUI_TEST_RUNTIME_DIR="+rt2,
		fmt.Sprintf("SURGUI_TEST_PORT=%d", port2),
	)
	runSurguiStateLockHelper(t, root, resetConflictEnv, "SURGUI_STATE_LOCK_CONFLICT_OK")
	assertStoreUnchanged()

	resetRemoteEnv := surguiStateLockIsolatedEnv(t, root, stateHome, configHome, rt2,
		"SURGUI_TEST_ROLE=reset-settings-remote",
		"SURGUI_TEST_STATE_HOME="+stateHome,
		"SURGUI_TEST_CONFIG_HOME="+configHome,
		"SURGUI_TEST_RUNTIME_DIR="+rt2,
		fmt.Sprintf("SURGUI_TEST_PORT=%d", port2),
	)
	runSurguiStateLockHelper(t, root, resetRemoteEnv, "SURGUI_STATE_LOCK_RESET_REMOTE_OK")
	assertStoreUnchanged()

	stateHome2 := root.path("state2")
	configHome2 := root.path("config2")
	rt3 := root.path("rt3")
	port3 := surguiStateLockFreePort(t)
	independent := startSurguiStateLockDaemon(t, root, stateHome2, configHome2, rt3, port3)
	waitSurguiStateLockDaemonReady(t, independent)
	if err := surguiStateLockIdentityCheck(first); err != nil {
		t.Fatal("first daemon became unhealthy after independent start")
	}
	stopSurguiStateLockDaemon(t, independent)

	stopSurguiStateLockDaemon(t, first)
	lockInfoAfterStop, err := os.Stat(lockPath)
	if err != nil || !os.SameFile(lockInfoBefore, lockInfoAfterStop) {
		t.Fatal("lock file was unlinked or replaced on orderly teardown")
	}
	assertSurguiStateLockBytes(t, lockPath, lockSentinel, "lock file content changed while held or on teardown")

	rt4 := root.path("rt4")
	port4 := surguiStateLockFreePort(t)
	successor := startSurguiStateLockDaemon(t, root, stateHome, configHome, rt4, port4)
	waitSurguiStateLockDaemonReady(t, successor)
	stopSurguiStateLockDaemon(t, successor)
	lockInfoAfterSuccessor, err := os.Stat(lockPath)
	if err != nil || !os.SameFile(lockInfoBefore, lockInfoAfterSuccessor) {
		t.Fatal("lock file was unlinked or replaced by successor")
	}
	assertSurguiStateLockBytes(t, lockPath, lockSentinel, "lock file content changed after successor")
}

func TestSurguiStateLockRealProcessHelper(t *testing.T) {
	role := os.Getenv("SURGUI_TEST_ROLE")
	if role == "" {
		return
	}
	if role == "seed" {
		stateDir := os.Getenv("SURGUI_TEST_STATE_DIR")
		if stateDir == "" {
			t.Fatal("seed helper missing state dir")
		}
		store.CloseDB()
		store.Configure(filepath.Join(stateDir, "surge.db"))
		entry := types.DownloadRecord{
			ID:         "stale-state-lock-entry",
			URL:        "http://example.invalid/stale.bin",
			Filename:   "stale.bin",
			DestPath:   filepath.Join(stateDir, "stale.bin"),
			Status:     "downloading",
			TotalSize:  16,
			CreatedAt:  time.Now().Unix(),
			Downloaded: 7,
		}
		if err := store.AddToMasterList(entry); err != nil {
			store.CloseDB()
			t.Fatal("seed stale store entry failed")
		}
		if err := store.SaveStateWithOptions(entry.URL, entry.DestPath, &entry, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			store.CloseDB()
			t.Fatal("seed stale detail state failed")
		}
		store.CloseDB()
		if err := os.WriteFile(entry.DestPath+types.IncompleteSuffix, []byte("partial-state-lock-bytes"), 0o600); err != nil {
			t.Fatal("seed partial bytes failed")
		}
		if err := os.WriteFile(filepath.Join(stateDir, "details", ".tmp-state-lock-detail-orphan"), []byte("detail-orphan"), 0o600); err != nil {
			t.Fatal("seed detail orphan failed")
		}
		if err := os.WriteFile(filepath.Join(stateDir, ".tmp-state-lock-orphan"), []byte("orphan"), 0o600); err != nil {
			t.Fatal("seed cleanup marker failed")
		}
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_SEED_OK")
		return
	}

	stateHome := os.Getenv("SURGUI_TEST_STATE_HOME")
	configHome := os.Getenv("SURGUI_TEST_CONFIG_HOME")
	runtimeBase := os.Getenv("SURGUI_TEST_RUNTIME_DIR")
	port := os.Getenv("SURGUI_TEST_PORT")
	if stateHome == "" || configHome == "" || runtimeBase == "" || port == "" {
		t.Fatal("helper environment incomplete")
	}
	t.Setenv("XDG_STATE_HOME", stateHome)
	t.Setenv("XDG_CONFIG_HOME", configHome)
	t.Setenv("XDG_RUNTIME_DIR", runtimeBase)
	t.Setenv("XDG_DATA_HOME", configHome)
	t.Setenv("APPDATA", stateHome)
	t.Setenv("LOCALAPPDATA", configHome)
	t.Setenv("HOME", configHome)
	t.Setenv("USERPROFILE", configHome)
	t.Setenv("SURGE_HOST", "")
	t.Setenv("SURGE_TOKEN", "")
	restoreSurguiStateLockSystemRoot(t)
	checkUserServiceRunning = func() bool { return false }

	var err error
	switch role {
	case "daemon":
		rootCmd.SetArgs([]string{"surgui-managed-server"})
		err = rootCmd.Execute()
		if err != nil {
			t.Fatal("daemon production startup failed")
		}
		time.Sleep(150 * time.Millisecond)
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_DAEMON_OK")
	case "conflict":
		rootCmd.SetArgs([]string{"server", "start", "--port", port, "--no-resume"})
		err = rootCmd.Execute()
		verifySurguiStateLockConflict(t, err, stateHome, configHome, runtimeBase)
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_CONFLICT_OK")
	case "conflict-managed":
		certPEM, keyPEM := makeSurguiTestCertPEM(t)
		t.Setenv("SURGUI_PORT", port)
		t.Setenv("SURGUI_TLS_CERT_PEM", certPEM)
		t.Setenv("SURGUI_TLS_KEY_PEM", keyPEM)
		t.Setenv("SURGUI_AUTH_TOKEN", surguiStateLockRandomToken(t))
		rootCmd.SetArgs([]string{"surgui-managed-server"})
		err = rootCmd.Execute()
		verifySurguiStateLockConflict(t, err, stateHome, configHome, runtimeBase)
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_CONFLICT_OK")
	case "conflict-reset-settings":
		rootCmd.SetArgs([]string{"--reset-settings", "--no-server"})
		err = rootCmd.Execute()
		verifySurguiStateLockConflict(t, err, stateHome, configHome, runtimeBase)
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_CONFLICT_OK")
	case "reset-settings-remote":
		rootCmd.SetArgs([]string{"--reset-settings", "--host", "127.0.0.1:1", "--no-server"})
		err = rootCmd.Execute()
		if err == nil {
			t.Fatal("remote reset settings unexpectedly succeeded")
		}
		if !errors.Is(err, ErrResetSettingsWithRemote) {
			t.Fatal("remote reset settings did not return explicit error")
		}
		if strings.Contains(err.Error(), stateHome) || strings.Contains(err.Error(), configHome) {
			t.Fatal("remote reset settings error leaked a path")
		}
		fmt.Fprintln(os.Stdout, "SURGUI_STATE_LOCK_RESET_REMOTE_OK")
	default:
		t.Fatal("unknown helper role")
	}
}

func verifySurguiStateLockConflict(t *testing.T, err error, leakedPaths ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("conflicting production startup unexpectedly succeeded")
	}
	if !errors.Is(err, ErrStateStoreInUse) {
		t.Fatal("conflicting startup did not return ErrStateStoreInUse")
	}
	for _, leaked := range leakedPaths {
		if leaked != "" && strings.Contains(err.Error(), leaked) {
			t.Fatal("conflicting startup error leaked a path")
		}
	}
}

type surguiStateLockDaemon struct {
	cmd        *exec.Cmd
	done       chan struct{}
	mu         sync.Mutex
	reaped     bool
	exitErr    error
	root       *surguiStateLockRoot
	port       int
	token      string
	wrongToken string
	client     *http.Client
	verified   bool
}

func startSurguiStateLockDaemon(t *testing.T, root *surguiStateLockRoot, stateHome, configHome, runtimeBase string, port int) *surguiStateLockDaemon {
	t.Helper()
	certPEM, keyPEM := makeSurguiTestCertPEM(t)
	token := surguiStateLockRandomToken(t)
	wrongToken := "wrong-" + surguiStateLockRandomToken(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestSurguiStateLockRealProcessHelper$", "-test.count=1")
	cmd.Env = surguiStateLockIsolatedEnv(t, root, stateHome, configHome, runtimeBase,
		"SURGUI_TEST_ROLE=daemon",
		"SURGUI_TEST_STATE_HOME="+stateHome,
		"SURGUI_TEST_CONFIG_HOME="+configHome,
		"SURGUI_TEST_RUNTIME_DIR="+runtimeBase,
		fmt.Sprintf("SURGUI_TEST_PORT=%d", port),
		fmt.Sprintf("SURGUI_PORT=%d", port),
		"SURGUI_TLS_CERT_PEM="+certPEM,
		"SURGUI_TLS_KEY_PEM="+keyPEM,
		"SURGUI_AUTH_TOKEN="+token,
	)
	if err := cmd.Start(); err != nil {
		t.Fatal("start daemon helper failed")
	}
	d := &surguiStateLockDaemon{
		cmd:        cmd,
		done:       make(chan struct{}),
		root:       root,
		port:       port,
		token:      token,
		wrongToken: wrongToken,
		client:     newSurguiStateLockPinnedClient(t, certPEM),
	}
	go func() {
		err := cmd.Wait()
		d.mu.Lock()
		d.reaped = true
		d.exitErr = err
		d.mu.Unlock()
		close(d.done)
	}()
	t.Cleanup(func() {
		err := d.forceStopBounded(5 * time.Second)
		d.client.CloseIdleConnections()
		if err != nil {
			d.root.markRetain()
			t.Errorf("daemon teardown failed; retained fixture root")
		}
	})
	return d
}

func newSurguiStateLockPinnedClient(t *testing.T, certPEM string) *http.Client {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM([]byte(certPEM)) {
		t.Fatal("parse test TLS cert failed")
	}
	return &http.Client{
		Timeout: 3 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				ServerName: "127.0.0.1",
				MinVersion: tls.VersionTLS12,
			},
		},
	}
}

func (d *surguiStateLockDaemon) request(method, path, token string) (int, error) {
	req, err := http.NewRequest(method, fmt.Sprintf("https://127.0.0.1:%d%s", d.port, path), nil)
	if err != nil {
		return 0, err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := d.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.CopyN(io.Discard, resp.Body, 4096)
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

func surguiStateLockIdentityCheck(d *surguiStateLockDaemon) error {
	if exited, _ := d.pollExit(); exited {
		return errors.New("daemon exited before identity handshake")
	}
	wrongStatus, err := d.request(http.MethodGet, "/list", d.wrongToken)
	if err != nil {
		return err
	}
	if wrongStatus != http.StatusUnauthorized {
		return errors.New("daemon did not reject wrong token")
	}
	if exited, _ := d.pollExit(); exited {
		return errors.New("daemon exited during identity handshake")
	}
	validStatus, err := d.request(http.MethodGet, "/list", d.token)
	if err != nil {
		return err
	}
	if validStatus != http.StatusOK {
		return errors.New("daemon did not accept valid token")
	}
	if exited, _ := d.pollExit(); exited {
		return errors.New("daemon exited after identity handshake")
	}
	return nil
}

func (d *surguiStateLockDaemon) pollExit() (bool, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.reaped, d.exitErr
}

func (d *surguiStateLockDaemon) waitExit(timeout time.Duration) (bool, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-d.done:
		d.mu.Lock()
		defer d.mu.Unlock()
		return true, d.exitErr
	case <-timer.C:
		return false, nil
	}
}

func (d *surguiStateLockDaemon) forceStopBounded(timeout time.Duration) error {
	if exited, _ := d.pollExit(); exited {
		return nil
	}
	if d.cmd.Process == nil {
		return errors.New("daemon process unavailable")
	}
	if err := d.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		if exited, _ := d.pollExit(); exited {
			return nil
		}
	}
	exited, _ := d.waitExit(timeout)
	if !exited {
		return errors.New("daemon force stop failed")
	}
	return nil
}

func waitSurguiStateLockDaemonReady(t *testing.T, d *surguiStateLockDaemon) {
	t.Helper()
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if exited, _ := d.pollExit(); exited {
			t.Fatal("daemon exited before ready")
		}
		if err := surguiStateLockIdentityCheck(d); err == nil {
			d.mu.Lock()
			d.verified = true
			d.mu.Unlock()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := d.forceStopBounded(5 * time.Second); err != nil {
		d.root.markRetain()
		t.Errorf("daemon teardown failed; retained fixture root")
	}
	t.Fatal("daemon did not become ready")
}

func stopSurguiStateLockDaemon(t *testing.T, d *surguiStateLockDaemon) {
	t.Helper()
	if exited, _ := d.pollExit(); exited {
		t.Fatal("daemon exited before shutdown")
	}
	d.mu.Lock()
	verified := d.verified
	d.mu.Unlock()
	if !verified {
		t.Fatal("refusing shutdown before daemon identity established")
	}
	if err := surguiStateLockIdentityCheck(d); err != nil {
		t.Fatal("refusing shutdown before daemon identity established")
	}
	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("https://127.0.0.1:%d/shutdown", d.port), nil)
	if err != nil {
		t.Fatal("build shutdown request failed")
	}
	req.Header.Set("Authorization", "Bearer "+d.token)
	resp, err := d.client.Do(req)
	if err != nil {
		t.Fatal("request daemon shutdown failed")
	}
	_, _ = io.CopyN(io.Discard, resp.Body, 4096)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		t.Fatal("daemon rejected shutdown request")
	}
	exited, waitErr := d.waitExit(20 * time.Second)
	if !exited {
		if err := d.forceStopBounded(5 * time.Second); err != nil {
			d.root.markRetain()
			t.Errorf("daemon teardown failed; retained fixture root")
		}
		t.Fatal("daemon did not exit within bound")
	}
	if waitErr != nil {
		t.Fatal("daemon exited with error")
	}
}

type surguiStateLockBoundedBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	limit int
}

func (b *surguiStateLockBoundedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	remaining := b.limit - b.buf.Len()
	if remaining > 0 {
		if len(p) < remaining {
			remaining = len(p)
		}
		_, _ = b.buf.Write(p[:remaining])
	}
	return len(p), nil
}

func (b *surguiStateLockBoundedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}

func runSurguiStateLockHelper(t *testing.T, root *surguiStateLockRoot, env []string, wantMarker string) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestSurguiStateLockRealProcessHelper$", "-test.count=1")
	cmd.Env = env
	out := &surguiStateLockBoundedBuffer{limit: 64 << 10}
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatal("state lock helper failed to start")
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	var runErr error
	select {
	case runErr = <-done:
	case <-timer.C:
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
		}
		forceTimer := time.NewTimer(5 * time.Second)
		defer forceTimer.Stop()
		select {
		case <-done:
			t.Fatal("state lock helper timed out")
		case <-forceTimer.C:
			root.markRetain()
			t.Fatal("state lock helper force stop failed; retained fixture root")
		}
	}
	if runErr != nil {
		t.Fatal("state lock helper failed")
	}
	if !bytes.Contains(out.Bytes(), []byte(wantMarker)) {
		t.Fatal("state lock helper missing expected marker")
	}
}

func surguiStateLockFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal("allocate loopback port failed")
	}
	port := ln.Addr().(*net.TCPAddr).Port
	if err := ln.Close(); err != nil {
		t.Fatal("release loopback port failed")
	}
	return port
}
