package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/scheduler"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

func waitSurguiCollisionNamingDone(t *testing.T, what string, done <-chan struct{}, timeout time.Duration) bool {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-done:
		return true
	case <-timer.C:
		t.Errorf("timed out waiting for %s", what)
		return false
	}
}

func runSurguiCollisionNamingBounded(t *testing.T, what string, fn func()) bool {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	return waitSurguiCollisionNamingDone(t, what, done, 10*time.Second)
}

func waitSurguiCollisionNamingWaitGroup(t *testing.T, what string, wg *sync.WaitGroup, timeout time.Duration) bool {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		wg.Wait()
	}()
	return waitSurguiCollisionNamingDone(t, what, done, timeout)
}

func closeSurguiCollisionNamingTestServer(t *testing.T, server *httptest.Server) {
	t.Helper()
	if server == nil {
		return
	}
	if !runSurguiCollisionNamingBounded(t, "test server close", server.Close) {
		server.CloseClientConnections()
	}
}

func shutdownSurguiCollisionNamingManager(t *testing.T, mgr *LifecycleManager) bool {
	t.Helper()
	if mgr == nil {
		return true
	}
	return runSurguiCollisionNamingBounded(t, "lifecycle manager shutdown", mgr.Shutdown)
}

func TestCollisionNamingBrowserSuffixPreservesExistingFile(t *testing.T) {
	const (
		baseName         = "report.pdf"
		existingContents = "existing bytes must stay in place"
		partialContents  = "partial download bytes must stay in place"
	)

	cases := []struct {
		name  string
		input string
		seed  []string
		want  string
	}{
		{
			name: "control no collision keeps original name",
			want: baseName,
		},
		{
			name: "actual destination collision gets browser style suffix",
			seed: []string{baseName},
			want: "report (1).pdf",
		},
		{
			name: "numbered collision advances to next browser suffix",
			seed: []string{baseName, "report (1).pdf"},
			want: "report (2).pdf",
		},
		{
			name: "incomplete working file reserves unsuffixed name",
			seed: []string{baseName + types.IncompleteSuffix},
			want: "report (1).pdf",
		},
		{
			name: "incomplete working file advances past numbered suffix",
			seed: []string{baseName + types.IncompleteSuffix, "report (1).pdf" + types.IncompleteSuffix},
			want: "report (2).pdf",
		},
		{
			name:  "already suffixed input avoids a doubled space",
			input: "report (1).pdf",
			seed:  []string{"report (1).pdf"},
			want:  "report (2).pdf",
		},
		{
			name:  "already suffixed input keeps unrelated internal spaces",
			input: "quarterly  report (1).pdf",
			seed:  []string{"quarterly  report (1).pdf"},
			want:  "quarterly  report (2).pdf",
		},
		{
			name:  "unsuffixed input keeps unrelated internal spaces",
			input: "quarterly report.pdf",
			seed:  []string{"quarterly report.pdf"},
			want:  "quarterly report (1).pdf",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for _, name := range tc.seed {
				contents := []byte(existingContents)
				if filepath.Ext(name) == types.IncompleteSuffix {
					contents = []byte(partialContents)
				}
				if err := os.WriteFile(filepath.Join(dir, name), contents, 0o600); err != nil {
					t.Fatalf("seed %s: %v", name, err)
				}
			}

			input := tc.input
			if input == "" {
				input = baseName
			}
			got := GetUniqueFilename(dir, input, nil)

			for _, name := range tc.seed {
				contents, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil {
					t.Fatalf("existing file %s disappeared or became unreadable: %v", name, err)
				}
				want := existingContents
				if filepath.Ext(name) == types.IncompleteSuffix {
					want = partialContents
				}
				if string(contents) != want {
					t.Fatalf("existing file %s changed: got %q, want %q", name, contents, want)
				}
			}

			if got != tc.want {
				t.Fatalf("GetUniqueFilename(%q) = %q, want %q; existing files must stay in place and collisions need a browser style \" (n)\" suffix", input, got, tc.want)
			}
		})
	}
}

// TestCollisionAskInferredFilenameWhenProbeFails covers the v0.13.1 probe
// failure fallback: when the request has no explicit filename, the resolved
// name still comes from the URL. A collision must report that exact
// destination and leave no working reservation or modified destination.
func TestCollisionAskInferredFilenameWhenProbeFails(t *testing.T) {
	const filename = "probe-failure-report.pdf"
	original := "existing destination must remain unchanged"

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, filename), []byte(original), 0o600); err != nil {
		t.Fatalf("seed destination: %v", err)
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "probe unavailable", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	url := server.URL + "/" + filename

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	_, _, err := mgr.enqueueNew(context.Background(), &DownloadRequest{
		URL:             url,
		Path:            dir,
		CollisionPolicy: "ask",
	}, "")

	var collision *DestinationCollisionError
	if !errors.As(err, &collision) {
		t.Fatalf("enqueueNew error = %v, want *DestinationCollisionError", err)
	}
	if collision.Directory != dir || collision.Filename != filename {
		t.Fatalf("collision destination = %q/%q, want %q/%q", collision.Directory, collision.Filename, dir, filename)
	}

	data, readErr := os.ReadFile(filepath.Join(dir, filename))
	if readErr != nil || string(data) != original {
		t.Fatalf("existing destination changed: %q %v", data, readErr)
	}
	entries, readDirErr := os.ReadDir(dir)
	if readDirErr != nil {
		t.Fatalf("enumerate destination: %v", readDirErr)
	}
	if len(entries) != 1 || entries[0].Name() != filename {
		t.Fatalf("collision enqueue left unexpected entries: %#v", entries)
	}
}

// TestCollisionAskLenientContentDispositionFilenameNoOverwrite exercises the
// v0.13.1 lenient Content-Disposition fallback through the real probe. A
// header the strict MIME parser rejects still resolves a server filename; when
// that destination already exists, collision_policy=ask must report that exact
// name and leave the existing file untouched. The second subtest covers the
// existing filename-inference fallback when the malformed header yields no
// usable name: the URL-derived name must collide without overwriting either.
func TestCollisionAskLenientContentDispositionFilenameNoOverwrite(t *testing.T) {
	const (
		lenientFilename = "quarterly report.pdf"
		inferredName    = "inferred report.bin"
		urlFilename     = "ignored-url-name.bin"
	)

	cases := []struct {
		name        string
		disposition string
		urlName     string
		want        string
	}{
		{
			name:        "lenient malformed disposition wins over url path",
			disposition: "attachment; filename=" + lenientFilename,
			urlName:     urlFilename,
			want:        lenientFilename,
		},
		{
			name:        "malformed disposition without filename falls back to url inference",
			disposition: `attachment; filename=; size=123`,
			urlName:     "inferred%20report.bin",
			want:        inferredName,
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			original := []byte("existing destination must remain byte-for-byte unchanged")
			dir := t.TempDir()
			target := filepath.Join(dir, tc.want)
			if err := os.WriteFile(target, original, 0o600); err != nil {
				t.Fatalf("seed existing destination: %v", err)
			}

			payload := []byte("origin bytes replaced!")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/octet-stream")
				w.Header().Set("Content-Disposition", tc.disposition)
				w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			}))
			t.Cleanup(server.Close)
			downloadURL := server.URL + "/" + tc.urlName

			mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
			_, _, err := mgr.enqueueNew(context.Background(), &DownloadRequest{
				URL:             downloadURL,
				Path:            dir,
				CollisionPolicy: "ask",
			}, "")

			var collision *DestinationCollisionError
			if !errors.As(err, &collision) {
				t.Fatalf("enqueueNew error = %v, want *DestinationCollisionError", err)
			}
			if collision.Directory != dir || collision.Filename != tc.want {
				t.Fatalf("collision destination = %q/%q, want %q/%q", collision.Directory, collision.Filename, dir, tc.want)
			}

			data, readErr := os.ReadFile(target)
			if readErr != nil || !bytes.Equal(data, original) {
				t.Fatalf("existing destination changed: %q %v", data, readErr)
			}
			entries, readDirErr := os.ReadDir(dir)
			if readDirErr != nil {
				t.Fatalf("enumerate destination: %v", readDirErr)
			}
			if len(entries) != 1 || entries[0].Name() != tc.want {
				t.Fatalf("collision enqueue left unexpected entries: %#v", entries)
			}
		})
	}
}

func TestCollisionNamingReplacePolicyPreservesOriginalAsBackup(t *testing.T) {
	const (
		oldContents      = "OLD target bytes must be preserved verbatim by replacement"
		newContents      = "NEW artifact bytes must become the finalized target"
		sentinelContents = "SENTINEL bytes from an unrelated preexisting file must not change"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	incomplete := target + types.IncompleteSuffix
	sentinel := filepath.Join(dir, "unrelated-sentinel.bin")

	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(incomplete, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	if err := os.WriteFile(sentinel, []byte(sentinelContents), 0o600); err != nil {
		t.Fatalf("seed unrelated sentinel: %v", err)
	}

	if err := finalizeArtifactReplace(target); err != nil {
		t.Fatalf("finalizeArtifactReplace must publish the completed artifact over an existing destination: %v", err)
	}

	finalized, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("read finalized target: %v", err)
	}
	if string(finalized) != newContents {
		t.Fatalf("finalized target bytes = %q, want %q", finalized, newContents)
	}

	preservedSentinel, err := os.ReadFile(sentinel)
	if err != nil {
		t.Fatalf("read unrelated sentinel: %v", err)
	}
	if string(preservedSentinel) != sentinelContents {
		t.Fatalf("unrelated sentinel overwritten: got %q, want %q", preservedSentinel, sentinelContents)
	}

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate temp directory: %v", err)
	}
	backups := make([]string, 0, 1)
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		candidate := filepath.Join(dir, entry.Name())
		if candidate == target || candidate == sentinel {
			continue
		}
		contents, err := os.ReadFile(candidate)
		if err != nil {
			t.Fatalf("read candidate %s: %v", entry.Name(), err)
		}
		if string(contents) == oldContents {
			backups = append(backups, entry.Name())
		}
	}
	if len(backups) != 1 {
		t.Fatalf("want exactly one distinct backup file containing the original target bytes in %s, found %d: %v", dir, len(backups), backups)
	}
}

func TestCollisionReplacePolicyRejectedWithoutMutation(t *testing.T) {
	const (
		oldContents = "OLD target bytes must stay untouched when replace is rejected"
		newContents = "NEW working bytes must stay untouched when replace is rejected"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	directorySnapshot := snapshotRegularFiles(t, dir)

	err := finalizeArtifact(target, types.ArtifactPolicy{OnExists: "replace"})
	if err == nil {
		t.Fatal("persisted OnExists=replace must be rejected by finalizeArtifact")
	}
	for _, leaked := range []string{dir, target, working} {
		if strings.Contains(err.Error(), leaked) {
			t.Fatalf("rejection error leaked filesystem path %q: %v", leaked, err)
		}
	}

	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("existing target changed: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != newContents {
		t.Fatalf("working file changed: %q %v", data, readErr)
	}

	assertRegularFilesUnchanged(t, dir, directorySnapshot)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceSkipsPreexistingBackupNames(t *testing.T) {
	const (
		oldContents = "OLD target bytes must move to a fresh numbered backup"
		newContents = "NEW artifact bytes must become the finalized target"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}

	preserved := make(map[string]string)
	for attempt := 1; attempt <= 3; attempt++ {
		name := artifactBackupPath(target, attempt)
		contents := fmt.Sprintf("preexisting backup %d must not change", attempt)
		if err := os.WriteFile(name, []byte(contents), 0o600); err != nil {
			t.Fatalf("seed preexisting backup %s: %v", name, err)
		}
		preserved[name] = contents
	}

	if err := finalizeArtifactReplace(target); err != nil {
		t.Fatalf("replace must skip occupied backup names without overwriting them: %v", err)
	}

	for name, want := range preserved {
		got, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("preexisting backup %s disappeared: %v", name, err)
		}
		if string(got) != want {
			t.Fatalf("preexisting backup %s changed: got %q, want %q", name, got, want)
		}
	}

	finalized, err := os.ReadFile(target)
	if err != nil || string(finalized) != newContents {
		t.Fatalf("finalized target bytes = %q (%v), want %q", finalized, err, newContents)
	}

	expectedBackup := filepath.Base(artifactBackupPath(target, 4))
	if data, err := os.ReadFile(filepath.Join(dir, expectedBackup)); err != nil || string(data) != oldContents {
		t.Fatalf("expected original bytes in %s, got %q (%v)", expectedBackup, data, err)
	}
}

func TestCollisionReplaceRejectsNonRegularFiles(t *testing.T) {
	t.Run("destination directory", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.Mkdir(target, 0o700); err != nil {
			t.Fatalf("seed destination directory: %v", err)
		}
		if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
			t.Fatalf("seed working artifact: %v", err)
		}
		if err := finalizeArtifactReplace(target); err == nil {
			t.Fatal("directory destination must be rejected")
		}
		if info, err := os.Lstat(target); err != nil || !info.IsDir() {
			t.Fatalf("destination directory changed: %v %v", info, err)
		}
		if data, err := os.ReadFile(working); err != nil || string(data) != "working bytes" {
			t.Fatalf("working bytes changed: %q %v", data, err)
		}
	})

	t.Run("working directory", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(target, []byte("old bytes"), 0o600); err != nil {
			t.Fatalf("seed existing target: %v", err)
		}
		if err := os.Mkdir(working, 0o700); err != nil {
			t.Fatalf("seed working directory: %v", err)
		}
		if err := finalizeArtifactReplace(target); err == nil {
			t.Fatal("directory working artifact must be rejected")
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != "old bytes" {
			t.Fatalf("target bytes changed: %q %v", data, err)
		}
		if info, err := os.Lstat(working); err != nil || !info.IsDir() {
			t.Fatalf("working directory changed: %v %v", info, err)
		}
	})

	t.Run("destination symlink", func(t *testing.T) {
		dir := t.TempDir()
		realTarget := filepath.Join(dir, "real-target.bin")
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(realTarget, []byte("real target bytes"), 0o600); err != nil {
			t.Fatalf("seed real target: %v", err)
		}
		if err := os.Symlink(realTarget, target); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
			t.Fatalf("seed working artifact: %v", err)
		}
		if err := finalizeArtifactReplace(target); err == nil {
			t.Fatal("symlink destination must be rejected")
		}
		if info, err := os.Lstat(target); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("destination symlink changed: %v %v", info, err)
		}
		if data, err := os.ReadFile(realTarget); err != nil || string(data) != "real target bytes" {
			t.Fatalf("real target changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || string(data) != "working bytes" {
			t.Fatalf("working bytes changed: %q %v", data, err)
		}
	})

	t.Run("working symlink", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		realWorking := filepath.Join(dir, "real-working.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(target, []byte("old bytes"), 0o600); err != nil {
			t.Fatalf("seed existing target: %v", err)
		}
		if err := os.WriteFile(realWorking, []byte("linked working bytes"), 0o600); err != nil {
			t.Fatalf("seed real working file: %v", err)
		}
		if err := os.Symlink(realWorking, working); err != nil {
			t.Skipf("symlink unsupported: %v", err)
		}
		if err := finalizeArtifactReplace(target); err == nil {
			t.Fatal("symlink working artifact must be rejected")
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != "old bytes" {
			t.Fatalf("target bytes changed: %q %v", data, err)
		}
		if info, err := os.Lstat(working); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("working symlink changed: %v %v", info, err)
		}
		if data, err := os.ReadFile(realWorking); err != nil || string(data) != "linked working bytes" {
			t.Fatalf("real working file changed: %q %v", data, err)
		}
	})
}

func TestCollisionReplaceRetainsBackupAndWorkingOnPublishFailure(t *testing.T) {
	const (
		oldContents = "OLD target bytes"
		newContents = "NEW artifact bytes"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}

	previous := renameArtifactNoReplace
	calls := 0
	renameArtifactNoReplace = func(from, to string) error {
		calls++
		if calls == 1 {
			return previous(from, to)
		}
		return errors.New("simulated publish failure")
	}
	defer func() { renameArtifactNoReplace = previous }()

	if err := finalizeArtifactReplace(target); err == nil {
		t.Fatal("simulated publish failure must be reported")
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("failed publish must not restore or create the destination: %v", err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("working bytes must be retained: %q %v", data, err)
	}
	backup := artifactBackupPath(target, 1)
	if data, err := os.ReadFile(backup); err != nil || string(data) != oldContents {
		t.Fatalf("backup bytes must be retained at %s: %q %v", backup, data, err)
	}
}

func TestCollisionReplaceDoesNotClobberRacingDestination(t *testing.T) {
	const (
		oldContents     = "OLD target bytes"
		newContents     = "NEW artifact bytes"
		intruderContent = "racing actor bytes must survive"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}

	previous := renameArtifactNoReplace
	calls := 0
	renameArtifactNoReplace = func(from, to string) error {
		calls++
		if calls == 1 {
			return previous(from, to)
		}
		if err := os.WriteFile(target, []byte(intruderContent), 0o600); err != nil {
			return err
		}
		return previous(from, to)
	}
	defer func() { renameArtifactNoReplace = previous }()

	if err := finalizeArtifactReplace(target); err == nil {
		t.Fatal("a destination created during publish must not be overwritten")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != intruderContent {
		t.Fatalf("racing destination overwritten: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("working bytes must be retained: %q %v", data, err)
	}
	backup := artifactBackupPath(target, 1)
	if data, err := os.ReadFile(backup); err != nil || string(data) != oldContents {
		t.Fatalf("backup bytes must be retained at %s: %q %v", backup, data, err)
	}
}

func TestCollisionReplaceFailsClosedWhenNoReplaceUnsupported(t *testing.T) {
	const (
		oldContents = "OLD target bytes"
		newContents = "NEW artifact bytes"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	directorySnapshot := snapshotRegularFiles(t, dir)

	previous := renameArtifactNoReplace
	renameArtifactNoReplace = func(string, string) error { return errors.ErrUnsupported }
	defer func() { renameArtifactNoReplace = previous }()

	if err := finalizeArtifactReplace(target); err == nil {
		t.Fatal("unsupported no-replace primitive must fail closed")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != oldContents {
		t.Fatalf("target bytes changed: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("working bytes changed: %q %v", data, err)
	}
	assertRegularFilesUnchanged(t, dir, directorySnapshot)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceFailsClosedWhenDestinationChangedBeforeBackupMove(t *testing.T) {
	const (
		oldContents     = "OLD target bytes"
		changedContents = "changed elsewhere before the backup move"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	expected, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	if err := os.WriteFile(target, []byte(changedContents), 0o600); err != nil {
		t.Fatalf("change target after snapshot: %v", err)
	}
	backupSnapshot := snapshotReplacementBackups(t, dir)

	if _, err := moveArtifactToUniqueBackup(target, expected); err == nil {
		t.Fatal("changed destination must fail the pre-move recheck")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != changedContents {
		t.Fatalf("changed target bytes must be retained: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func countReplacementBackups(t *testing.T, dir string) int {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate replacement directory: %v", err)
	}
	count := 0
	for _, entry := range entries {
		if !entry.IsDir() && strings.Contains(entry.Name(), artifactBackupSuffix) {
			count++
		}
	}
	return count
}

type replacementBackupSnapshot map[string]string

// snapshotReplacementBackups records every backup-like sibling in dir, whether
// it uses the legacy numbered form or the deterministic hashed form. Comparing
// whole snapshots keeps intentionally seeded backups intact while still catching
// any unexpected new candidate of either spelling.
func snapshotReplacementBackups(t *testing.T, dir string) replacementBackupSnapshot {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate replacement backups in %s: %v", dir, err)
	}
	backups := make(replacementBackupSnapshot)
	for _, entry := range entries {
		if entry.IsDir() || !strings.Contains(entry.Name(), artifactBackupSuffix) {
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("read backup candidate %s: %v", entry.Name(), err)
		}
		backups[entry.Name()] = string(contents)
	}
	return backups
}

func seedReplacementBackupFixtures(t *testing.T, dir, target string) replacementBackupSnapshot {
	t.Helper()
	writeFixture := func(name, contents string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0o600); err != nil {
			t.Fatalf("seed backup fixture %s: %v", name, err)
		}
	}
	writeFixture(filepath.Base(target)+artifactBackupSuffix+"1", "preexisting numbered backup must stay byte-identical")
	writeFixture(filepath.Base(target)+artifactBackupSuffix+strings.Repeat("f", 64), "preexisting hashed backup must stay byte-identical")
	return snapshotReplacementBackups(t, dir)
}

func assertReplacementBackupsUnchanged(t *testing.T, dir string, want replacementBackupSnapshot) {
	t.Helper()
	got := snapshotReplacementBackups(t, dir)
	if len(got) != len(want) {
		t.Fatalf("backup candidates changed in %s: got %v, want %v", dir, got, want)
	}
	for name, wantContents := range want {
		gotContents, ok := got[name]
		if !ok {
			t.Fatalf("preexisting backup candidate %s disappeared", name)
		}
		if gotContents != wantContents {
			t.Fatalf("preexisting backup candidate %s changed: got %q, want %q", name, gotContents, wantContents)
		}
	}
}

func snapshotRegularFiles(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate directory %s: %v", dir, err)
	}
	snapshot := make(map[string]string, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			snapshot[entry.Name()] = "<directory>"
			continue
		}
		contents, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("read directory entry %s: %v", entry.Name(), err)
		}
		snapshot[entry.Name()] = string(contents)
	}
	return snapshot
}

func assertRegularFilesUnchanged(t *testing.T, dir string, want map[string]string) {
	t.Helper()
	got := snapshotRegularFiles(t, dir)
	if len(got) != len(want) {
		t.Fatalf("directory entries changed in %s: got %v, want %v", dir, got, want)
	}
	for name, wantContents := range want {
		gotContents, ok := got[name]
		if !ok {
			t.Fatalf("preexisting entry %s disappeared", name)
		}
		if gotContents != wantContents {
			t.Fatalf("preexisting entry %s changed: got %q, want %q", name, gotContents, wantContents)
		}
	}
}

func findReplacementRecoveryManifest(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate recovery directory: %v", err)
	}
	matches := make([]string, 0, 1)
	for _, entry := range entries {
		if !entry.IsDir() && strings.HasPrefix(entry.Name(), replacementRecoverySuffix) {
			matches = append(matches, filepath.Join(dir, entry.Name()))
		}
	}
	if len(matches) != 1 {
		t.Fatalf("want exactly one recovery manifest in %s, found %d: %v", dir, len(matches), matches)
	}
	return matches[0]
}

func resetReplacementAuthorizationsForTest() {
	replacementAuthorizations.Lock()
	replacementAuthorizations.byID = make(map[string]*ReplacementAuthorization)
	replacementAuthorizations.byMarker = make(map[string]*ReplacementAuthorization)
	replacementAuthorizations.Unlock()
}

func TestCollisionReplaceReplayWithoutAuthorizationFailsClosed(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	oldContents := []byte("persisted old target must survive a restart replay")
	newContents := []byte("completed working bytes must survive a restart replay")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, newContents, 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	directorySnapshot := snapshotRegularFiles(t, dir)

	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: "persisted-restart-marker"}
	record := &types.DownloadRecord{ID: "restart-job", DestPath: target, Artifact: policy}
	if err := finalizeReplacementArtifact("restart-job", target, policy, record, nil); err == nil {
		t.Fatal("replay of a persisted replacement marker without live authorization must fail closed")
	}

	if data, err := os.ReadFile(target); err != nil || string(data) != string(oldContents) {
		t.Fatalf("target changed after unauthorized replay: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != string(newContents) {
		t.Fatalf("working file changed after unauthorized replay: %q %v", data, err)
	}
	assertRegularFilesUnchanged(t, dir, directorySnapshot)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceIntegrityFailureBeforeBackup(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	sentinel := filepath.Join(dir, "preexisting-sentinel.bin")
	oldContents := []byte("old target bytes")
	newContents := []byte("new working bytes")
	sentinelContents := []byte("preexisting sentinel bytes must stay untouched")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, newContents, 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	if err := os.WriteFile(sentinel, sentinelContents, 0o600); err != nil {
		t.Fatalf("seed preexisting sentinel: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	directorySnapshot := snapshotRegularFiles(t, dir)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("integrity-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}

	policy := types.ArtifactPolicy{
		OnExists:       "replace",
		ReplacementID:  auth.markerID(),
		ExpectedSHA256: strings.Repeat("a", 64),
		SHA256:         strings.Repeat("b", 64),
		Verification:   "verified",
	}
	record := &types.DownloadRecord{ID: "integrity-job", DestPath: target, Artifact: policy}
	err = finalizeReplacementArtifact("integrity-job", target, policy, record, nil)
	if !errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatalf("integrity failure = %v, want errors.Is(err, types.ErrIntegrityMismatch)", err)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != string(oldContents) {
		t.Fatalf("target changed before digest rejection: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != string(newContents) {
		t.Fatalf("working file changed before digest rejection: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(sentinel); readErr != nil || string(data) != string(sentinelContents) {
		t.Fatalf("preexisting sentinel changed before digest rejection: %q %v", data, readErr)
	}
	assertRegularFilesUnchanged(t, dir, directorySnapshot)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceAuthorizedRejectsSymlinkTarget(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	realTarget := filepath.Join(dir, "real-target.bin")
	oldContents := []byte("real linked target bytes")
	newContents := []byte("new working bytes")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, newContents, 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("symlink-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}

	if err := os.Remove(target); err != nil {
		t.Fatalf("remove target before symlink swap: %v", err)
	}
	if err := os.WriteFile(realTarget, oldContents, 0o600); err != nil {
		t.Fatalf("seed symlink target: %v", err)
	}
	if err := os.Symlink(realTarget, target); err != nil {
		t.Skipf("symlink unavailable on this host: %v", err)
	}

	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: "symlink-job", DestPath: target, Artifact: policy}
	if err := finalizeReplacementArtifact("symlink-job", target, policy, record, nil); err == nil {
		t.Fatal("authorized replacement must reject a target that became a symlink")
	}
	if info, err := os.Lstat(target); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlink target changed: %v %v", info, err)
	}
	if data, err := os.ReadFile(realTarget); err != nil || string(data) != string(oldContents) {
		t.Fatalf("real target changed: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != string(newContents) {
		t.Fatalf("working file changed: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceDuplicateCompletionClaimsAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	oldContents := []byte("old target bytes")
	newContents := []byte("new working bytes")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, newContents, 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("duplicate-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: "duplicate-job", DestPath: target, Artifact: policy}

	if err := finalizeReplacementArtifact("duplicate-job", target, policy, record, nil); err != nil {
		t.Fatalf("first authorized completion failed: %v", err)
	}
	if err := finalizeReplacementArtifact("duplicate-job", target, policy, record, nil); err == nil {
		t.Fatal("duplicate completion must not claim the one-use authorization twice")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != string(newContents) {
		t.Fatalf("target bytes = %q (%v), want %q", data, err, newContents)
	}
	backup := replacementBackupPath(target, "duplicate-job", auth.markerID())
	if data, err := os.ReadFile(backup); err != nil || string(data) != string(oldContents) {
		t.Fatalf("backup bytes = %q (%v), want %q", data, err, oldContents)
	}
	if got := countReplacementBackups(t, dir); got != 1 {
		t.Fatalf("duplicate completion created %d backup files, want exactly 1", got)
	}
}

func TestCollisionReplaceResumeRequiresLiveAuthorization(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}

	if replacementResumeAllowed("resume-job", policy) {
		t.Fatal("resume without a bound authorization must fail closed")
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("resume-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	if !replacementResumeAllowed("resume-job", policy) {
		t.Fatal("same-process resume with an intact authorization should be allowed")
	}
	if _, ok := claimReplacementAuthorization("resume-job", policy, target); !ok {
		t.Fatal("authorization should be claimable for the exact job and destination")
	}
	if replacementResumeAllowed("resume-job", policy) {
		t.Fatal("resume after the authorization was claimed must fail closed")
	}
}

func TestCollisionReplaceConcurrentBindClaimsOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}

	const attempts = 16
	var successes atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(attempts)
	for i := 0; i < attempts; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			if err := auth.bind(fmt.Sprintf("concurrent-bind-%d", i)); err == nil {
				successes.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if got := successes.Load(); got != 1 {
		t.Fatalf("concurrent bind successes = %d, want exactly 1", got)
	}
}

func TestCollisionReplaceCancelRevokesAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("cancel-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/cancel.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:       "cancel-job",
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	if err := mgr.Cancel("cancel-job"); err != nil {
		t.Fatalf("cancel: %v", err)
	}
	if replacementResumeAllowed("cancel-job", policy) {
		t.Fatal("successful cancellation must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization("cancel-job", policy, target); ok {
		t.Fatal("cancelled authorization must not be claimable")
	}
	if err := mgr.Cancel("cancel-job"); err != nil {
		t.Fatalf("repeated cancel must stay idempotent: %v", err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceCancellationCannotReturnBeforePublication(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "cancel-publication-race-job"
		oldContents = "OLD target bytes must survive cancellation before publication"
		newContents = "NEW completed bytes must not publish after Cancel returned"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/cancel-publication-race.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)

	entered := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() {
		releaseOnce.Do(func() { close(release) })
	}
	t.Cleanup(releaseGate)

	previousRename := renameArtifactNoReplace
	var gateOnce sync.Once
	renameArtifactNoReplace = func(from, to string) error {
		if from == target && strings.HasPrefix(to, target+artifactBackupSuffix) {
			gateOnce.Do(func() { close(entered) })
			<-release
		}
		return previousRename(from, to)
	}
	t.Cleanup(func() { renameArtifactNoReplace = previousRename })

	events := make(chan types.DownloadEvent, 1)
	workerDone := make(chan struct{})
	go func() {
		mgr.StartEventWorker(events)
		close(workerDone)
	}()
	events <- types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Total:      int64(len(newContents)),
		Elapsed:    time.Millisecond,
	}
	close(events)
	t.Cleanup(func() {
		releaseGate()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
		}
	})

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("finalization never reached the gated backup move after claiming authorization")
	}

	cancelStart := make(chan struct{})
	cancelResult := make(chan error, 1)
	go func() {
		<-cancelStart
		cancelResult <- mgr.Cancel(id)
	}()
	close(cancelStart)

	var (
		cancelErr                   error
		cancelReturnedBeforeRelease bool
	)
	select {
	case cancelErr = <-cancelResult:
		cancelReturnedBeforeRelease = true
	case <-time.After(5 * time.Second):
		// A blocking Cancel is the permitted alternative; release the gate to
		// let finalization finish so the blocked Cancel can report its outcome.
	}

	releaseGate()

	if !cancelReturnedBeforeRelease {
		select {
		case cancelErr = <-cancelResult:
		case <-time.After(5 * time.Second):
			t.Fatal("Cancel neither returned before the publication gate nor completed after finalization finished")
		}
	}

	select {
	case <-workerDone:
	case <-time.After(5 * time.Second):
		t.Fatal("finalization did not finish after the publication gate was released")
	}

	targetData, targetErr := os.ReadFile(target)
	workingData, workingErr := os.ReadFile(working)
	backupPath := replacementBackupPath(target, id, auth.markerID())
	backupData, backupErr := os.ReadFile(backupPath)

	targetExists := targetErr == nil
	workingExists := workingErr == nil
	backupExists := backupErr == nil
	if targetErr != nil && !os.IsNotExist(targetErr) {
		t.Fatalf("read final target: %v", targetErr)
	}
	if workingErr != nil && !os.IsNotExist(workingErr) {
		t.Fatalf("read working artifact: %v", workingErr)
	}
	if backupErr != nil && !os.IsNotExist(backupErr) {
		t.Fatalf("read replacement backup: %v", backupErr)
	}

	published := targetExists && string(targetData) == newContents
	if cancelReturnedBeforeRelease && cancelErr == nil && published {
		t.Fatalf("Cancel returned successfully before the gated publication was released, but finalization still published new bytes to %s", target)
	}

	if published {
		if !backupExists || string(backupData) != oldContents {
			t.Fatalf("published replacement must preserve the original bytes in %s, got %q (exists=%v)", backupPath, backupData, backupExists)
		}
		if workingExists {
			t.Fatalf("published replacement must consume the working file, but %s still exists with %q", working, workingData)
		}
		return
	}

	if targetExists && string(targetData) != oldContents {
		t.Fatalf("unpublished final target changed: got %q, want %q", targetData, oldContents)
	}
	if backupExists && string(backupData) != oldContents {
		t.Fatalf("unpublished backup changed: got %q, want %q", backupData, oldContents)
	}
	if !targetExists && !backupExists {
		t.Fatalf("cancelled finalization lost the original bytes: neither %s nor %s contains %q", target, backupPath, oldContents)
	}
	if !workingExists || string(workingData) != newContents {
		t.Fatalf("cancelled finalization must retain the completed working bytes in %s, got %q (exists=%v)", working, workingData, workingExists)
	}
}

func TestCollisionReplaceCancelDuringPublicationPersistenceWindow(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "replacement-cancel-publication-persistence"
		oldContents = "OLD target bytes must survive"
		newContents = "NEW published bytes must survive cancellation"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-cancel-publication-persistence.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	bus := NewEventBus()
	core, _ := bus.SubscribeLifecycle()
	observer, unsubscribe := bus.Subscribe()
	mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())

	published := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	var publishedOnce sync.Once
	afterReplacementPublicationHook = func() {
		publishedOnce.Do(func() { close(published) })
		<-release
	}

	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		releaseGate()
		afterReplacementPublicationHook = nil
		unsubscribe()
		bus.Shutdown()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
		}
		mgr.Shutdown()
	})

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Total:      int64(len(newContents)),
		Elapsed:    time.Millisecond,
	}); err != nil {
		t.Fatalf("queue replacement completion: %v", err)
	}

	select {
	case <-published:
	case <-time.After(5 * time.Second):
		t.Fatal("finalization never reached the post-publication persistence window")
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()

	// With the gate held through persistence, Cancel must wait instead of
	// returning against the still-"downloading" row.
	deadline := time.Now().Add(5 * time.Second)
	users := 0
	for time.Now().Before(deadline) {
		users = collisionReplacementPublicationUsers(id)
		if users >= 2 {
			break
		}
		select {
		case cancelErr := <-cancelDone:
			t.Fatalf("Cancel returned before the terminal record was persisted: %v", cancelErr)
		default:
		}
		time.Sleep(time.Millisecond)
	}
	if users < 2 {
		t.Fatalf("Cancel never waited on the replacement publication gate (users=%d)", users)
	}

	releaseGate()

	var cancelErr error
	select {
	case cancelErr = <-cancelDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not finish after the persistence window was released")
	}
	if cancelErr != nil {
		t.Fatalf("Cancel returned an error: %v", cancelErr)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && collisionDownloadStatus(id) != "<deleted>" {
		time.Sleep(time.Millisecond)
	}
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("removal did not delete the cancelled replacement record, status=%s", got)
	}

	var removedEvent *types.DownloadEvent
	deadline = time.Now().Add(5 * time.Second)
waitRemoval:
	for time.Now().Before(deadline) {
		select {
		case event, ok := <-observer:
			if !ok {
				break waitRemoval
			}
			if event.Type == types.EventRemoved {
				copied := event
				removedEvent = &copied
				break waitRemoval
			}
		case <-time.After(10 * time.Millisecond):
		}
	}
	if removedEvent == nil {
		t.Fatal("removal event was not observed")
	}
	if !removedEvent.Completed {
		t.Fatal("removal used stale metadata: published replacement must be reported completed")
	}

	targetData, targetErr := os.ReadFile(target)
	if targetErr != nil || string(targetData) != newContents {
		t.Fatalf("published artifact was deleted or changed: %q %v", targetData, targetErr)
	}
	backup := replacementBackupPath(target, id, auth.markerID())
	backupData, backupErr := os.ReadFile(backup)
	if backupErr != nil || string(backupData) != oldContents {
		t.Fatalf("replacement backup was lost: %q %v", backupData, backupErr)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("published replacement must consume the working file: %v", err)
	}
}

func TestCollisionReplaceCancelBeforeCompletionDoesNotResurrectRecord(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "replacement-cancel-before-completion"
		oldContents = "OLD target bytes must survive cancellation"
		newContents = "NEW completed bytes must not publish after cancellation"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-cancel-before-completion.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("cancel before completion: %v", err)
	}
	if !replacementPublicationWasCanceled(id) {
		t.Fatal("Cancel did not record the cancellation decision")
	}

	completion := types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Total:      int64(len(newContents)),
		Elapsed:    time.Millisecond,
	}
	dispatchLifecycleEvent(t, completion)
	if got := collisionDownloadStatus(id); got != "downloading" {
		t.Fatalf("cancelled completion persisted terminal state before removal, status=%s", got)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != oldContents {
		t.Fatalf("target changed after cancellation: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("working artifact changed before removal: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
	})
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("removal did not delete the cancelled record, status=%s", got)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("removal did not clean the cancelled working file: %v", err)
	}

	// A duplicate completion queued after removal must not resurrect the row or
	// publish the retained working bytes.
	dispatchLifecycleEvent(t, completion)
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("late completion resurrected the cancelled record, status=%s", got)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != oldContents {
		t.Fatalf("target changed after late completion: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRemovalEventRevokesAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("removed-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}

	dispatchLifecycleEvent(t, types.DownloadEvent{Type: types.EventRemoved, DownloadID: "removed-job"})
	if replacementResumeAllowed("removed-job", policy) {
		t.Fatal("removal event must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization("removed-job", policy, target); ok {
		t.Fatal("removed authorization must not be claimable")
	}
	dispatchLifecycleEvent(t, types.DownloadEvent{Type: types.EventRemoved, DownloadID: "removed-job"})
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceIntegrityFailureRevokesAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	sentinel := filepath.Join(dir, "preexisting-sentinel.bin")
	oldContents := []byte("old target bytes")
	newContents := []byte("new working bytes")
	sentinelContents := []byte("preexisting sentinel bytes must stay untouched")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, newContents, 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	if err := os.WriteFile(sentinel, sentinelContents, 0o600); err != nil {
		t.Fatalf("seed preexisting sentinel: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	directorySnapshot := snapshotRegularFiles(t, dir)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("integrity-revoke-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{
		OnExists:       "replace",
		ReplacementID:  auth.markerID(),
		ExpectedSHA256: strings.Repeat("a", 64),
		SHA256:         strings.Repeat("b", 64),
		Verification:   "verified",
	}
	record := &types.DownloadRecord{ID: "integrity-revoke-job", DestPath: target, Artifact: policy}

	if err := finalizeReplacementArtifact("integrity-revoke-job", target, policy, record, nil); !errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatalf("integrity failure = %v, want errors.Is(err, types.ErrIntegrityMismatch)", err)
	}
	if replacementResumeAllowed("integrity-revoke-job", policy) {
		t.Fatal("integrity failure must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization("integrity-revoke-job", policy, target); ok {
		t.Fatal("integrity-failed authorization must not be claimable")
	}
	if err := finalizeReplacementArtifact("integrity-revoke-job", target, policy, record, nil); !errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatalf("repeated integrity failure = %v, want errors.Is(err, types.ErrIntegrityMismatch)", err)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != string(oldContents) {
		t.Fatalf("target changed after integrity revocation: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != string(newContents) {
		t.Fatalf("working file changed after integrity revocation: %q %v", data, readErr)
	}
	assertRegularFilesUnchanged(t, dir, directorySnapshot)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplacePauseDoesNotRevokeAuthorization(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("pause-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/pause.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:       "pause-job",
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "paused",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
	mgr := NewLifecycleManager(pool, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	if err := mgr.Pause("pause-job"); err != nil {
		t.Fatalf("pause persisted job: %v", err)
	}
	if !replacementResumeAllowed("pause-job", policy) {
		t.Fatal("pausing a job must not revoke its authorization")
	}
	if _, ok := claimReplacementAuthorization("pause-job", policy, target); !ok {
		t.Fatal("paused authorization should remain claimable")
	}
}

func TestCollisionReplaceEnqueueCleanupFailureIsStable(t *testing.T) {
	dir := t.TempDir()
	working := filepath.Join(dir, "artifact.bin"+types.IncompleteSuffix)
	if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
		t.Fatalf("seed working file: %v", err)
	}
	if err := replacementEnqueueFailure(working, errReplacementFailed); !errors.Is(err, errReplacementFailed) {
		t.Fatalf("successful cleanup = %v, want errors.Is(err, errReplacementFailed)", err)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("working file should be removed on successful cleanup: %v", err)
	}

	if err := os.Mkdir(working, 0o700); err != nil {
		t.Fatalf("create blocking directory: %v", err)
	}
	keep := filepath.Join(working, "keep")
	if err := os.WriteFile(keep, []byte("recoverable"), 0o600); err != nil {
		t.Fatalf("seed retained file: %v", err)
	}
	err := replacementEnqueueFailure(working, errReplacementFailed)
	if !errors.Is(err, errReplacementCleanupRequired) {
		t.Fatalf("forced cleanup failure = %v, want errors.Is(err, errReplacementCleanupRequired)", err)
	}
	if strings.Contains(err.Error(), dir) {
		t.Fatalf("cleanup failure leaked a path: %q", err)
	}
	if data, readErr := os.ReadFile(keep); readErr != nil || string(data) != "recoverable" {
		t.Fatalf("recoverable file was not preserved: %q %v", data, readErr)
	}

	if err := os.RemoveAll(working); err != nil {
		t.Fatalf("clear blocking directory: %v", err)
	}
	if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
		t.Fatalf("reseed working file: %v", err)
	}
	if err := replacementEnqueueFailure(working, errReplacementCleanupRequired); !errors.Is(err, errReplacementCleanupRequired) {
		t.Fatalf("rollback cleanup failure = %v, want errors.Is(err, errReplacementCleanupRequired)", err)
	}
}

func bindReplacementAuthorizationForTest(t *testing.T, id, target string) *ReplacementAuthorization {
	t.Helper()
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot replacement target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create replacement authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin replacement enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind replacement authorization: %v", err)
	}
	return auth
}

func seedReplacementRecoveryFixture(t *testing.T, dir string) (string, string) {
	t.Helper()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	return target, working
}

func assertReplacementRecoveryFilesPreserved(t *testing.T, target, working string) {
	t.Helper()
	if data, err := os.ReadFile(target); err != nil || string(data) != "old target" {
		t.Fatalf("target changed: %q (%v), want old target preserved", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != "new working" {
		t.Fatalf("working changed: %q (%v), want new working preserved", data, err)
	}
}

func TestCollisionReplaceRecoveryManifestPersistsExactMapping(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id              = "manifest-mapping-job"
		oldContents     = "old target bytes must be mapped to the recovery candidate"
		newContents     = "new working bytes must become the published target"
		sentinelContent = "unrelated preexisting bytes must never change"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	sentinel := filepath.Join(dir, "sentinel.bin")
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed working file: %v", err)
	}
	if err := os.WriteFile(sentinel, []byte(sentinelContent), 0o600); err != nil {
		t.Fatalf("seed sentinel: %v", err)
	}

	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		t.Fatalf("finalize replacement: %v", err)
	}

	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	manifest, err := ReadReplacementRecoveryManifest(manifestPath)
	if err != nil {
		t.Fatalf("read retained recovery manifest: %v", err)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())
	if manifest.Version != replacementRecoveryVersion || manifest.CreatedAt.IsZero() {
		t.Fatalf("manifest header = %#v, want version %d with a creation time", manifest, replacementRecoveryVersion)
	}
	mapping, err := store.GetReplacementRecovery(id)
	if err != nil {
		t.Fatalf("read durable recovery mapping: %v", err)
	}
	if mapping.Version != replacementRecoveryVersion || mapping.JobID != id ||
		mapping.Destination != target || mapping.Working != working ||
		mapping.Candidate != candidate || mapping.Manifest != manifestPath ||
		!mapping.CreatedAt.Equal(manifest.CreatedAt) {
		t.Fatalf("durable recovery mapping = %#v, want destination %q working %q candidate %q manifest %q", mapping, target, working, candidate, manifestPath)
	}
	if data, err := os.ReadFile(candidate); err != nil || string(data) != oldContents {
		t.Fatalf("candidate bytes = %q (%v), want %q", data, err, oldContents)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != newContents {
		t.Fatalf("published target bytes = %q (%v), want %q", data, err, newContents)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("published replacement left working file: %v", err)
	}
	if data, err := os.ReadFile(sentinel); err != nil || string(data) != sentinelContent {
		t.Fatalf("sentinel changed: %q %v", data, err)
	}
	if got := countReplacementBackups(t, dir); got != 1 {
		t.Fatalf("backup count = %d, want exactly one", got)
	}
	if _, err := os.Lstat(manifestPath); err != nil {
		t.Fatalf("successful replacement must retain the recovery manifest: %v", err)
	}

	lookup, err := LookupReplacementRecoveryAt(target, id, auth.markerID())
	if err != nil {
		t.Fatalf("explicit recovery lookup: %v", err)
	}
	if lookup.Candidate != candidate || lookup.CandidatePresent != true || lookup.OwnershipVerified {
		t.Fatalf("recovery lookup = %#v, want exact candidate %q with unverified ownership", lookup, candidate)
	}

	if err := store.DeleteState(id); err != nil {
		t.Fatalf("remove the download record after a completed replacement: %v", err)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("download record after removal = %#v (%v), want nil", record, err)
	}
	anchored, err := LookupReplacementRecovery(id)
	if err != nil {
		t.Fatalf("recovery lookup after record removal: %v", err)
	}
	if anchored.Destination != target || anchored.Candidate != candidate ||
		!anchored.CandidatePresent || !anchored.DestinationPresent || anchored.OwnershipVerified {
		t.Fatalf("anchored lookup = %#v, want original destination %q candidate %q present", anchored, target, candidate)
	}
}

func TestCollisionReplaceRecoveryFailsClosedOnPreexistingCandidateOrManifest(t *testing.T) {
	t.Run("preexisting candidate", func(t *testing.T) {
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)

		const id = "preexisting-candidate-job"
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
			t.Fatalf("seed target: %v", err)
		}
		if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
			t.Fatalf("seed working: %v", err)
		}
		auth := bindReplacementAuthorizationForTest(t, id, target)
		candidate := replacementBackupPath(target, id, auth.markerID())
		if err := os.WriteFile(candidate, []byte("preexisting candidate must stay"), 0o600); err != nil {
			t.Fatalf("seed candidate: %v", err)
		}
		policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
		record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
		if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
			t.Fatal("preexisting candidate must fail closed")
		}
		if data, err := os.ReadFile(candidate); err != nil || string(data) != "preexisting candidate must stay" {
			t.Fatalf("preexisting candidate changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != "old target" {
			t.Fatalf("target moved despite preexisting candidate: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || string(data) != "new working" {
			t.Fatalf("working file changed despite preexisting candidate: %q %v", data, err)
		}
		if _, err := os.Lstat(replacementRecoveryManifestPath(target, id, auth.markerID())); !os.IsNotExist(err) {
			t.Fatalf("candidate conflict must not create a manifest: %v", err)
		}
	})

	t.Run("preexisting manifest", func(t *testing.T) {
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)

		const id = "preexisting-manifest-job"
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
			t.Fatalf("seed target: %v", err)
		}
		if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
			t.Fatalf("seed working: %v", err)
		}
		auth := bindReplacementAuthorizationForTest(t, id, target)
		manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
		if err := os.WriteFile(manifestPath, []byte("preexisting manifest must stay"), 0o600); err != nil {
			t.Fatalf("seed manifest: %v", err)
		}
		backupSnapshot := snapshotReplacementBackups(t, dir)
		policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
		record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
		if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
			t.Fatal("preexisting manifest must fail closed")
		}
		if data, err := os.ReadFile(manifestPath); err != nil || string(data) != "preexisting manifest must stay" {
			t.Fatalf("preexisting manifest changed: %q %v", data, err)
		}
		assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
		if data, err := os.ReadFile(target); err != nil || string(data) != "old target" {
			t.Fatalf("target changed despite manifest conflict: %q %v", data, err)
		}
	})

	t.Run("preexisting durable mapping", func(t *testing.T) {
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)
		_ = setupEventStateDB(t)

		const id = "preexisting-mapping-job"
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		working := target + types.IncompleteSuffix
		if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
			t.Fatalf("seed target: %v", err)
		}
		if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
			t.Fatalf("seed working: %v", err)
		}
		auth := bindReplacementAuthorizationForTest(t, id, target)
		candidate := replacementBackupPath(target, id, auth.markerID())
		manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
		if err := store.PutReplacementRecovery(&store.ReplacementRecoveryRecord{
			Version:     replacementRecoveryVersion,
			JobID:       id,
			Destination: target,
			Working:     working,
			Candidate:   candidate,
			Manifest:    manifestPath,
			CreatedAt:   time.Now().UTC(),
		}); err != nil {
			t.Fatalf("seed durable recovery mapping: %v", err)
		}
		policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
		record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
		if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
			t.Fatal("preexisting durable mapping must fail closed")
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != "old target" {
			t.Fatalf("target changed despite mapping conflict: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || string(data) != "new working" {
			t.Fatalf("working changed despite mapping conflict: %q %v", data, err)
		}
		if _, err := os.Lstat(candidate); !os.IsNotExist(err) {
			t.Fatalf("mapping conflict must not move the target: %v", err)
		}
		if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
			t.Fatalf("mapping conflict must retain the newly created manifest for inspection: %v", err)
		}
	})
}

func TestCollisionReplaceRecoveryManifestWriteFailurePreservesFiles(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-write-failure-job"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousWrite := writeReplacementRecoveryManifest
	writeReplacementRecoveryManifest = func(string, *ReplacementRecoveryManifest) error {
		return errReplacementManifestWrite
	}
	t.Cleanup(func() { writeReplacementRecoveryManifest = previousWrite })

	err := finalizeReplacementArtifact(id, target, policy, record, nil)
	if err == nil {
		t.Fatal("manifest write failure must fail closed")
	}
	if strings.Contains(err.Error(), dir) || strings.Contains(err.Error(), target) {
		t.Fatalf("manifest failure leaked a path: %v", err)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != "old target" {
		t.Fatalf("target changed after manifest failure: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != "new working" {
		t.Fatalf("working changed after manifest failure: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryPartialManifestWriteFailsClosed(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-partial-write-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousWrite := replacementManifestWrite
	replacementManifestWrite = func(file *os.File, data []byte) (int, error) {
		if len(data) == 0 {
			return 0, nil
		}
		return file.Write(data[:len(data)/2])
	}
	t.Cleanup(func() { replacementManifestWrite = previousWrite })

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("short manifest write must fail closed")
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	retained, statErr := os.Lstat(manifestPath)
	if statErr != nil || !retained.Mode().IsRegular() {
		t.Fatalf("short write must retain its manifest marker for inspection: %v %v", retained, statErr)
	}
	if data, readErr := os.ReadFile(manifestPath); readErr != nil || len(data) == 0 {
		t.Fatalf("short-write marker bytes = %q (%v), want the partial bytes retained", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryManifestSyncFailureFailsClosed(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-sync-failure-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousSync := replacementManifestSync
	replacementManifestSync = func(*os.File) error { return errors.New("simulated sync failure") }
	t.Cleanup(func() { replacementManifestSync = previousSync })

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("manifest sync failure must fail closed")
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
		t.Fatalf("sync failure must retain a valid, inspectable manifest marker: %v", err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryManifestCloseFailureFailsClosed(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-close-failure-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousClose := replacementManifestClose
	replacementManifestClose = func(file *os.File) error {
		_ = file.Close()
		return errors.New("simulated close failure")
	}
	t.Cleanup(func() { replacementManifestClose = previousClose })

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("manifest close failure must fail closed")
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
		t.Fatalf("close failure must retain a valid, inspectable manifest marker: %v", err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryRestrictiveUmaskFailsClosed(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("umask is a Unix-only restriction; Windows privacy is provided by manifest data minimization")
	}
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "restrictive-umask-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	restoreUmask := replacementRecoverySetUmaskForTest(0o777)
	t.Cleanup(restoreUmask)

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("a manifest created mode 000 by a restrictive umask must fail closed before any move")
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	retained, statErr := os.Lstat(manifestPath)
	if statErr != nil || !retained.Mode().IsRegular() {
		t.Fatalf("mode-000 manifest must be retained for inspection: %v %v", retained, statErr)
	}
	if retained.Mode().Perm() != 0 {
		t.Fatalf("retained mode-000 manifest permissions = %o, want 0", retained.Mode().Perm())
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryManifestHasNoSensitiveData(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-nonsensitive-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		t.Fatalf("finalize replacement: %v", err)
	}
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read manifest: %v", err)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())
	for _, needle := range []string{target, filepath.Base(target), working, candidate, filepath.Base(candidate), id, auth.markerID()} {
		if needle != "" && strings.Contains(string(raw), needle) {
			t.Fatalf("manifest leaked sensitive data %q: %s", needle, raw)
		}
	}
	if len(raw) > 512 {
		t.Fatalf("manifest is unexpectedly large (%d bytes) for a non-sensitive marker", len(raw))
	}
	if runtime.GOOS != "windows" {
		info, statErr := os.Stat(manifestPath)
		if statErr != nil {
			t.Fatalf("stat manifest: %v", statErr)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("manifest mode = %o, want 0600", info.Mode().Perm())
		}
	}
}

func TestCollisionReplaceRecoveryWindowsPrivacyIsDataMinimization(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("Windows privacy boundary is only exercised on Windows; Unix mode checks run in TestCollisionReplaceRecoveryRestrictiveUmaskFailsClosed")
	}
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "windows-privacy-job"
	dir := t.TempDir()
	target, _ := seedReplacementRecoveryFixture(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		t.Fatalf("finalize replacement on Windows: %v", err)
	}
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read Windows manifest: %v", err)
	}
	var fields map[string]interface{}
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode Windows manifest: %v", err)
	}
	if len(fields) != 2 {
		t.Fatalf("Windows manifest fields = %v, want only version and created_at (data minimization, no ACL claim)", fields)
	}
	for _, key := range []string{"version", "created_at"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("Windows manifest missing %q: %s", key, raw)
		}
	}
	for _, forbidden := range []string{"destination", "working", "candidate", "job_id", "replacement_id", target, auth.markerID()} {
		if strings.Contains(string(raw), forbidden) {
			t.Fatalf("Windows manifest contains sensitive field/value %q: %s", forbidden, raw)
		}
	}
}

func TestCollisionReplaceRecoveryRejectsInvalidPathsBeforeMove(t *testing.T) {
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")
	if _, _, err := validateReplacementRecoveryPaths(destination, strings.Repeat("j", replacementRecoveryMaxJobIDBytes+1), "marker"); err == nil {
		t.Fatal("oversized job ID must be rejected before any path is used")
	}
	unclean := dir + string(filepath.Separator) + "sub" + string(filepath.Separator) + ".." + string(filepath.Separator) + "artifact.bin"
	if _, _, err := validateReplacementRecoveryPaths(unclean, "job", "marker"); err == nil {
		t.Fatal("unclean/escaped destination must be rejected before any path is used")
	}
	oversized := filepath.Join(dir, strings.Repeat("a", replacementRecoveryMaxPathBytes))
	if _, _, err := validateReplacementRecoveryPaths(oversized, "job", "marker"); err == nil {
		t.Fatal("oversized destination path must be rejected before any path is used")
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate directory: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("path validation must not create files, found %v", entries)
	}
}

func TestCollisionReplaceRecoveryManifestReopenFailurePreservesFiles(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "manifest-reopen-failure-job"
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousWrite := writeReplacementRecoveryManifest
	writeReplacementRecoveryManifest = func(path string, manifest *ReplacementRecoveryManifest) error {
		if err := previousWrite(path, manifest); err != nil {
			return err
		}
		// Replace the freshly created marker with a different but individually
		// valid marker. The second pre-move reopen must compare it to the exact
		// marker that was created, not merely accept any valid marker.
		return os.WriteFile(path, []byte(`{"version":1,"created_at":"2000-01-01T00:00:00Z"}`), 0o600)
	}
	t.Cleanup(func() { writeReplacementRecoveryManifest = previousWrite })

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("a replaced valid marker must fail the exact second pre-move reopen before any move")
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryStatusReportsExistenceOnly(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id     = "status-existence-job"
		marker = "status-existence-marker"
	)
	dir := t.TempDir()
	destination := filepath.Join(dir, "artifact.bin")

	if _, _, err := createReplacementRecoveryManifest(destination, id, marker); err != nil {
		t.Fatalf("create recovery marker: %v", err)
	}
	first, err := LookupReplacementRecoveryAt(destination, id, marker)
	if err != nil {
		t.Fatalf("initial lookup: %v", err)
	}
	if first.Status != replacementRecoveryStatusAvailable {
		t.Fatalf("status = %q, want fixed availability marker %q", first.Status, replacementRecoveryStatusAvailable)
	}
	if !first.ManifestPresent || first.DestinationPresent || first.WorkingPresent || first.CandidatePresent {
		t.Fatalf("initial presence = %#v, want only the manifest present", first)
	}

	candidate := replacementBackupPath(destination, id, marker)
	if err := os.WriteFile(candidate, []byte("observable only"), 0o600); err != nil {
		t.Fatalf("seed candidate: %v", err)
	}
	withCandidate, err := LookupReplacementRecoveryAt(destination, id, marker)
	if err != nil {
		t.Fatalf("candidate lookup: %v", err)
	}
	if withCandidate.Status != first.Status {
		t.Fatalf("status changed from %q to %q merely because a candidate file exists; status must not infer phase from presence", first.Status, withCandidate.Status)
	}
	if !withCandidate.CandidatePresent {
		t.Fatal("candidate presence must be reported")
	}

	if err := os.Remove(candidate); err != nil {
		t.Fatalf("clear candidate: %v", err)
	}
	if err := os.WriteFile(destination, []byte("destination"), 0o600); err != nil {
		t.Fatalf("seed destination: %v", err)
	}
	withDestination, err := LookupReplacementRecoveryAt(destination, id, marker)
	if err != nil {
		t.Fatalf("destination lookup: %v", err)
	}
	if withDestination.Status != first.Status {
		t.Fatalf("status changed from %q to %q merely because a destination file exists; status must not infer phase from presence", first.Status, withDestination.Status)
	}
	if !withDestination.DestinationPresent || withDestination.CandidatePresent {
		t.Fatalf("destination presence = %#v, want destination present and candidate absent", withDestination)
	}
}

func TestCollisionReplaceRecoveryPostBackupPublishFailureRequiresRecovery(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "post-backup-publish-job"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
	if err := store.AddToMasterList(*record); err != nil {
		t.Fatalf("seed downloadable replacement record: %v", err)
	}

	previousRename := renameArtifactNoReplace
	calls := 0
	renameArtifactNoReplace = func(from, to string) error {
		calls++
		if calls == 1 {
			return previousRename(from, to)
		}
		return errors.New("simulated post-backup publish failure")
	}
	t.Cleanup(func() { renameArtifactNoReplace = previousRename })

	err := finalizeReplacementArtifact(id, target, policy, record, nil)
	if !errors.Is(err, errReplacementRecoveryRequired) {
		t.Fatalf("post-backup publish failure = %v, want errors.Is(err, errReplacementRecoveryRequired)", err)
	}
	if errors.Is(err, types.ErrDestinationExists) {
		t.Fatalf("post-backup publish failure must not be reported as a pre-move target change: %v", err)
	}
	if _, readErr := os.Lstat(target); !os.IsNotExist(readErr) {
		t.Fatalf("failed post-backup publish must not restore or create the target: %v", readErr)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())
	if data, readErr := os.ReadFile(candidate); readErr != nil || string(data) != "old target" {
		t.Fatalf("recovery candidate = %q (%v), want old target", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != "new working" {
		t.Fatalf("working file = %q (%v), want new working", data, readErr)
	}
	if _, readErr := ReadReplacementRecoveryManifest(replacementRecoveryManifestPath(target, id, auth.markerID())); readErr != nil {
		t.Fatalf("retained recovery manifest must remain readable: %v", readErr)
	}
	if err := store.DeleteState(id); err != nil {
		t.Fatalf("remove the failed replacement record after backup: %v", err)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("failed replacement record after removal = %#v (%v), want nil", record, err)
	}
	lookup, lookupErr := LookupReplacementRecovery(id)
	if lookupErr != nil || lookup.Candidate != candidate || !lookup.CandidatePresent || !lookup.WorkingPresent || lookup.DestinationPresent {
		t.Fatalf("post-backup anchored lookup = %#v (%v), want candidate %q present, working present, destination absent", lookup, lookupErr, candidate)
	}
}

func TestCollisionReplaceRecoveryManifestLookupRejectsTampering(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	const id = "manifest-tamper-job"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	auth := bindReplacementAuthorizationForTest(t, id, target)
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	if err := writeReplacementRecoveryManifestFile(manifestPath, newReplacementRecoveryManifest()); err != nil {
		t.Fatalf("write valid manifest: %v", err)
	}
	if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
		t.Fatalf("read valid manifest: %v", err)
	}

	tampered := []string{
		`{"version":1,"job_id":"` + id + `","replacement_id":"` + auth.markerID() + `"}`,
		`{"version":2,"created_at":"2026-01-01T00:00:00Z"}`,
		`{"version":1,"created_at":"2026-01-01T00:00:00Z","destination":"../outside"}`,
		`not-json`,
	}
	for _, body := range tampered {
		if err := os.WriteFile(manifestPath, []byte(body), 0o600); err != nil {
			t.Fatalf("write tampered manifest: %v", err)
		}
		if _, err := ReadReplacementRecoveryManifest(manifestPath); err == nil {
			t.Fatalf("tampered manifest must be rejected: %s", body)
		}
	}

	if runtime.GOOS != "windows" {
		if err := os.Chmod(manifestPath, 0o644); err != nil {
			t.Fatalf("relax manifest permissions: %v", err)
		}
		if _, err := ReadReplacementRecoveryManifest(manifestPath); err == nil {
			t.Fatal("group/other-readable manifest must be rejected on Unix")
		}
		if err := os.Chmod(manifestPath, 0o600); err != nil {
			t.Fatalf("restore manifest permissions: %v", err)
		}
	}

	if err := os.WriteFile(manifestPath, []byte(strings.Repeat("x", replacementRecoveryMaxBytes+1)), 0o600); err != nil {
		t.Fatalf("write oversized manifest: %v", err)
	}
	if _, err := ReadReplacementRecoveryManifest(manifestPath); err == nil {
		t.Fatal("oversized manifest must be rejected by the reader limit")
	}

	other := filepath.Join(dir, "other-manifest")
	if err := os.WriteFile(other, []byte("other"), 0o600); err != nil {
		t.Fatalf("seed manifest target: %v", err)
	}
	if err := os.Remove(manifestPath); err != nil {
		t.Fatalf("clear manifest: %v", err)
	}
	if err := os.Symlink(other, manifestPath); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	if _, err := ReadReplacementRecoveryManifest(manifestPath); err == nil {
		t.Fatal("symlink manifest must be rejected")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "target bytes" {
		t.Fatalf("tamper checks mutated the target: %q %v", data, err)
	}
}

func TestCollisionReplaceRecoveryMappingIndependentLifecycle(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "mapping-independent-lifecycle-job"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	earlierBackup := target + artifactBackupSuffix + "1"
	if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	if err := os.WriteFile(earlierBackup, []byte("earlier backup must stay"), 0o600); err != nil {
		t.Fatalf("seed earlier backup: %v", err)
	}
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy, Status: "completed"}
	if err := store.AddToMasterList(*record); err != nil {
		t.Fatalf("seed completed record: %v", err)
	}
	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		t.Fatalf("finalize replacement: %v", err)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())

	// These are the same durable removals used by cancel/normal removal and by
	// the completed/failed cleanup helpers. None of them may delete the mapping.
	if _, err := store.RemoveCompletedDownloads(); err != nil {
		t.Fatalf("remove completed downloads: %v", err)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("download record after completed cleanup = %#v (%v), want nil", record, err)
	}
	if _, err := store.GetReplacementRecovery(id); err != nil {
		t.Fatalf("durable mapping must survive completed cleanup: %v", err)
	}
	if err := store.DeleteState(id); err != nil {
		t.Fatalf("delete actual download record: %v", err)
	}
	if err := store.RemoveFromMasterList(id); err != nil {
		t.Fatalf("repeat normal removal: %v", err)
	}
	if _, err := store.RemoveFailedDownloads(); err != nil {
		t.Fatalf("remove failed downloads: %v", err)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("download record after lifecycle removals = %#v (%v), want nil", record, err)
	}
	if _, err := store.GetReplacementRecovery(id); err != nil {
		t.Fatalf("durable mapping must survive ordinary removal: %v", err)
	}
	lookup, err := LookupReplacementRecovery(id)
	if err != nil {
		t.Fatalf("lookup after actual record removal: %v", err)
	}
	if lookup.Destination != target || lookup.Candidate != candidate ||
		!lookup.CandidatePresent || !lookup.DestinationPresent || lookup.OwnershipVerified {
		t.Fatalf("lookup after record removal = %#v, want original destination %q and candidate %q", lookup, target, candidate)
	}
	if data, err := os.ReadFile(candidate); err != nil || string(data) != "old target" {
		t.Fatalf("candidate after removals = %q (%v), want old target", data, err)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "new working" {
		t.Fatalf("published target after removals = %q (%v), want new working", data, err)
	}
	if data, err := os.ReadFile(earlierBackup); err != nil || string(data) != "earlier backup must stay" {
		t.Fatalf("earlier backup changed: %q (%v)", data, err)
	}
}

func TestCollisionReplaceRecoveryLookupAnchoredAcrossCategoryMove(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "category-move-recovery-job"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte("old target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy, Status: "completed"}
	if err := store.AddToMasterList(*record); err != nil {
		t.Fatalf("seed completed record: %v", err)
	}
	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		t.Fatalf("finalize replacement: %v", err)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())

	categoryDir := filepath.Join(dir, "videos")
	if err := store.MoveCompletedCategory(id, "videos", categoryDir); err != nil {
		t.Fatalf("move completed category: %v", err)
	}
	movedTarget := filepath.Join(categoryDir, filepath.Base(target))
	movedRecord, err := store.GetDownload(id)
	if err != nil || movedRecord == nil || movedRecord.DestPath != movedTarget {
		t.Fatalf("moved record = %#v (%v), want destination %q", movedRecord, err, movedTarget)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("category move must not leave the original destination: %v", err)
	}
	if data, err := os.ReadFile(movedTarget); err != nil || string(data) != "new working" {
		t.Fatalf("moved target = %q (%v), want new working", data, err)
	}
	lookup, err := LookupReplacementRecovery(id)
	if err != nil {
		t.Fatalf("lookup after category move: %v", err)
	}
	if lookup.Destination != target || lookup.Candidate != candidate ||
		!lookup.CandidatePresent || lookup.DestinationPresent || lookup.OwnershipVerified {
		t.Fatalf("lookup after category move = %#v, want original destination %q anchoring candidate %q", lookup, target, candidate)
	}
	if data, err := os.ReadFile(candidate); err != nil || string(data) != "old target" {
		t.Fatalf("candidate after category move = %q (%v), want old target", data, err)
	}
}

func TestCollisionReplaceRecoveryMappingCommitFailurePreservesFiles(t *testing.T) {
	t.Run("commit failure", func(t *testing.T) {
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)
		_ = setupEventStateDB(t)

		const id = "mapping-commit-failure-job"
		dir := t.TempDir()
		target, working := seedReplacementRecoveryFixture(t, dir)
		backupSnapshot := snapshotReplacementBackups(t, dir)
		auth := bindReplacementAuthorizationForTest(t, id, target)
		policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
		record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

		previousPut := putReplacementRecovery
		putReplacementRecovery = func(*store.ReplacementRecoveryRecord) error {
			return store.ErrReplacementRecoveryUnavailable
		}
		t.Cleanup(func() { putReplacementRecovery = previousPut })

		if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
			t.Fatal("mapping commit failure must fail closed before any move")
		}
		assertReplacementRecoveryFilesPreserved(t, target, working)
		assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
		manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
		if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
			t.Fatalf("mapping commit failure must retain a valid, inspectable marker: %v", err)
		}
	})

	t.Run("read-back failure", func(t *testing.T) {
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)
		_ = setupEventStateDB(t)

		const id = "mapping-readback-failure-job"
		dir := t.TempDir()
		target, working := seedReplacementRecoveryFixture(t, dir)
		auth := bindReplacementAuthorizationForTest(t, id, target)
		policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
		record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

		previousGet := getReplacementRecovery
		getReplacementRecovery = func(string) (*store.ReplacementRecoveryRecord, error) {
			return nil, store.ErrReplacementRecoveryUnavailable
		}
		t.Cleanup(func() { getReplacementRecovery = previousGet })

		if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
			t.Fatal("mapping read-back failure must fail closed before any move")
		}
		assertReplacementRecoveryFilesPreserved(t, target, working)
		candidate := replacementBackupPath(target, id, auth.markerID())
		if _, err := os.Lstat(candidate); !os.IsNotExist(err) {
			t.Fatalf("mapping read-back failure must not move the target: %v", err)
		}
		manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
		manifest, err := ReadReplacementRecoveryManifest(manifestPath)
		if err != nil {
			t.Fatalf("mapping read-back failure must retain a valid, inspectable marker: %v", err)
		}
		stored, err := previousGet(id)
		if err != nil || stored == nil {
			t.Fatalf("transient read-back failure must leave the durable mapping inspectable: %#v (%v)", stored, err)
		}
		if stored.Destination != target || stored.Working != working ||
			stored.Candidate != candidate || stored.Manifest != manifestPath ||
			!stored.CreatedAt.Equal(manifest.CreatedAt) {
			t.Fatalf("retained mapping = %#v, want destination %q working %q candidate %q manifest %q", stored, target, working, candidate, manifestPath)
		}
		// An ambiguous read-back is never retried automatically; it must be
		// inspected explicitly. Restoring the real reader proves the mapping and
		// marker are still available without treating the mapping as authority.
		getReplacementRecovery = previousGet
		lookup, lookupErr := LookupReplacementRecovery(id)
		if lookupErr != nil {
			t.Fatalf("retained mapping and marker must be inspectable after read-back failure: %v", lookupErr)
		}
		if lookup.Manifest != manifestPath || !lookup.ManifestPresent ||
			!lookup.DestinationPresent || !lookup.WorkingPresent ||
			lookup.CandidatePresent || lookup.OwnershipVerified {
			t.Fatalf("read-back failure lookup = %#v, want retained marker/destination/working with no candidate and no ownership claim", lookup)
		}
	})
}

func TestCollisionReplaceRecoveryMappingFailureRetainsSubstitutedMarker(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id       = "mapping-substitution-job"
		distinct = "a distinct file substituted at the cleanup point must survive byte-identical"
	)
	dir := t.TempDir()
	target, working := seedReplacementRecoveryFixture(t, dir)
	backupSnapshot := snapshotReplacementBackups(t, dir)
	auth := bindReplacementAuthorizationForTest(t, id, target)
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())

	previousGet := getReplacementRecovery
	getReplacementRecovery = func(string) (*store.ReplacementRecoveryRecord, error) {
		return nil, store.ErrReplacementRecoveryUnavailable
	}
	t.Cleanup(func() { getReplacementRecovery = previousGet })

	previousRetain := replacementRecoveryRetentionPoint
	replacementRecoveryRetentionPoint = func(path string) {
		if path != manifestPath {
			t.Fatalf("retention point path = %q, want %q", path, manifestPath)
		}
		if err := os.Remove(path); err != nil {
			t.Fatalf("substitute marker at cleanup point: %v", err)
		}
		if err := os.WriteFile(path, []byte(distinct), 0o600); err != nil {
			t.Fatalf("write substituted marker at cleanup point: %v", err)
		}
	}
	t.Cleanup(func() { replacementRecoveryRetentionPoint = previousRetain })

	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err == nil {
		t.Fatal("mapping persistence failure must fail closed")
	}
	got, err := os.ReadFile(manifestPath)
	if err != nil || string(got) != distinct {
		t.Fatalf("substituted marker = %q (%v), want byte-identical %q retained", got, err, distinct)
	}
	assertReplacementRecoveryFilesPreserved(t, target, working)
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceRecoveryManifestReadDoesNotBlockOnSubstitutedSpecialFile(t *testing.T) {
	const id = "special-file-read-job"
	marker := "special-file-read-marker"

	writeManifest := func(t *testing.T) (string, string) {
		t.Helper()
		dir := t.TempDir()
		target := filepath.Join(dir, "artifact.bin")
		manifestPath := replacementRecoveryManifestPath(target, id, marker)
		if err := writeReplacementRecoveryManifestFile(manifestPath, newReplacementRecoveryManifest()); err != nil {
			t.Fatalf("write valid manifest fixture: %v", err)
		}
		return target, manifestPath
	}
	boundedRead := func(t *testing.T, manifestPath string) {
		t.Helper()
		done := make(chan error, 1)
		go func() {
			_, err := ReadReplacementRecoveryManifest(manifestPath)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("substituted non-regular manifest must be rejected")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("manifest read blocked on a substituted special file")
		}
	}

	t.Run("regular manifest stays readable", func(t *testing.T) {
		_, manifestPath := writeManifest(t)
		if _, err := ReadReplacementRecoveryManifest(manifestPath); err != nil {
			t.Fatalf("read regular manifest: %v", err)
		}
	})

	t.Run("directory substitution is bounded and retained", func(t *testing.T) {
		_, manifestPath := writeManifest(t)
		previousOpen := replacementRecoveryBeforeOpen
		replaced := false
		var hookErr error
		replacementRecoveryBeforeOpen = func(path string) {
			if path != manifestPath || replaced {
				return
			}
			replaced = true
			if hookErr = os.Remove(path); hookErr != nil {
				return
			}
			hookErr = os.Mkdir(path, 0o700)
		}
		t.Cleanup(func() { replacementRecoveryBeforeOpen = previousOpen })
		boundedRead(t, manifestPath)
		if !replaced {
			t.Fatal("marker open seam did not run")
		}
		if hookErr != nil {
			t.Fatalf("substitute directory before open: %v", hookErr)
		}
		if info, err := os.Lstat(manifestPath); err != nil || !info.IsDir() {
			t.Fatalf("substituted directory = %v (%v), want it retained untouched", info, err)
		}
	})

	t.Run("FIFO substitution is bounded on Unix", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("FIFO is a Unix-specific blocking hazard; Windows keeps the non-regular substitution regression")
		}
		_, manifestPath := writeManifest(t)
		previousOpen := replacementRecoveryBeforeOpen
		replaced := false
		var hookErr error
		replacementRecoveryBeforeOpen = func(path string) {
			if path != manifestPath || replaced {
				return
			}
			replaced = true
			if hookErr = os.Remove(path); hookErr != nil {
				return
			}
			hookErr = replacementRecoveryMakeFIFOForTest(path, 0o600)
		}
		t.Cleanup(func() { replacementRecoveryBeforeOpen = previousOpen })
		boundedRead(t, manifestPath)
		if !replaced {
			t.Fatal("marker open seam did not run")
		}
		if hookErr != nil {
			t.Fatalf("create FIFO before open: %v", hookErr)
		}
		if info, err := os.Lstat(manifestPath); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatalf("substituted FIFO = %v (%v), want it retained untouched", info, err)
		}
	})

	// This swaps the path before GetReplacementRecovery performs any
	// validation, so it proves pre-existing-FIFO rejection, not the former
	// Lstat-to-open window.
	t.Run("pre-existing durable mapping FIFO is rejected and retained on Unix", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("FIFO is a Unix-specific blocking hazard; the mapping reader keeps its Windows identity checks")
		}
		_ = setupEventStateDB(t)
		dir := t.TempDir()
		const jobID = "special-file-store-job"
		destination := filepath.Join(dir, "artifact.bin")
		if err := store.PutReplacementRecovery(&store.ReplacementRecoveryRecord{
			Version:     replacementRecoveryVersion,
			JobID:       jobID,
			Destination: destination,
			Working:     destination + types.IncompleteSuffix,
			Candidate:   replacementBackupPath(destination, jobID, "store-marker"),
			Manifest:    replacementRecoveryManifestPath(destination, jobID, "store-marker"),
			CreatedAt:   time.Now().UTC(),
		}); err != nil {
			t.Fatalf("seed durable mapping: %v", err)
		}
		entries, err := os.ReadDir(filepath.Join(store.StateDirectory(), "replacements"))
		if err != nil {
			t.Fatalf("enumerate durable mappings: %v", err)
		}
		mappingPath := ""
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), ".gob") {
				mappingPath = filepath.Join(store.StateDirectory(), "replacements", entry.Name())
				break
			}
		}
		if mappingPath == "" {
			t.Fatal("durable mapping file not found")
		}
		if err := os.Remove(mappingPath); err != nil {
			t.Fatalf("remove durable mapping before FIFO swap: %v", err)
		}
		if err := replacementRecoveryMakeFIFOForTest(mappingPath, 0o600); err != nil {
			t.Fatalf("create mapping FIFO: %v", err)
		}
		done := make(chan error, 1)
		go func() {
			_, err := store.GetReplacementRecovery(jobID)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("durable mapping read must reject a substituted FIFO")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("durable mapping read blocked on a substituted FIFO")
		}
		if info, err := os.Lstat(mappingPath); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatalf("substituted mapping FIFO = %v (%v), want it retained untouched", info, err)
		}
	})

	// This swaps a valid regular mapping for a FIFO at the equivalent pre-open
	// seam (on Windows the seam is after the regular-file Lstat; Unix has no
	// Lstat and uses the no-follow, non-blocking open directly). It proves the
	// open selects the substituted path and rejects it without blocking.
	t.Run("durable mapping FIFO substitution at the open seam is bounded on Unix", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("FIFO is a Unix-specific blocking hazard; there is no post-Lstat mapping substitution case on Windows")
		}
		_ = setupEventStateDB(t)
		dir := t.TempDir()
		const jobID = "special-file-store-seam-job"
		destination := filepath.Join(dir, "artifact.bin")
		if err := store.PutReplacementRecovery(&store.ReplacementRecoveryRecord{
			Version:     replacementRecoveryVersion,
			JobID:       jobID,
			Destination: destination,
			Working:     destination + types.IncompleteSuffix,
			Candidate:   replacementBackupPath(destination, jobID, "store-seam-marker"),
			Manifest:    replacementRecoveryManifestPath(destination, jobID, "store-seam-marker"),
			CreatedAt:   time.Now().UTC(),
		}); err != nil {
			t.Fatalf("seed durable mapping: %v", err)
		}
		entries, err := os.ReadDir(filepath.Join(store.StateDirectory(), "replacements"))
		if err != nil {
			t.Fatalf("enumerate durable mappings: %v", err)
		}
		mappingPath := ""
		for _, entry := range entries {
			if strings.HasSuffix(entry.Name(), ".gob") {
				mappingPath = filepath.Join(store.StateDirectory(), "replacements", entry.Name())
				break
			}
		}
		if mappingPath == "" {
			t.Fatal("durable mapping file not found")
		}
		previousOpen := store.ReplacementRecoveryBeforeOpenForTest
		replaced := false
		var hookErr error
		store.ReplacementRecoveryBeforeOpenForTest = func(path string) {
			if path != mappingPath || replaced {
				return
			}
			replaced = true
			if hookErr = os.Remove(path); hookErr != nil {
				return
			}
			hookErr = replacementRecoveryMakeFIFOForTest(path, 0o600)
		}
		t.Cleanup(func() { store.ReplacementRecoveryBeforeOpenForTest = previousOpen })
		done := make(chan error, 1)
		go func() {
			_, err := store.GetReplacementRecovery(jobID)
			done <- err
		}()
		select {
		case err := <-done:
			if err == nil {
				t.Fatal("durable mapping read must reject a FIFO substituted at the open seam")
			}
		case <-time.After(2 * time.Second):
			t.Fatal("durable mapping read blocked on a FIFO substituted at the open seam")
		}
		if !replaced {
			t.Fatal("durable mapping open seam did not run")
		}
		if hookErr != nil {
			t.Fatalf("substitute durable mapping at open seam: %v", hookErr)
		}
		if info, err := os.Lstat(mappingPath); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatalf("substituted mapping FIFO = %v (%v), want it retained untouched", info, err)
		}
	})
}

func TestCollisionReplaceRecoverySurvivesChildProcessCrash(t *testing.T) {
	if os.Getenv("SURGUI_REPLACEMENT_CRASH_HELPER") == "1" {
		t.Skip("helper runs only in the parent-selected child process")
	}
	const id = "child-crash-recovery-job"
	stateDir := setupEventStateDB(t)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	sentinel := filepath.Join(dir, "sentinel.bin")
	if err := os.WriteFile(target, []byte("old child target"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("new child working"), 0o600); err != nil {
		t.Fatalf("seed working: %v", err)
	}
	if err := os.WriteFile(sentinel, []byte("child sentinel"), 0o600); err != nil {
		t.Fatalf("seed sentinel: %v", err)
	}

	command := exec.Command(os.Args[0], "-test.run=^TestCollisionReplaceRecoveryCrashChildHelper$", "-test.timeout=30s")
	command.Env = append(os.Environ(),
		"SURGUI_REPLACEMENT_CRASH_HELPER=1",
		"SURGUI_REPLACEMENT_CRASH_DIR="+dir,
		"SURGUI_REPLACEMENT_CRASH_ID="+id,
		"SURGUI_REPLACEMENT_CRASH_STATE_DB="+filepath.Join(stateDir, "surge.db"),
	)
	output, err := command.CombinedOutput()
	if err == nil {
		t.Fatalf("child process did not crash after the backup move: %s", output)
	}

	lookup, lookupErr := LookupReplacementRecovery(id)
	if lookupErr != nil {
		t.Fatalf("read child-crash mapping from the real persisted store: %v", lookupErr)
	}
	if lookup.Destination != target || !lookup.CandidatePresent || !lookup.WorkingPresent || lookup.DestinationPresent || lookup.OwnershipVerified {
		t.Fatalf("child-crash lookup = %#v, want original destination %q with candidate and working present", lookup, target)
	}
	candidate := lookup.Candidate
	manifest, readErr := ReadReplacementRecoveryManifest(lookup.Manifest)
	if readErr != nil {
		t.Fatalf("read child-crash manifest: %v", readErr)
	}
	if manifest.Version != replacementRecoveryVersion || manifest.CreatedAt.IsZero() {
		t.Fatalf("child-crash manifest header = %#v", manifest)
	}
	if data, readErr := os.ReadFile(candidate); readErr != nil || string(data) != "old child target" {
		t.Fatalf("child-crash candidate = %q (%v), want old child target", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != "new child working" {
		t.Fatalf("child-crash working = %q (%v), want new child working", data, readErr)
	}
	if _, readErr := os.Lstat(target); !os.IsNotExist(readErr) {
		t.Fatalf("child crash must leave the destination unpublished: %v", readErr)
	}
	if data, readErr := os.ReadFile(sentinel); readErr != nil || string(data) != "child sentinel" {
		t.Fatalf("child-crash sentinel changed: %q %v", data, readErr)
	}
	manifestBytes, readErr := os.ReadFile(lookup.Manifest)
	if readErr != nil {
		t.Fatalf("read child-crash manifest bytes: %v", readErr)
	}
	if strings.Contains(string(manifestBytes), target) || strings.Contains(string(manifestBytes), candidate) {
		t.Fatal("child-crash manifest must not contain an absolute path")
	}
	if _, err := store.GetReplacementRecovery(id); err != nil {
		t.Fatalf("child-crash durable mapping must survive in the state store: %v", err)
	}
}

func TestCollisionReplaceRecoveryCrashChildHelper(t *testing.T) {
	if os.Getenv("SURGUI_REPLACEMENT_CRASH_HELPER") != "1" {
		t.Skip("helper only runs in the child process")
	}
	dir := os.Getenv("SURGUI_REPLACEMENT_CRASH_DIR")
	id := os.Getenv("SURGUI_REPLACEMENT_CRASH_ID")
	stateDB := os.Getenv("SURGUI_REPLACEMENT_CRASH_STATE_DB")
	target := filepath.Join(dir, "artifact.bin")
	if dir == "" || id == "" || stateDB == "" {
		os.Exit(90)
	}
	store.CloseDB()
	store.Configure(stateDB)
	t.Cleanup(store.CloseDB)
	resetReplacementAuthorizationsForTest()
	info, err := statRegularFile(target)
	if err != nil {
		os.Exit(91)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		os.Exit(92)
	}
	if err := auth.beginEnqueue(); err != nil {
		os.Exit(93)
	}
	if err := auth.bind(id); err != nil {
		os.Exit(94)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: target, Artifact: policy}

	previousRename := renameArtifactNoReplace
	renameArtifactNoReplace = func(from, to string) error {
		err := previousRename(from, to)
		if err == nil && from == target && strings.HasPrefix(to, target+artifactBackupSuffix) {
			os.Exit(23)
		}
		return err
	}
	if err := finalizeReplacementArtifact(id, target, policy, record, nil); err != nil {
		os.Exit(95)
	}
	os.Exit(96)
}

func TestCollisionReplaceErrorEventStaysGeneric(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind("generic-error-job"); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}

	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = true

	var gotMessage string
	origNotify := notify
	notify = func(_, message string) { gotMessage = message }
	t.Cleanup(func() { notify = origNotify })

	mgr := NewLifecycleManager(nil, nil, settings)
	t.Cleanup(mgr.Shutdown)

	ch := make(chan types.DownloadEvent, 1)
	done := make(chan struct{})
	go func() {
		mgr.StartEventWorker(ch)
		close(done)
	}()
	rawPath := "/tmp/secret-replacement-path/artifact.bin"
	ch <- types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: "generic-error-job",
		Filename:   "artifact.bin",
		Artifact:   types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()},
		Err:        fmt.Errorf("category move failed for %s", rawPath),
	}
	close(ch)
	<-done

	if gotMessage != errReplacementFailed.Error() {
		t.Fatalf("replacement error notification = %q, want %q", gotMessage, errReplacementFailed.Error())
	}
	if strings.Contains(gotMessage, rawPath) {
		t.Fatalf("replacement error notification leaked a path: %q", gotMessage)
	}
	record, err := store.GetDownload("generic-error-job")
	if err != nil || record == nil {
		t.Fatalf("load persisted error record: %v %v", record, err)
	}
	if record.Error != errReplacementFailed.Error() {
		t.Fatalf("persisted replacement error = %q, want %q", record.Error, errReplacementFailed.Error())
	}
	if strings.Contains(record.Error, rawPath) {
		t.Fatalf("persisted replacement error leaked a path: %q", record.Error)
	}
	if !replacementResumeAllowed("generic-error-job", types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}) {
		t.Fatal("non-integrity replacement error must not revoke the live authorization")
	}
}

// TestCollisionReplaceSchedulerHashMismatchRevokesAuthorization drives the real
// scheduler and event bus through an origin-side digest mismatch. The scheduler
// emits EventError before completion, so the lifecycle handler must persist the
// terminal integrity error and revoke the one-use authorization without moving
// files. A later resume or completion event must not publish the unverified
// working bytes.
func TestCollisionReplaceSchedulerHashMismatchRevokesAuthorization(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		oldContents = "existing target bytes must survive a scheduler integrity mismatch"
		downloaded  = "downloaded bytes whose digest deliberately does not match"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}

	payload := []byte(downloaded)
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(payload)
	}))
	t.Cleanup(fixture.Close)

	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
	core, _ := bus.SubscribeLifecycle()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		mgr.Shutdown()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id, _, err := mgr.EnqueueReplacement(ctx, &DownloadRequest{
		URL:      fixture.URL + "/artifact.bin",
		Path:     dir,
		Filename: "artifact.bin",
		Artifact: types.ArtifactPolicy{ExpectedSHA256: strings.Repeat("0", 64)},
	}, auth)
	if err != nil {
		t.Fatalf("enqueue replacement: %v", err)
	}

	record := waitForStatusError(t, id)
	if record.ErrorCode != "integrity_mismatch" {
		t.Fatalf("terminal integrity error code = %q, want integrity_mismatch", record.ErrorCode)
	}
	if record.Error != errReplacementFailed.Error() {
		t.Fatalf("terminal integrity error = %q, want %q", record.Error, errReplacementFailed.Error())
	}
	if record.Artifact.ReplacementID != auth.markerID() {
		t.Fatalf("terminal error dropped the replacement marker: %q", record.Artifact.ReplacementID)
	}

	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("hash mismatch changed the old target: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
	working := target + types.IncompleteSuffix
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != downloaded {
		t.Fatalf("hash mismatch did not retain the working bytes: %q %v", data, readErr)
	}

	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID(), ExpectedSHA256: record.Artifact.ExpectedSHA256}
	if replacementResumeAllowed(id, policy) {
		t.Fatal("scheduler hash mismatch must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization(id, policy, target); ok {
		t.Fatal("integrity-failed authorization must not be claimable")
	}
	if err := mgr.Resume(id); !errors.Is(err, errReplacementNotAuthorized) {
		t.Fatalf("resume after integrity failure = %v, want errors.Is(err, errReplacementNotAuthorized)", err)
	}

	// Let this late completion pass the digest gate so only the revoked
	// authorization can stop it from replacing the old target.
	if record.Artifact.SHA256 == "" {
		t.Fatal("scheduler integrity error did not carry the computed digest")
	}
	lateCompletion := record.Artifact
	lateCompletion.ExpectedSHA256 = lateCompletion.SHA256
	lateCompletion.Verification = "verified"
	record.Artifact = lateCompletion
	if err := store.AddToMasterList(*record); err != nil {
		t.Fatalf("prepare late completion record: %v", err)
	}
	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   lateCompletion,
		Total:      int64(len(payload)),
		Elapsed:    time.Millisecond,
	})
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("late completion replaced the target after integrity failure: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

// TestCollisionReplaceFailsClosedWhenWorkingBytesChangeBeforeLifecycleRename
// pins the fail-closed contract for a working file substituted after the real
// scheduler has verified it. The scheduler hashes the completed .surge working
// path and marks the completion verified before publishing EventComplete. The
// lifecycle consumer must not trust that earlier verification for a pathname it
// has not read atomically: it must re-check the working bytes before any backup,
// recovery manifest, mapping, or rename. This test reads the reliable lifecycle
// stream directly because ordinary observers intentionally never receive the raw
// scheduler EventComplete. It holds that exact event until after the scheduler
// has verified the original bytes and an external writer substitutes the working
// file, then feeds the event to the production lifecycle worker. The required
// outcome is a terminal integrity failure that leaves the original target, the
// substituted working bytes, and every seeded file untouched, with no new
// backup or recovery metadata. The external writer is assumed to have same-user
// filesystem access during the verification-to-rename window.
func TestCollisionReplaceFailsClosedWhenWorkingBytesChangeBeforeLifecycleRename(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		oldContents      = "existing destination bytes must remain unchanged"
		verifiedContents = "working bytes the real scheduler hashes and verifies"
		substituted      = "external writer bytes renamed after verification"
		seededSentinel   = "unrelated seeded bytes must remain unchanged"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	sentinel := filepath.Join(dir, "seeded-sentinel.bin")
	if err := os.WriteFile(sentinel, []byte(seededSentinel), 0o600); err != nil {
		t.Fatalf("seed sentinel: %v", err)
	}

	payload := []byte(verifiedContents)
	sum := sha256.Sum256(payload)
	expectedDigest := hex.EncodeToString(sum[:])

	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(payload)
	}))
	t.Cleanup(fixture.Close)

	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
	lifecycleEvents, lifecycleCleanup := bus.SubscribeLifecycle()
	observer, observerCleanup := bus.Subscribe()

	// gated is a bounded handoff to the single production lifecycle worker. The
	// test reads the reliable lifecycle stream itself so the raw scheduler
	// EventComplete (which ordinary observers never receive) can be intercepted
	// before the worker sees it.
	gated := make(chan types.DownloadEvent, 16)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(gated)
	}()
	var closeGatedOnce sync.Once
	closeGated := func() { closeGatedOnce.Do(func() { close(gated) }) }
	t.Cleanup(func() {
		closeGated()
		lifecycleCleanup()
		observerCleanup()
		busDone := make(chan struct{})
		go func() {
			bus.Shutdown()
			close(busDone)
		}()
		select {
		case <-busDone:
		case <-time.After(5 * time.Second):
			t.Log("event bus shutdown did not finish before cleanup timeout")
		}
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		mgrDone := make(chan struct{})
		go func() {
			mgr.Shutdown()
			close(mgrDone)
		}()
		select {
		case <-mgrDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle manager shutdown did not finish before cleanup timeout")
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id, _, err := mgr.EnqueueReplacement(ctx, &DownloadRequest{
		URL:      fixture.URL + "/artifact.bin",
		Path:     dir,
		Filename: "artifact.bin",
		Artifact: types.ArtifactPolicy{ExpectedSHA256: expectedDigest},
	}, auth)
	if err != nil {
		t.Fatalf("enqueue replacement: %v", err)
	}

	// Prerequisite lifecycle events reach the worker, but the real scheduler
	// completion is withheld until the working file has been substituted below.
	verifyDeadline := time.After(15 * time.Second)
	var verifiedEvent types.DownloadEvent
waitVerified:
	for {
		select {
		case event, ok := <-lifecycleEvents:
			if !ok {
				t.Fatal("reliable lifecycle stream closed before the scheduler completion was observed")
			}
			if event.DownloadID == id && event.Type == types.EventComplete {
				verifiedEvent = event
				break waitVerified
			}
			select {
			case gated <- event:
			case <-verifyDeadline:
				t.Fatal("timed out waiting for the real scheduler to verify and publish completion")
			}
		case <-verifyDeadline:
			t.Fatal("timed out waiting for the real scheduler to verify and publish completion")
		}
	}
	if verifiedEvent.Artifact.Verification != "verified" {
		t.Fatalf("scheduler completion verification = %q, want verified", verifiedEvent.Artifact.Verification)
	}
	if verifiedEvent.Artifact.SHA256 != expectedDigest {
		t.Fatalf("scheduler verified digest = %q, want %q", verifiedEvent.Artifact.SHA256, expectedDigest)
	}

	// The barrier still holds: the lifecycle consumer has not seen EventComplete,
	// so the destination rename has not happened yet.
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != verifiedContents {
		t.Fatalf("working bytes before the lifecycle barrier = %q (%v), want verified bytes %q", data, readErr, verifiedContents)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("destination before the lifecycle barrier = %q (%v), want old bytes %q", data, readErr, oldContents)
	}

	// External-writer substitution after scheduler verification and before the
	// lifecycle rename. The barrier makes this ordering deterministic.
	if err := os.WriteFile(working, []byte(substituted), 0o600); err != nil {
		t.Fatalf("substitute working bytes after verification: %v", err)
	}

	// Feed the exact intercepted scheduler event to the worker only now, after
	// the working pathname has been substituted.
	select {
	case gated <- verifiedEvent:
	case <-time.After(5 * time.Second):
		t.Fatal("lifecycle worker did not accept the intercepted scheduler completion")
	}
	closeGated()

	terminalDeadline := time.After(15 * time.Second)
	var terminal types.DownloadEvent
waitTerminal:
	for {
		select {
		case event, ok := <-observer:
			if !ok {
				t.Fatal("observer stream closed before a terminal lifecycle event")
			}
			if event.DownloadID == id && (event.Type == types.EventComplete || event.Type == types.EventError) {
				terminal = event
				break waitTerminal
			}
		case <-terminalDeadline:
			t.Fatal("timed out waiting for a terminal lifecycle event after the barrier was released")
		}
	}

	// Intended RED assertion: the current lifecycle publishes EventComplete for
	// the substituted bytes. A fail-closed lifecycle must instead report an
	// integrity error before it touches the destination or recovery metadata.
	if terminal.Type != types.EventError || !errors.Is(terminal.Err, types.ErrIntegrityMismatch) {
		published, _ := os.ReadFile(target)
		t.Fatalf("lifecycle terminal = %v (err=%v), want EventError wrapping types.ErrIntegrityMismatch; destination bytes after publication = %q", terminal.Type, terminal.Err, published)
	}

	stored, err := store.GetDownload(id)
	if err != nil || stored == nil {
		t.Fatalf("load stored lifecycle record: %v %v", stored, err)
	}
	if stored.Status != "error" || stored.ErrorCode != "integrity_mismatch" {
		t.Fatalf("stored lifecycle outcome = status %q code %q, want status error code integrity_mismatch", stored.Status, stored.ErrorCode)
	}
	if stored.Artifact.ReplacementID != auth.markerID() {
		t.Fatalf("sparse error dropped the persisted replacement marker: %q", stored.Artifact.ReplacementID)
	}

	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("integrity failure changed the original target: %q (%v), want %q", data, readErr, oldContents)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != substituted {
		t.Fatalf("integrity failure did not retain the substituted working bytes: %q (%v), want %q", data, readErr, substituted)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
	candidate := replacementBackupPath(target, id, auth.markerID())
	if _, statErr := os.Lstat(candidate); !os.IsNotExist(statErr) {
		t.Fatalf("integrity failure created a replacement backup at %s: %v", candidate, statErr)
	}
	manifestPath := replacementRecoveryManifestPath(target, id, auth.markerID())
	if _, statErr := os.Lstat(manifestPath); !os.IsNotExist(statErr) {
		t.Fatalf("integrity failure created a recovery manifest at %s: %v", manifestPath, statErr)
	}
	if mapping, mapErr := store.GetReplacementRecovery(id); !errors.Is(mapErr, store.ErrReplacementRecoveryUnavailable) || mapping != nil {
		t.Fatalf("integrity failure created a recovery mapping: %#v (%v), want errors.Is(err, store.ErrReplacementRecoveryUnavailable)", mapping, mapErr)
	}
	if data, readErr := os.ReadFile(sentinel); readErr != nil || string(data) != seededSentinel {
		t.Fatalf("integrity failure changed the seeded sentinel: %q (%v), want %q", data, readErr, seededSentinel)
	}

	livePolicy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID(), ExpectedSHA256: expectedDigest}
	if replacementResumeAllowed(id, livePolicy) {
		t.Fatal("integrity failure after working-file substitution must revoke the live authorization")
	}
}

// TestCollisionReplaceStableWorkingBytesMatchingDigestPublishes is the positive
// control for TestCollisionReplaceFailsClosedWhenWorkingBytesChangeBeforeLifecycleRename.
// It drives the real scheduler and lifecycle without a substitution barrier: the
// working file stays byte-identical to the verified payload, so the replacement
// must publish successfully.
func TestCollisionReplaceStableWorkingBytesMatchingDigestPublishes(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		oldContents = "existing destination bytes must move to the backup"
		newContents = "stable working bytes the real scheduler verifies and publishes"
	)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}

	payload := []byte(newContents)
	sum := sha256.Sum256(payload)
	expectedDigest := hex.EncodeToString(sum[:])

	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", fmt.Sprint(len(payload)))
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write(payload)
	}))
	t.Cleanup(fixture.Close)

	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
	core, lifecycleCleanup := bus.SubscribeLifecycle()
	observer, observerCleanup := bus.Subscribe()

	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		lifecycleCleanup()
		observerCleanup()
		busDone := make(chan struct{})
		go func() {
			bus.Shutdown()
			close(busDone)
		}()
		select {
		case <-busDone:
		case <-time.After(5 * time.Second):
			t.Log("event bus shutdown did not finish before cleanup timeout")
		}
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		mgrDone := make(chan struct{})
		go func() {
			mgr.Shutdown()
			close(mgrDone)
		}()
		select {
		case <-mgrDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle manager shutdown did not finish before cleanup timeout")
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id, _, err := mgr.EnqueueReplacement(ctx, &DownloadRequest{
		URL:      fixture.URL + "/artifact.bin",
		Path:     dir,
		Filename: "artifact.bin",
		Artifact: types.ArtifactPolicy{ExpectedSHA256: expectedDigest},
	}, auth)
	if err != nil {
		t.Fatalf("enqueue replacement: %v", err)
	}

	terminalDeadline := time.After(15 * time.Second)
	var terminal types.DownloadEvent
waitTerminal:
	for {
		select {
		case event, ok := <-observer:
			if !ok {
				t.Fatal("observer stream closed before a terminal lifecycle event")
			}
			if event.DownloadID == id && (event.Type == types.EventComplete || event.Type == types.EventError) {
				terminal = event
				break waitTerminal
			}
		case <-terminalDeadline:
			t.Fatal("timed out waiting for the stable-working-file replacement lifecycle")
		}
	}
	if terminal.Type != types.EventComplete {
		t.Fatalf("stable matching-digest replacement terminal = %v (err=%v), want EventComplete", terminal.Type, terminal.Err)
	}

	record, err := store.GetDownload(id)
	if err != nil || record == nil {
		t.Fatalf("load completed replacement record: %v %v", record, err)
	}
	if record.Status != "completed" {
		t.Fatalf("stable matching-digest replacement status = %q, want completed", record.Status)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != newContents {
		t.Fatalf("stable working file publication = %q (%v), want %q", data, readErr, newContents)
	}
	if _, statErr := os.Lstat(working); !os.IsNotExist(statErr) {
		t.Fatalf("stable replacement did not consume the working path: %v", statErr)
	}
	candidate := replacementBackupPath(target, id, auth.markerID())
	if data, readErr := os.ReadFile(candidate); readErr != nil || string(data) != oldContents {
		t.Fatalf("stable replacement backup = %q (%v), want %q at %s", data, readErr, oldContents, candidate)
	}
}

type replacementDigestFixture struct {
	dir     string
	target  string
	working string
	auth    *ReplacementAuthorization
	backups replacementBackupSnapshot
}

func seedReplacementDigestFixture(t *testing.T, id, targetContents, workingContents string) replacementDigestFixture {
	t.Helper()
	f := replacementDigestFixture{dir: t.TempDir()}
	f.target = filepath.Join(f.dir, "artifact.bin")
	f.working = f.target + types.IncompleteSuffix
	if err := os.WriteFile(f.target, []byte(targetContents), 0o600); err != nil {
		t.Fatalf("seed replacement target: %v", err)
	}
	if err := os.WriteFile(f.working, []byte(workingContents), 0o600); err != nil {
		t.Fatalf("seed replacement working file: %v", err)
	}
	info, err := statRegularFile(f.target)
	if err != nil {
		t.Fatalf("snapshot replacement target: %v", err)
	}
	f.auth, err = NewReplacementAuthorization(f.target, info)
	if err != nil {
		t.Fatalf("create replacement authorization: %v", err)
	}
	if err := f.auth.beginEnqueue(); err != nil {
		t.Fatalf("begin replacement enqueue: %v", err)
	}
	if err := f.auth.bind(id); err != nil {
		t.Fatalf("bind replacement authorization: %v", err)
	}
	f.backups = seedReplacementBackupFixtures(t, f.dir, f.target)
	return f
}

func (f replacementDigestFixture) digestPolicy(expectedDigest string) types.ArtifactPolicy {
	return types.ArtifactPolicy{
		OnExists:       "replace",
		ReplacementID:  f.auth.markerID(),
		ExpectedSHA256: expectedDigest,
		SHA256:         expectedDigest,
		Verification:   "verified",
	}
}

func (f replacementDigestFixture) assertNoReplacementMetadata(t *testing.T, id string) {
	t.Helper()
	candidate := replacementBackupPath(f.target, id, f.auth.markerID())
	if _, err := os.Lstat(candidate); !os.IsNotExist(err) {
		t.Fatalf("replacement failure created a backup candidate: %v", err)
	}
	manifestPath := replacementRecoveryManifestPath(f.target, id, f.auth.markerID())
	if _, err := os.Lstat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("replacement failure created a recovery manifest: %v", err)
	}
	if mapping, err := store.GetReplacementRecovery(id); err == nil && mapping != nil {
		t.Fatalf("replacement failure created a recovery mapping: %#v", mapping)
	}
	assertReplacementBackupsUnchanged(t, f.dir, f.backups)
}

func replacementDigest(contents string) string {
	sum := sha256.Sum256([]byte(contents))
	return hex.EncodeToString(sum[:])
}

func assertReplacementFileContents(t *testing.T, path, want, label string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || string(data) != want {
		t.Fatalf("%s = %q (%v), want %q", label, data, err, want)
	}
}

// TestCollisionReplaceWorkingDigestRecheckPublishesMatchingBytes is the narrow
// direct finalization control: the working bytes hash to the persisted digest,
// so the replacement publishes and consumes the working path.
func TestCollisionReplaceWorkingDigestRecheckPublishesMatchingBytes(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-match-job"
		oldContents = "old target bytes stay in the backup"
		newContents = "working bytes match the persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	policy := f.digestPolicy(replacementDigest(newContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}

	if err := finalizeReplacementArtifact(id, f.target, policy, record, nil); err != nil {
		t.Fatalf("matching working digest finalization = %v, want success", err)
	}
	assertReplacementFileContents(t, f.target, newContents, "published target")
	if _, err := os.Lstat(f.working); !os.IsNotExist(err) {
		t.Fatalf("successful replacement did not consume the working path: %v", err)
	}
	assertReplacementFileContents(t, replacementBackupPath(f.target, id, f.auth.markerID()), oldContents, "replacement backup")
}

// TestCollisionReplaceWorkingDigestRecheckPreservesNoDigestBehavior pins that a
// replacement without a persisted ExpectedSHA256 keeps the existing behavior:
// no working-file rehash and no extra open is performed.
func TestCollisionReplaceWorkingDigestRecheckPreservesNoDigestBehavior(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-absent-job"
		oldContents = "old target bytes stay in the backup"
		newContents = "working bytes without a persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	originalOpen := replacementWorkingOpen
	openCalls := 0
	replacementWorkingOpen = func(name string) (*os.File, error) {
		openCalls++
		return os.Open(name)
	}
	t.Cleanup(func() { replacementWorkingOpen = originalOpen })

	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: f.auth.markerID()}
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
	if err := finalizeReplacementArtifact(id, f.target, policy, record, nil); err != nil {
		t.Fatalf("no-digest replacement finalization = %v, want success", err)
	}
	if openCalls != 0 {
		t.Fatalf("no-digest replacement opened the working file %d times, want 0", openCalls)
	}
	assertReplacementFileContents(t, f.target, newContents, "published target")
	assertReplacementFileContents(t, replacementBackupPath(f.target, id, f.auth.markerID()), oldContents, "replacement backup")
}

// TestCollisionReplaceWorkingDigestRecheckFailsClosedOnMismatchWithoutReplay
// exercises the production rehash directly: substituted working bytes that do
// not match the persisted digest must fail closed, leave the target and working
// file untouched, create no backup or recovery metadata, and prevent replay.
func TestCollisionReplaceWorkingDigestRecheckFailsClosedOnMismatchWithoutReplay(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id                  = "working-digest-mismatch-job"
		oldContents         = "old target bytes must remain unchanged"
		expectedContents    = "bytes the persisted digest was computed over"
		substitutedContents = "substituted working bytes must be retained"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, substitutedContents)
	policy := f.digestPolicy(replacementDigest(expectedContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}

	err := finalizeReplacementArtifact(id, f.target, policy, record, nil)
	if !errors.Is(err, errReplacementDigest) || !errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatalf("working digest mismatch = %v, want errReplacementDigest wrapping ErrIntegrityMismatch", err)
	}
	if strings.Contains(err.Error(), f.target) {
		t.Fatalf("working digest mismatch leaked a path: %q", err)
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after digest mismatch")
	assertReplacementFileContents(t, f.working, substitutedContents, "working file after digest mismatch")
	f.assertNoReplacementMetadata(t, id)
	if replacementResumeAllowed(id, policy) {
		t.Fatal("working digest mismatch must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization(id, policy, f.target); ok {
		t.Fatal("working digest mismatch must not leave a claimable authorization")
	}
	if err := finalizeReplacementArtifact(id, f.target, policy, record, nil); err == nil {
		t.Fatal("replay after a working digest mismatch must not publish")
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after digest mismatch replay")
	assertReplacementFileContents(t, f.working, substitutedContents, "working file after digest mismatch replay")
}

func TestCollisionReplaceWorkingDigestRecheckFailsClosedOnOpenError(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-open-job"
		oldContents = "old target bytes must remain unchanged"
		newContents = "working bytes that match the persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	originalOpen := replacementWorkingOpen
	replacementWorkingOpen = func(string) (*os.File, error) {
		return nil, errors.New("injected open failure")
	}
	t.Cleanup(func() { replacementWorkingOpen = originalOpen })

	policy := f.digestPolicy(replacementDigest(newContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
	err := finalizeReplacementArtifact(id, f.target, policy, record, nil)
	if !errors.Is(err, errReplacementWorking) {
		t.Fatalf("working open failure = %v, want errReplacementWorking", err)
	}
	if errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatal("working open failure must not be reported as an integrity mismatch")
	}
	if strings.Contains(err.Error(), f.target) {
		t.Fatalf("working open failure leaked a path: %q", err)
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after open failure")
	assertReplacementFileContents(t, f.working, newContents, "working file after open failure")
	f.assertNoReplacementMetadata(t, id)
	if replacementResumeAllowed(id, policy) {
		t.Fatal("working open failure must revoke the live authorization")
	}
}

func TestCollisionReplaceWorkingDigestRecheckFailsClosedOnReadError(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-read-job"
		oldContents = "old target bytes must remain unchanged"
		newContents = "working bytes that match the persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	originalRead := replacementWorkingRead
	replacementWorkingRead = func(io.Writer, io.Reader) (int64, error) {
		return 0, errors.New("injected read failure")
	}
	t.Cleanup(func() { replacementWorkingRead = originalRead })

	policy := f.digestPolicy(replacementDigest(newContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
	err := finalizeReplacementArtifact(id, f.target, policy, record, nil)
	if !errors.Is(err, errReplacementWorking) {
		t.Fatalf("working read failure = %v, want errReplacementWorking", err)
	}
	if strings.Contains(err.Error(), f.target) {
		t.Fatalf("working read failure leaked a path: %q", err)
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after read failure")
	assertReplacementFileContents(t, f.working, newContents, "working file after read failure")
	f.assertNoReplacementMetadata(t, id)
	if replacementResumeAllowed(id, policy) {
		t.Fatal("working read failure must revoke the live authorization")
	}
}

func TestCollisionReplaceWorkingDigestRecheckFailsClosedOnPathChange(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-path-job"
		oldContents = "old target bytes must remain unchanged"
		newContents = "working bytes that match the persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	originalAfterRead := replacementWorkingAfterRead
	replacementWorkingAfterRead = func(path string) {
		swapped := path + ".swapped"
		if err := os.WriteFile(swapped, []byte("pathname swapped after the read"), 0o600); err != nil {
			t.Fatalf("seed pathname swap: %v", err)
		}
		if err := os.Rename(swapped, path); err != nil {
			t.Fatalf("swap working pathname after read: %v", err)
		}
	}
	t.Cleanup(func() { replacementWorkingAfterRead = originalAfterRead })

	policy := f.digestPolicy(replacementDigest(newContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
	err := finalizeReplacementArtifact(id, f.target, policy, record, nil)
	if !errors.Is(err, errReplacementWorking) {
		t.Fatalf("working path change = %v, want errReplacementWorking", err)
	}
	if strings.Contains(err.Error(), f.target) {
		t.Fatalf("working path change leaked a path: %q", err)
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after path change")
	f.assertNoReplacementMetadata(t, id)
	if replacementResumeAllowed(id, policy) {
		t.Fatal("working path change must revoke the live authorization")
	}
}

// TestCollisionReplaceWorkingDigestRecheckDoesNotBlockOnSubstitutedSpecialFile
// swaps the working file for a special file in the checked-stat-to-open window.
// The directory case runs on every platform; the FIFO case is Unix-only because
// a blocking read-open is a Unix hazard. On Unix the no-follow, non-blocking
// working open must return immediately and the opened non-regular file must be
// rejected. Substituted paths are retained untouched.
func TestCollisionReplaceWorkingDigestRecheckDoesNotBlockOnSubstitutedSpecialFile(t *testing.T) {
	run := func(t *testing.T, id string, substitute func(path string) error) replacementDigestFixture {
		t.Helper()
		resetReplacementAuthorizationsForTest()
		t.Cleanup(resetReplacementAuthorizationsForTest)
		_ = setupEventStateDB(t)

		const (
			oldContents = "old target bytes must remain unchanged"
			newContents = "working bytes that match the persisted digest"
		)
		f := seedReplacementDigestFixture(t, id, oldContents, newContents)
		previousOpen := replacementWorkingBeforeOpen
		replaced := false
		var hookErr error
		replacementWorkingBeforeOpen = func(path string) {
			if path != f.working || replaced {
				return
			}
			replaced = true
			if hookErr = os.Remove(path); hookErr != nil {
				return
			}
			hookErr = substitute(path)
		}
		t.Cleanup(func() { replacementWorkingBeforeOpen = previousOpen })

		policy := f.digestPolicy(replacementDigest(newContents))
		record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
		done := make(chan error, 1)
		go func() { done <- finalizeReplacementArtifact(id, f.target, policy, record, nil) }()
		select {
		case err := <-done:
			if !errors.Is(err, errReplacementWorking) {
				t.Fatalf("substituted working file = %v, want errReplacementWorking", err)
			}
			if strings.Contains(err.Error(), f.target) {
				t.Fatalf("substituted working file leaked a path: %q", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("working digest recheck blocked on a substituted special file")
		}
		if !replaced {
			t.Fatal("working open seam did not run")
		}
		if hookErr != nil {
			t.Fatalf("substitute working path before open: %v", hookErr)
		}
		assertReplacementFileContents(t, f.target, oldContents, "target after special-file substitution")
		f.assertNoReplacementMetadata(t, id)
		if replacementResumeAllowed(id, policy) {
			t.Fatal("working special-file substitution must revoke the live authorization")
		}
		return f
	}

	t.Run("directory substitution is bounded", func(t *testing.T) {
		f := run(t, "working-digest-directory-substitution-job", func(path string) error {
			return os.Mkdir(path, 0o700)
		})
		if info, err := os.Lstat(f.working); err != nil || !info.IsDir() {
			t.Fatalf("substituted working directory = %v (%v), want it retained untouched", info, err)
		}
	})

	t.Run("FIFO substitution is bounded on Unix", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("FIFO is a Unix-specific blocking hazard; the directory substitution case covers Windows")
		}
		f := run(t, "working-digest-fifo-substitution-job", func(path string) error {
			return replacementRecoveryMakeFIFOForTest(path, 0o600)
		})
		if info, err := os.Lstat(f.working); err != nil || info.Mode()&os.ModeNamedPipe == 0 {
			t.Fatalf("substituted working FIFO = %v (%v), want it retained untouched", info, err)
		}
	})
}

func TestCollisionReplaceWorkingDigestRecheckHonorsCancellation(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-cancel-job"
		oldContents = "old target bytes must remain unchanged"
		newContents = "working bytes that match the persisted digest"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	originalOpen := replacementWorkingOpen
	openCalls := 0
	replacementWorkingOpen = func(name string) (*os.File, error) {
		openCalls++
		return os.Open(name)
	}
	t.Cleanup(func() { replacementWorkingOpen = originalOpen })

	markReplacementPublicationCanceled(id)
	t.Cleanup(func() { clearReplacementPublicationCanceled(id) })

	policy := f.digestPolicy(replacementDigest(newContents))
	record := &types.DownloadRecord{ID: id, DestPath: f.target, Artifact: policy}
	err := finalizeReplacementArtifact(id, f.target, policy, record, nil)
	if !errors.Is(err, errReplacementNotAuthorized) {
		t.Fatalf("canceled working recheck = %v, want errReplacementNotAuthorized", err)
	}
	if openCalls != 0 {
		t.Fatalf("canceled replacement opened the working file %d times, want 0", openCalls)
	}
	assertReplacementFileContents(t, f.target, oldContents, "target after cancellation")
	assertReplacementFileContents(t, f.working, newContents, "working file after cancellation")
	f.assertNoReplacementMetadata(t, id)
}

// TestCollisionReplaceCancelDuringSlowWorkingHashIsBounded pins the synchronous
// lifecycle behavior: the working rehash runs on the event worker and cannot be
// interrupted. A Cancel that arrives while the read is in progress waits on the
// existing per-ID publication gate (not a new global lock) until the read
// resolves, then observes the committed publication outcome. Cancellation
// therefore blocks processing and cannot preempt an in-flight hash.
func TestCollisionReplaceCancelDuringSlowWorkingHashIsBounded(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "working-digest-cancel-during-hash-job"
		oldContents = "OLD target bytes must survive"
		newContents = "NEW published bytes must survive cancellation during hash"
	)
	f := seedReplacementDigestFixture(t, id, oldContents, newContents)
	policy := f.digestPolicy(replacementDigest(newContents))
	url := "http://example.com/replacement-cancel-during-slow-hash.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: f.target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	started := make(chan struct{})
	release := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once
	releaseHash := func() { releaseOnce.Do(func() { close(release) }) }
	originalRead := replacementWorkingRead
	replacementWorkingRead = func(dst io.Writer, src io.Reader) (int64, error) {
		startedOnce.Do(func() { close(started) })
		<-release
		return originalRead(dst, src)
	}

	bus := NewEventBus()
	core, _ := bus.SubscribeLifecycle()
	mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		releaseHash()
		bus.Shutdown()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
		}
		replacementWorkingRead = originalRead
		mgr.Shutdown()
	})

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   f.target,
		Artifact:   policy,
		Total:      int64(len(newContents)),
		Elapsed:    time.Millisecond,
	}); err != nil {
		t.Fatalf("queue replacement completion: %v", err)
	}

	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("finalization never reached the working hash")
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()

	// Cancel holds the download lock then waits on the per-ID publication gate
	// that finalization holds across the synchronous hash. It must not return
	// before the read resolves.
	deadline := time.Now().Add(5 * time.Second)
	users := 0
	for time.Now().Before(deadline) {
		users = collisionReplacementPublicationUsers(id)
		if users >= 2 {
			break
		}
		select {
		case cancelErr := <-cancelDone:
			t.Fatalf("Cancel returned before the slow working hash resolved: %v", cancelErr)
		default:
		}
		time.Sleep(time.Millisecond)
	}
	if users < 2 {
		t.Fatalf("Cancel never waited on the replacement publication gate (users=%d)", users)
	}

	releaseHash()

	var cancelErr error
	select {
	case cancelErr = <-cancelDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not finish after the slow working hash resolved")
	}
	if cancelErr != nil {
		t.Fatalf("Cancel after the slow working hash returned an error: %v", cancelErr)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && collisionDownloadStatus(id) != "<deleted>" {
		time.Sleep(time.Millisecond)
	}
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("cancel did not remove the completed replacement record, status=%s", got)
	}
	assertReplacementFileContents(t, f.target, newContents, "published target after slow-hash cancellation")
	if _, err := os.Lstat(f.working); !os.IsNotExist(err) {
		t.Fatalf("successful replacement did not consume the working path: %v", err)
	}
	assertReplacementFileContents(t, replacementBackupPath(f.target, id, f.auth.markerID()), oldContents, "replacement backup")
}

// TestCollisionReplaceSparseErrorEventPreservesMarker is defensive: the real
// scheduler carries the full marker on EventError, but a sparse effective
// replacement artifact must not drop a marker the persisted row already owns.
// It also confirms that an integrity failure still persists the terminal error
// and revokes the live authorization.
func TestCollisionReplaceSparseErrorEventPreservesMarker(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "replacement-sparse-error-marker"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-sparse-error-marker.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   types.ArtifactPolicy{OnExists: "replace"},
		Err:        fmt.Errorf("digest mismatch: %w", types.ErrIntegrityMismatch),
	})
	record := waitForStatusError(t, id)
	if record.Artifact.ReplacementID != auth.markerID() {
		t.Fatalf("sparse error dropped the persisted replacement marker: %q", record.Artifact.ReplacementID)
	}
	if record.ErrorCode != "integrity_mismatch" {
		t.Fatalf("sparse integrity error code = %q, want integrity_mismatch", record.ErrorCode)
	}
	if replacementResumeAllowed(id, policy) {
		t.Fatal("sparse integrity error must revoke the live authorization")
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != "target bytes" {
		t.Fatalf("sparse integrity error changed the target: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

// TestCollisionReplaceSparseErrorEventPreservesDigestIntent covers the
// defensive sparse-event path: a replacement EventError that carries only
// OnExists must not overwrite the persisted ExpectedSHA256 or verification
// fields with empty values. A later finalization must still reject bytes whose
// computed digest does not match the original intent, not merely require the
// marker. Finalization rereads the master row, so this test covers the master
// effective policy and does not by itself demonstrate a saved-snapshot
// overwrite; see TestCollisionReplaceSparseErrorEventSavedSnapshotPreservesDigestIntent.
func TestCollisionReplaceSparseErrorEventPreservesDigestIntent(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id              = "replacement-sparse-error-digest"
		expectedSHA256  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		mismatchedSHA   = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		oldTarget       = "target bytes must survive a mismatched late completion"
		wrongWorking    = "working bytes whose digest deliberately does not match"
		persistedSHA256 = "persisted-computed-digest"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldTarget), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte(wrongWorking), 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{
		OnExists:       "replace",
		ReplacementID:  auth.markerID(),
		ExpectedSHA256: expectedSHA256,
		SHA256:         persistedSHA256,
		Verification:   "verifying",
	}
	url := "http://example.com/replacement-sparse-error-digest.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   types.ArtifactPolicy{OnExists: "replace"},
		Err:        errors.New("transient replacement failure"),
	})
	record := waitForStatusError(t, id)
	if record.Artifact.ExpectedSHA256 != expectedSHA256 {
		t.Fatalf("sparse error dropped persisted ExpectedSHA256: got %q, want %q", record.Artifact.ExpectedSHA256, expectedSHA256)
	}
	if record.Artifact.ReplacementID != auth.markerID() {
		t.Fatalf("sparse error dropped the persisted replacement marker: %q", record.Artifact.ReplacementID)
	}
	if record.Artifact.SHA256 != persistedSHA256 || record.Artifact.Verification != "verifying" {
		t.Fatalf("sparse error overwrote verification fields: SHA256=%q Verification=%q", record.Artifact.SHA256, record.Artifact.Verification)
	}
	if !replacementResumeAllowed(id, record.Artifact) {
		t.Fatal("transient replacement error must keep the live authorization for resume")
	}

	completion := record.Artifact
	completion.Verification = "verified"
	completion.SHA256 = mismatchedSHA
	if err := finalizeReplacementArtifact(id, target, completion, record, nil); !errors.Is(err, types.ErrIntegrityMismatch) {
		t.Fatalf("late finalization with mismatched digest = %v, want errors.Is(err, types.ErrIntegrityMismatch)", err)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldTarget {
		t.Fatalf("mismatched late completion changed the target: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || string(data) != wrongWorking {
		t.Fatalf("mismatched late completion changed the working file: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

// TestCollisionReplaceSparseErrorEventSavedSnapshotPreservesDigestIntent covers
// the saved resume snapshot rather than the master-list row. A sparse error
// snapshot may already carry the replacement marker while omitting
// ExpectedSHA256; the detail state must still merge in the authoritative
// persisted policy so a later resume keeps the original digest intent. Snapshot
// progress (verification fields, downloaded bytes, total size) must survive the
// merge. Finalization rereads the master row, so this test deliberately asserts
// the saved snapshot and does not claim a demonstrated overwrite.
func TestCollisionReplaceSparseErrorEventSavedSnapshotPreservesDigestIntent(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id              = "replacement-sparse-error-saved-snapshot-digest"
		expectedSHA256  = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
		persistedDigest = "persisted-computed-digest"
		snapshotDigest  = "snapshot-progress-digest"
		downloaded      = int64(4096)
		totalSize       = int64(8192)
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{
		OnExists:       "replace",
		ReplacementID:  auth.markerID(),
		ExpectedSHA256: expectedSHA256,
		SHA256:         persistedDigest,
		Verification:   "verifying",
	}
	url := "http://example.com/replacement-sparse-error-saved-snapshot-digest.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	snapshot := types.DownloadRecord{
		ID:         id,
		URL:        url,
		DestPath:   target,
		Filename:   "artifact.bin",
		Status:     "downloading",
		Downloaded: downloaded,
		TotalSize:  totalSize,
		Elapsed:    int64(3 * time.Second),
		Artifact: types.ArtifactPolicy{
			OnExists:      "replace",
			ReplacementID: auth.markerID(),
			SHA256:        snapshotDigest,
			Verification:  "verifying",
		},
	}
	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		State:      &snapshot,
		Artifact:   types.ArtifactPolicy{OnExists: "replace"},
		Err:        errors.New("transient replacement failure"),
	})
	record := waitForStatusError(t, id)
	if record.Artifact.ExpectedSHA256 != expectedSHA256 {
		t.Fatalf("master row dropped persisted ExpectedSHA256: got %q, want %q", record.Artifact.ExpectedSHA256, expectedSHA256)
	}

	saved, err := store.LoadState(url, target)
	if err != nil {
		t.Fatalf("load saved resume snapshot: %v", err)
	}
	if saved.Artifact.ExpectedSHA256 != expectedSHA256 {
		t.Fatalf("saved sparse error snapshot dropped ExpectedSHA256: got %q, want %q", saved.Artifact.ExpectedSHA256, expectedSHA256)
	}
	if saved.Artifact.ReplacementID != auth.markerID() {
		t.Fatalf("saved sparse error snapshot dropped the replacement marker: %q", saved.Artifact.ReplacementID)
	}
	if saved.Artifact.OnExists != "replace" {
		t.Fatalf("saved sparse error snapshot dropped OnExists: %q", saved.Artifact.OnExists)
	}
	if saved.Artifact.SHA256 != snapshotDigest || saved.Artifact.Verification != "verifying" {
		t.Fatalf("saved snapshot overwrote progress fields: SHA256=%q Verification=%q", saved.Artifact.SHA256, saved.Artifact.Verification)
	}
	if saved.Downloaded != downloaded || saved.TotalSize != totalSize {
		t.Fatalf("saved snapshot lost progress: Downloaded=%d TotalSize=%d", saved.Downloaded, saved.TotalSize)
	}
	if !replacementResumeAllowed(id, saved.Artifact) {
		t.Fatal("saved snapshot must retain live resume authority")
	}
}

// TestCollisionReplaceEventErrorSerializedWithCancel forces the scheduler
// ordering where ad.done closes before EventError is emitted, so Cancel can
// start while the lifecycle worker is still deciding whether to persist that
// error. The replacement publication gate must order those decisions: Cancel
// cannot return before an already-authorized handler finishes persisting, and a
// cancellation that wins the gate makes a queued handler fail closed.
func TestCollisionReplaceEventErrorSerializedWithCancel(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "replacement-error-cancel-serialized"
		oldContents = "target bytes must survive the error/cancel decision"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-error-cancel-serialized.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	bus := NewEventBus()
	core, _ := bus.SubscribeLifecycle()
	mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())

	origHook := beforeReplacementErrorPersistHook
	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(release) }) }
	beforeReplacementErrorPersistHook = func() {
		enteredOnce.Do(func() { close(entered) })
		<-release
	}
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		releaseGate()
		busDone := make(chan struct{})
		go func() {
			bus.Shutdown()
			close(busDone)
		}()
		select {
		case <-busDone:
		case <-time.After(5 * time.Second):
			t.Log("event bus shutdown did not finish before cleanup timeout")
		}
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		beforeReplacementErrorPersistHook = origHook
		mgrDone := make(chan struct{})
		go func() {
			mgr.Shutdown()
			close(mgrDone)
		}()
		select {
		case <-mgrDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle manager shutdown did not finish before cleanup timeout")
		}
	})

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Err:        errors.New("transient replacement failure"),
	}); err != nil {
		t.Fatalf("queue replacement error: %v", err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("replacement error handler never reached the persistence window")
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()

	deadline := time.Now().Add(5 * time.Second)
	cancelWaiting := false
	for time.Now().Before(deadline) {
		select {
		case cancelErr := <-cancelDone:
			t.Fatalf("Cancel returned before the authorized error handler completed persistence: %v", cancelErr)
		default:
		}
		if collisionReplacementPublicationUsers(id) >= 2 {
			cancelWaiting = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !cancelWaiting {
		t.Fatal("Cancel never reached the replacement publication gate")
	}

	releaseGate()

	var cancelErr error
	select {
	case cancelErr = <-cancelDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not finish after the error persistence window was released")
	}
	if cancelErr != nil {
		t.Fatalf("Cancel returned an error: %v", cancelErr)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && collisionDownloadStatus(id) != "<deleted>" {
		time.Sleep(time.Millisecond)
	}
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("removal did not delete the cancelled replacement, status=%s", got)
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("error/cancel decision changed the target: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

// TestCollisionReplaceCancelWinsEventErrorPublicationGate covers the opposite
// ordering from the serialization test above: Cancel acquires the replacement
// publication gate first and is parked inside it before the queued EventError
// handler can acquire the gate. Cancel then revokes and marks the cancellation;
// the queued error handler must observe that tombstone and fail closed instead
// of resurrecting the cancelled row. The real EventBus and lifecycle worker are
// used, and teardown is bounded.
func TestCollisionReplaceCancelWinsEventErrorPublicationGate(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const (
		id          = "replacement-cancel-wins-event-error-gate"
		oldContents = "target bytes must survive cancel-first error ordering"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := os.WriteFile(working, []byte("working bytes"), 0o600); err != nil {
		t.Fatalf("seed working artifact: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-cancel-wins-event-error-gate.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	bus := NewEventBus()
	core, _ := bus.SubscribeLifecycle()
	mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())

	// Park Cancel inside the publication gate by holding the authorization
	// registry it must lock while deciding revocation. This makes Cancel the
	// gate winner deterministically without adding another production hook.
	replacementAuthorizations.Lock()
	authLockHeld := true
	releaseAuth := func() {
		if authLockHeld {
			authLockHeld = false
			replacementAuthorizations.Unlock()
		}
	}
	t.Cleanup(releaseAuth)

	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	cancelDone := make(chan error, 1)
	cancelFinished := make(chan struct{})
	t.Cleanup(func() {
		releaseAuth()
		select {
		case <-cancelFinished:
		case <-time.After(5 * time.Second):
			t.Log("Cancel did not finish before cleanup timeout")
		}
		busDone := make(chan struct{})
		go func() {
			bus.Shutdown()
			close(busDone)
		}()
		select {
		case <-busDone:
		case <-time.After(5 * time.Second):
			t.Log("event bus shutdown did not finish before cleanup timeout")
		}
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		mgrDone := make(chan struct{})
		go func() {
			mgr.Shutdown()
			close(mgrDone)
		}()
		select {
		case <-mgrDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle manager shutdown did not finish before cleanup timeout")
		}
	})

	go func() {
		cancelDone <- mgr.Cancel(id)
		close(cancelFinished)
	}()

	deadline := time.Now().Add(5 * time.Second)
	cancelHoldsGate := false
	for time.Now().Before(deadline) {
		select {
		case cancelErr := <-cancelDone:
			t.Fatalf("Cancel returned before acquiring the replacement publication gate: %v", cancelErr)
		default:
		}
		if collisionReplacementPublicationUsers(id) >= 1 {
			cancelHoldsGate = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !cancelHoldsGate {
		t.Fatal("Cancel never acquired the replacement publication gate")
	}

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Err:        errors.New("transient replacement failure"),
	}); err != nil {
		t.Fatalf("queue replacement error behind Cancel: %v", err)
	}

	deadline = time.Now().Add(5 * time.Second)
	errorQueued := false
	for time.Now().Before(deadline) {
		select {
		case cancelErr := <-cancelDone:
			t.Fatalf("Cancel returned before the queued error handler was serialized: %v", cancelErr)
		default:
		}
		if collisionReplacementPublicationUsers(id) >= 2 {
			errorQueued = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !errorQueued {
		t.Fatalf("EventError never queued behind Cancel on the publication gate (users=%d)", collisionReplacementPublicationUsers(id))
	}
	if got := collisionDownloadStatus(id); got != "downloading" {
		t.Fatalf("cancel-first ordering changed the row before the gate was released, status=%s", got)
	}

	releaseAuth()

	var cancelErr error
	select {
	case cancelErr = <-cancelDone:
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not finish after the authorization decision was released")
	}
	if cancelErr != nil {
		t.Fatalf("Cancel returned an error: %v", cancelErr)
	}

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && collisionDownloadStatus(id) != "<deleted>" {
		time.Sleep(time.Millisecond)
	}
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("cancel-first ordering resurrected the cancelled replacement, status=%s", got)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("queued replacement error recreated a removed record: record=%+v err=%v", record, err)
	}
	if replacementResumeAllowed(id, policy) {
		t.Fatal("cancel-first ordering left the replacement authorization live")
	}
	if data, readErr := os.ReadFile(target); readErr != nil || string(data) != oldContents {
		t.Fatalf("cancel-first ordering changed the target: %q %v", data, readErr)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceLateEventErrorAfterRemovalDoesNotResurrectRecord(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "replacement-late-error-after-removal"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("target bytes"), 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	backupSnapshot := seedReplacementBackupFixtures(t, dir, target)
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-late-error-after-removal.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("cancel replacement: %v", err)
	}
	if replacementResumeAllowed(id, policy) {
		t.Fatal("Cancel must revoke the live authorization before removal")
	}

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
	})
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("removal did not delete the cancelled replacement, status=%s", got)
	}

	// The real scheduler builds EventError after ad.done closes and may deliver
	// it after Cancel's removal. This test injects that late event directly:
	// the scheduler's direct progress send and lifecycle's removal Publish have
	// no deterministic barrier, so the exact EventError-after-EventRemoved
	// interleaving is not forced here. The live scheduler path is covered by
	// TestCollisionReplaceSchedulerHashMismatchRevokesAuthorization; this test
	// pins the lifecycle behavior once that ordering occurs.
	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Err:        errors.New("late scheduler error"),
	})
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("late EventError resurrected the cancelled replacement, status=%s", got)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != "target bytes" {
		t.Fatalf("cancelled target changed after late error: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)
}

func TestCollisionReplaceTerminalPersistenceFailureRetainsPublishedTarget(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	root := setupEventStateDB(t)

	const (
		id          = "replacement-terminal-persistence-fault"
		oldContents = "OLD target bytes must survive a terminal persistence fault"
		newContents = "NEW published bytes must survive a terminal persistence fault"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	if err := os.WriteFile(target, []byte(oldContents), 0o600); err != nil {
		t.Fatalf("seed existing target: %v", err)
	}
	if err := os.WriteFile(working, []byte(newContents), 0o600); err != nil {
		t.Fatalf("seed completed working artifact: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin authorization enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-terminal-persistence-fault.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed master list: %v", err)
	}

	// Simulate the store becoming unavailable in the window after publication
	// but before the completed row is persisted. The existing hook runs inside
	// the publication gate, so this fault cannot be hidden by a later writer.
	origHook := afterReplacementPublicationHook
	var closeOnce sync.Once
	afterReplacementPublicationHook = func() {
		closeOnce.Do(func() { store.CloseDB() })
	}
	t.Cleanup(func() { afterReplacementPublicationHook = origHook })

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Total:      int64(len(newContents)),
		Elapsed:    time.Millisecond,
	})

	targetData, targetErr := os.ReadFile(target)
	if targetErr != nil || string(targetData) != newContents {
		t.Fatalf("published replacement target was lost: %q %v", targetData, targetErr)
	}
	backup := replacementBackupPath(target, id, auth.markerID())
	backupData, backupErr := os.ReadFile(backup)
	if backupErr != nil || string(backupData) != oldContents {
		t.Fatalf("replacement backup was lost: %q %v", backupData, backupErr)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("published replacement must consume the working file: %v", err)
	}

	// Restore the backend to observe the stale pre-publication row Cancel sees
	// after the terminal persistence fault.
	store.Configure(filepath.Join(root, "surge.db"))
	if got := collisionDownloadStatus(id); got != "downloading" {
		t.Fatalf("expected stale pre-publication row after persistence fault, status=%s", got)
	}

	mgr := NewLifecycleManager(nil, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("cancel after persistence fault: %v", err)
	}
	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventRemoved,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
	})
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("removal did not delete the cancelled replacement, status=%s", got)
	}

	targetData, targetErr = os.ReadFile(target)
	if targetErr != nil || string(targetData) != newContents {
		t.Fatalf("published replacement target was deleted or changed: %q %v", targetData, targetErr)
	}
	backupData, backupErr = os.ReadFile(backup)
	if backupErr != nil || string(backupData) != oldContents {
		t.Fatalf("replacement backup was deleted or changed: %q %v", backupData, backupErr)
	}
	if _, err := os.Lstat(working); !os.IsNotExist(err) {
		t.Fatalf("removal recreated the published working file: %v", err)
	}

	dispatchLifecycleEvent(t, types.DownloadEvent{
		Type:       types.EventError,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Artifact:   policy,
		Err:        errors.New("late scheduler error after persistence fault"),
	})
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("late EventError resurrected the cancelled replacement, status=%s", got)
	}
}

func collisionReliableSubscription(bus *EventBus) *eventSubscription {
	bus.listenerMu.Lock()
	defer bus.listenerMu.Unlock()
	for sub := range bus.listeners {
		if sub.reliable {
			return sub
		}
	}
	return nil
}

func collisionStartBackpressureFillers(bus *EventBus, prefix string, count int) []<-chan struct{} {
	dones := make([]<-chan struct{}, 0, count)
	for worker := 0; worker < count; worker++ {
		done := make(chan struct{})
		go func(worker int) {
			defer close(done)
			for index := 0; ; index++ {
				err := bus.Publish(types.DownloadEvent{
					Type:       types.EventPaused,
					DownloadID: fmt.Sprintf("%s-%d-%d", prefix, worker, index),
				})
				if err != nil {
					return
				}
			}
		}(worker)
		dones = append(dones, done)
	}
	return dones
}

func collisionDownloadLockUsers(mgr *LifecycleManager, id string) int {
	mgr.downloadLocksMu.Lock()
	defer mgr.downloadLocksMu.Unlock()
	if lock := mgr.downloadLocks[id]; lock != nil {
		return lock.users
	}
	return 0
}

func collisionReplacementPublicationUsers(id string) int {
	replacementPublicationLocks.Lock()
	defer replacementPublicationLocks.Unlock()
	if lock := replacementPublicationLocks.byID[id]; lock != nil {
		return lock.users
	}
	return 0
}

// collisionCompletionOrRemovalCommitted reports an authoritative terminal
// outcome for the ID: either finalization committed a completed/error record,
// or cancellation's removal already deleted it. Treating a missing record as
// success is intentional here because EventRemoved is allowed to win the race
// with observation, and DeleteState is the removal's durable commit.
func collisionCompletionOrRemovalCommitted(id string) bool {
	record, err := store.GetDownload(id)
	if err != nil {
		return false
	}
	if record == nil {
		return true
	}
	return record.Status == "completed" || record.Status == "error"
}

func collisionDownloadStatus(id string) string {
	record, err := store.GetDownload(id)
	if err != nil {
		return "<store error>"
	}
	if record == nil {
		return "<deleted>"
	}
	return record.Status
}

func collisionWaitForSaturatedBus(t *testing.T, bus *EventBus, sub *eventSubscription, timeout time.Duration) bool {
	t.Helper()
	deadline := time.Now().Add(timeout)
	full := func() bool {
		return sub != nil && len(bus.InputCh) == cap(bus.InputCh) && len(sub.critical) == cap(sub.critical)
	}
	for time.Now().Before(deadline) {
		if full() {
			// Give every filler Publish time to park as a blocked sender before
			// the test adds the lock-holding operation to the same sender queue.
			time.Sleep(5 * time.Millisecond)
			if full() {
				return true
			}
		}
		time.Sleep(time.Millisecond)
	}
	return false
}

func collisionWaitForFillers(t *testing.T, dones []<-chan struct{}) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for _, done := range dones {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Log("backpressure filler did not stop before cleanup timeout")
			return
		}
		select {
		case <-done:
		case <-time.After(remaining):
			t.Log("backpressure filler did not stop before cleanup timeout")
			return
		}
	}
}

// TestCollisionReplacementCancelUnderEventBackpressureMakesProgress forces the
// cancellation/publication cycle from commit 11cedf1. The completion event for
// the replacement ID is queued in the real reliable lifecycle stream before the
// event worker starts. The ingress and reliable queues are then saturated, and
// public Cancel acquires the real per-ID lock before publishing the removal.
// Starting the worker makes it wait for that same lock, so it cannot drain the
// reliable queue that Cancel needs to complete its Publish. A fixed
// implementation must let both Cancel and finalization finish; this RED test
// fails on the deadline instead of hanging, and Shutdown releases the cycle.
func TestCollisionReplacementCancelUnderEventBackpressureMakesProgress(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

	const id = "replacement-cancel-backpressure"
	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	if err := os.WriteFile(target, []byte("old target bytes"), 0o600); err != nil {
		t.Fatalf("seed replacement target: %v", err)
	}
	info, err := statRegularFile(target)
	if err != nil {
		t.Fatalf("snapshot replacement target: %v", err)
	}
	auth, err := NewReplacementAuthorization(target, info)
	if err != nil {
		t.Fatalf("create replacement authorization: %v", err)
	}
	if err := auth.beginEnqueue(); err != nil {
		t.Fatalf("begin replacement enqueue: %v", err)
	}
	if err := auth.bind(id); err != nil {
		t.Fatalf("bind replacement authorization: %v", err)
	}
	policy := types.ArtifactPolicy{OnExists: "replace", ReplacementID: auth.markerID()}
	url := "http://example.com/replacement-cancel-backpressure.bin"
	if err := store.AddToMasterList(types.DownloadRecord{
		Artifact: policy,
		ID:       id,
		URL:      url,
		URLHash:  store.URLHash(url),
		DestPath: target,
		Filename: "artifact.bin",
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed replacement record: %v", err)
	}

	bus := NewEventBus()
	core, _ := bus.SubscribeLifecycle()
	mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())
	sub := collisionReliableSubscription(bus)
	if sub == nil {
		t.Fatal("reliable lifecycle subscription was not registered")
	}

	workerDone := make(chan struct{})
	var workerStarted atomic.Bool
	var fillerDones []<-chan struct{}
	t.Cleanup(func() {
		if !workerStarted.Load() {
			go func() { for range core {} }()
		}
		bus.Shutdown()
		collisionWaitForFillers(t, fillerDones)
		if workerStarted.Load() {
			select {
			case <-workerDone:
			case <-time.After(5 * time.Second):
				t.Log("lifecycle worker did not stop before cleanup timeout")
			}
		}
	})

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "artifact.bin",
		DestPath:   target,
		Total:      int64(len("old target bytes")),
		Elapsed:    time.Millisecond,
	}); err != nil {
		t.Fatalf("queue same-ID completion: %v", err)
	}

	fillerDones = collisionStartBackpressureFillers(bus, "cancel-backpressure", 4)
	if !collisionWaitForSaturatedBus(t, bus, sub, 3*time.Second) {
		t.Fatalf("event ingress did not saturate (ingress=%d/%d reliable=%d/%d)", len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()

	revokeDeadline := time.Now().Add(3 * time.Second)
	revoked := false
	for time.Now().Before(revokeDeadline) {
		if !replacementResumeAllowed(id, policy) {
			revoked = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !revoked {
		t.Fatal("Cancel did not revoke the authorization while holding the per-ID lock")
	}

	workerStarted.Store(true)
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()

	// The completion was queued first, so this proves the worker consumed that
	// exact same-ID event. It either parks on the per-ID lock Cancel holds, or
	// (after a correct lock-scope fix) commits a terminal outcome immediately.
	setupDeadline := time.Now().Add(5 * time.Second)
	workerReached := false
	for time.Now().Before(setupDeadline) {
		if collisionDownloadLockUsers(mgr, id) >= 2 || collisionCompletionOrRemovalCommitted(id) {
			workerReached = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !workerReached {
		t.Fatalf("same-ID completion never reached the lifecycle worker while Cancel held the per-ID lock (lockUsers=%d status=%s ingress=%d/%d reliable=%d/%d)",
			collisionDownloadLockUsers(mgr, id), collisionDownloadStatus(id), len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
	}

	progressDeadline := time.Now().Add(5 * time.Second)
	var cancelErr error
	cancelReturned := false
	advanced := false
	for time.Now().Before(progressDeadline) && !(cancelReturned && advanced) {
		if !cancelReturned {
			select {
			case cancelErr = <-cancelDone:
				cancelReturned = true
			default:
			}
		}
		if !advanced {
			advanced = collisionCompletionOrRemovalCommitted(id)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !cancelReturned || !advanced {
		t.Fatalf("Cancel and same-ID EventComplete made no progress under saturated lifecycle ingress (cancelReturned=%v advanced=%v status=%s); the per-ID lock and reliable lifecycle queue are deadlocked",
			cancelReturned, advanced, collisionDownloadStatus(id))
	}
	if cancelErr != nil {
		t.Fatalf("Cancel returned an error after making progress: %v", cancelErr)
	}
}

// TestCollisionEnqueueUnderEventBackpressureMakesProgress covers the enqueue
// side of the same deadlock. A blocking download first occupies the scheduler's
// only worker, so the target task cannot start and publish unrelated same-ID
// lifecycle events. The real beforeQueuedPublish hook then holds the target's
// per-ID lock immediately before its queued Publish. A same-ID EventComplete is
// queued and the real lifecycle worker either parks on that lock or (after a
// correct lock-scope fix) completes it. Saturating the real ingress/reliable
// queues and releasing the hook makes enqueue's Publish block. A fixed
// implementation must let both enqueue and finalization finish.
func TestCollisionEnqueueUnderEventBackpressureMakesProgress(t *testing.T) {
	root := setupEventStateDB(t)
	blockerStarted := make(chan struct{})
	blockerRelease := make(chan struct{})
	var blockerStartedOnce sync.Once
	var blockerReleaseOnce sync.Once
	releaseBlocker := func() { blockerReleaseOnce.Do(func() { close(blockerRelease) }) }
	fixture := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		if r.Method == http.MethodHead {
			return
		}
		// Range probes must complete immediately. Only the actual transfer may
		// park on the blocker gate; gating the probe would hang enqueue setup.
		if r.Header.Get("Range") != "" {
			_, _ = w.Write([]byte("x"))
			return
		}
		if r.URL.Path == "/collision-backpressure-blocker" {
			blockerStartedOnce.Do(func() { close(blockerStarted) })
			select {
			case <-blockerRelease:
				_, _ = w.Write([]byte("x"))
			case <-r.Context().Done():
			}
			return
		}
		_, _ = w.Write([]byte("x"))
	}))
	t.Cleanup(fixture.Close)

	const (
		id        = "replacement-enqueue-backpressure"
		blockerID = "replacement-enqueue-backpressure-blocker"
	)
	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
	core, _ := bus.SubscribeLifecycle()
	sub := collisionReliableSubscription(bus)
	if sub == nil {
		t.Fatal("reliable lifecycle subscription was not registered")
	}

	workerDone := make(chan struct{})
	var workerStarted atomic.Bool

	admitted := make(chan struct{})
	publishGate := make(chan struct{})
	var admittedOnce sync.Once
	var gateOnce sync.Once
	releaseGate := func() { gateOnce.Do(func() { close(publishGate) }) }

	var fillerDones []<-chan struct{}
	enqueueDone := make(chan error, 1)
	t.Cleanup(func() {
		releaseGate()
		// Remove the target from the pool before freeing the blocker so it can
		// never start downloading during teardown.
		pool.Cancel(id)
		releaseBlocker()
		if !workerStarted.Load() {
			go func() { for range core {} }()
		}
		bus.Shutdown()
		collisionWaitForFillers(t, fillerDones)
		select {
		case <-enqueueDone:
		case <-time.After(5 * time.Second):
			t.Log("enqueue did not stop before cleanup timeout")
		}
		mgr.Shutdown()
		if workerStarted.Load() {
			select {
			case <-workerDone:
			case <-time.After(5 * time.Second):
				t.Log("lifecycle worker did not stop before cleanup timeout")
			}
		}
	})

	blockerCtx, cancelBlocker := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancelBlocker()
	if _, _, err := mgr.EnqueueWithID(blockerCtx, &DownloadRequest{
		URL:      fixture.URL + "/collision-backpressure-blocker",
		Path:     root,
		Filename: "blocker.bin",
	}, blockerID); err != nil {
		t.Fatalf("seed blocking download: %v", err)
	}
	select {
	case <-blockerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("blocking download did not occupy the scheduler worker")
	}

	// Activate the hook only after the blocker has been accepted and is
	// occupying the scheduler worker. Installing it earlier would park the
	// synchronous blocker enqueue on publishGate before the target goroutine
	// even starts, turning setup into an unbounded hang.
	mgr.beforeQueuedPublish = func() {
		admittedOnce.Do(func() { close(admitted) })
		<-publishGate
	}

	go func() {
		targetCtx, cancelTarget := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancelTarget()
		_, _, err := mgr.EnqueueWithID(targetCtx, &DownloadRequest{
			URL:      fixture.URL,
			Path:     root,
			Filename: "blocked.bin",
		}, id)
		enqueueDone <- err
	}()

	select {
	case <-admitted:
	case <-time.After(5 * time.Second):
		t.Fatal("enqueue did not reach queued publication while holding the per-ID lock")
	}

	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventComplete,
		DownloadID: id,
		Filename:   "blocked.bin",
		Total:      1,
		Elapsed:    time.Millisecond,
	}); err != nil {
		t.Fatalf("queue same-ID completion: %v", err)
	}

	fillerDones = collisionStartBackpressureFillers(bus, "enqueue-backpressure", 4)
	if !collisionWaitForSaturatedBus(t, bus, sub, 3*time.Second) {
		t.Fatalf("event ingress did not saturate while enqueue held the per-ID lock (ingress=%d/%d reliable=%d/%d)",
			len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
	}

	workerStarted.Store(true)
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()

	// Verify the queued same-ID completion actually reached the lifecycle
	// worker before releasing the hook. Blocked-on-lock is the interleaving for
	// the bug; an immediate terminal record is the legitimate lock-scope fix.
	setupDeadline := time.Now().Add(5 * time.Second)
	workerReached := false
	for time.Now().Before(setupDeadline) {
		if collisionDownloadLockUsers(mgr, id) >= 2 || collisionCompletionOrRemovalCommitted(id) {
			workerReached = true
			break
		}
		time.Sleep(time.Millisecond)
	}
	if !workerReached {
		t.Fatalf("same-ID completion never reached the lifecycle worker while enqueue held the per-ID lock (lockUsers=%d status=%s ingress=%d/%d reliable=%d/%d)",
			collisionDownloadLockUsers(mgr, id), collisionDownloadStatus(id), len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
	}

	releaseGate()

	progressDeadline := time.Now().Add(5 * time.Second)
	var enqueueErr error
	enqueueReturned := false
	advanced := false
	for time.Now().Before(progressDeadline) && !(enqueueReturned && advanced) {
		if !enqueueReturned {
			select {
			case enqueueErr = <-enqueueDone:
				enqueueReturned = true
			default:
			}
		}
		if !advanced {
			advanced = collisionCompletionOrRemovalCommitted(id)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !enqueueReturned || !advanced {
		t.Fatalf("enqueue and same-ID EventComplete made no progress under saturated lifecycle ingress (enqueueReturned=%v advanced=%v status=%s); the per-ID lock and reliable lifecycle queue are deadlocked",
			enqueueReturned, advanced, collisionDownloadStatus(id))
	}
	if enqueueErr != nil {
		t.Fatalf("enqueue returned an error after making progress: %v", enqueueErr)
	}
}

// TestCollisionAskConcurrentSameURLAdmissionBlocked pins the atomic admission
// boundary for two simultaneous same-URL collision requests. The barrier holds
// the first request inside the inflight admission window before probe or
// destination reservation; the second must be rejected as an active duplicate
// instead of being coalesced or falling through to a destination collision.
func TestCollisionAskConcurrentSameURLAdmissionBlocked(t *testing.T) {
	root := setupEventStateDB(t)
	payload := []byte("concurrent active admission payload")

	releaseOrigin := make(chan struct{})
	var releaseOriginOnce sync.Once
	releaseOriginDownload := func() { releaseOriginOnce.Do(func() { close(releaseOrigin) }) }
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="concurrent-admission.bin"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			if r.Method != http.MethodHead {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			}
			return
		}
		<-releaseOrigin
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	requestURL := origin.URL + "/same-resource"

	progressCh := make(chan types.DownloadEvent, 32)
	pool := scheduler.New(progressCh, 1)
	mgr := NewLifecycleManager(pool, nil, config.DefaultSettings())

	started := make(chan struct{}, 2)
	releaseAdmission := make(chan struct{})
	var releaseAdmissionOnce sync.Once
	releaseAdmissionBarrier := func() { releaseAdmissionOnce.Do(func() { close(releaseAdmission) }) }
	mgr.inflightStartHook = func() {
		started <- struct{}{}
		<-releaseAdmission
	}

	var workers sync.WaitGroup
	t.Cleanup(func() {
		releaseAdmissionBarrier()
		releaseOriginDownload()
		if waitSurguiCollisionNamingWaitGroup(t, "same-policy enqueue goroutines", &workers, 10*time.Second) {
			mgr.inflightStartHook = nil
		}
		shutdownSurguiCollisionNamingManager(t, mgr)
		closeSurguiCollisionNamingTestServer(t, origin)
	})

	type enqueueResult struct {
		id       string
		filename string
		err      error
	}
	enqueue := func(filename string) enqueueResult {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		id, finalFilename, err := mgr.Enqueue(ctx, &DownloadRequest{
			URL:             requestURL,
			Filename:        filename,
			Path:            root,
			CollisionPolicy: "ask",
		})
		return enqueueResult{id: id, filename: finalFilename, err: err}
	}

	firstDone := make(chan enqueueResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		firstDone <- enqueue("first.bin")
	}()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("first collision request did not reach the inflight admission barrier")
	}

	secondDone := make(chan enqueueResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		secondDone <- enqueue("second.bin")
	}()

	var second enqueueResult
	secondReturned := false
	select {
	case second = <-secondDone:
		secondReturned = true
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("second collision request neither returned nor reached the admission barrier")
	}
	releaseAdmissionBarrier()

	var first enqueueResult
	select {
	case first = <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("first collision request did not finish after releasing the admission barrier")
	}
	if !secondReturned {
		select {
		case second = <-secondDone:
		case <-time.After(5 * time.Second):
			t.Fatal("second collision request did not finish after releasing the admission barrier")
		}
	}

	if first.err != nil || first.id == "" || first.filename != "first.bin" {
		t.Fatalf("first collision request = %#v, want queued first.bin", first)
	}
	if !errors.Is(second.err, types.ErrAlreadyActive) {
		t.Fatalf("second concurrent same-URL request = %#v, want errors.Is(err, types.ErrAlreadyActive)", second)
	}
	if second.id != "" || second.filename != "" {
		t.Fatalf("rejected concurrent request returned id=%q filename=%q, want empty", second.id, second.filename)
	}
	if _, err := os.Stat(filepath.Join(root, "second.bin") + types.IncompleteSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected concurrent request left a working reservation: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "second.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected concurrent request created a destination: %v", err)
	}

	active := pool.GetAll()
	if len(active) != 1 || active[0].URL != requestURL || active[0].Filename != "first.bin" {
		t.Fatalf("pool after concurrent admission = %#v, want only first.bin", active)
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list: %v", err)
	}
	if len(master.Downloads) != 1 ||
		master.Downloads[0].URL != requestURL ||
		master.Downloads[0].Filename != "first.bin" {
		t.Fatalf("master list after concurrent admission = %#v, want only first.bin", master.Downloads)
	}
}

// TestCollisionMixedPolicyConcurrentSameURLAdmissionBlocked holds a
// collision_policy=ask request inside its admission slot before pool handoff,
// then issues a legacy same-URL request. The legacy enqueue must not bypass the
// held admission and admit a second active/queued download for the same URL.
func TestCollisionMixedPolicyConcurrentSameURLAdmissionBlocked(t *testing.T) {
	root := setupEventStateDB(t)
	payload := []byte("concurrent mixed policy admission payload")

	releaseOrigin := make(chan struct{})
	var releaseOriginOnce sync.Once
	releaseOriginDownload := func() { releaseOriginOnce.Do(func() { close(releaseOrigin) }) }
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="mixed-policy.bin"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			if r.Method != http.MethodHead {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			}
			return
		}
		<-releaseOrigin
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	requestURL := origin.URL + "/same-resource"

	progressCh := make(chan types.DownloadEvent, 32)
	pool := scheduler.New(progressCh, 1)
	mgr := NewLifecycleManager(pool, nil, config.DefaultSettings())

	admissionStarted := make(chan struct{})
	releaseAdmission := make(chan struct{})
	var releaseAdmissionOnce sync.Once
	releaseAdmissionBarrier := func() { releaseAdmissionOnce.Do(func() { close(releaseAdmission) }) }
	var hookCalls atomic.Int32
	mgr.inflightStartHook = func() {
		if hookCalls.Add(1) == 1 {
			close(admissionStarted)
			<-releaseAdmission
		}
	}

	var workers sync.WaitGroup
	t.Cleanup(func() {
		releaseAdmissionBarrier()
		releaseOriginDownload()
		if waitSurguiCollisionNamingWaitGroup(t, "mixed-policy enqueue goroutines", &workers, 10*time.Second) {
			mgr.inflightStartHook = nil
		}
		shutdownSurguiCollisionNamingManager(t, mgr)
		closeSurguiCollisionNamingTestServer(t, origin)
	})

	type enqueueResult struct {
		id       string
		filename string
		err      error
	}
	enqueue := func(policy, filename string) enqueueResult {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		id, finalFilename, err := mgr.Enqueue(ctx, &DownloadRequest{
			URL:             requestURL,
			Filename:        filename,
			Path:            root,
			CollisionPolicy: policy,
		})
		return enqueueResult{id: id, filename: finalFilename, err: err}
	}

	firstDone := make(chan enqueueResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		firstDone <- enqueue("ask", "ask-first.bin")
	}()
	select {
	case <-admissionStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("collision request did not reach the held admission barrier")
	}

	secondDone := make(chan enqueueResult, 1)
	workers.Add(1)
	go func() {
		defer workers.Done()
		secondDone <- enqueue("", "legacy-second.bin")
	}()

	var second enqueueResult
	select {
	case second = <-secondDone:
	case <-time.After(5 * time.Second):
		t.Fatal("mixed-policy same-URL enqueue did not return while admission was held")
	}
	releaseAdmissionBarrier()

	var first enqueueResult
	select {
	case first = <-firstDone:
	case <-time.After(5 * time.Second):
		t.Fatal("held collision request did not finish after releasing admission")
	}

	if first.err != nil || first.id == "" || first.filename != "ask-first.bin" {
		t.Errorf("first collision request = %#v, want queued ask-first.bin", first)
	}
	if !errors.Is(second.err, types.ErrAlreadyActive) {
		t.Errorf("second legacy same-URL request = %#v, want errors.Is(err, types.ErrAlreadyActive)", second)
	}
	if second.id != "" || second.filename != "" {
		t.Errorf("rejected legacy same-URL request returned id=%q filename=%q, want empty", second.id, second.filename)
	}

	var sameURLPool []types.DownloadRecord
	for _, record := range pool.GetAll() {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(requestURL, "/") {
			sameURLPool = append(sameURLPool, record)
		}
	}
	if len(sameURLPool) != 1 || sameURLPool[0].ID != first.id {
		t.Errorf("mixed-policy concurrent same-URL admission left %d pool record(s) %#v, want only first id %q",
			len(sameURLPool), sameURLPool, first.id)
	}

	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list: %v", err)
	}
	var sameURLMaster []types.DownloadRecord
	for _, record := range master.Downloads {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(requestURL, "/") {
			sameURLMaster = append(sameURLMaster, record)
		}
	}
	if len(sameURLMaster) != 1 || sameURLMaster[0].ID != first.id {
		t.Errorf("mixed-policy concurrent same-URL admission left %d master record(s) %#v, want only first id %q",
			len(sameURLMaster), sameURLMaster, first.id)
	}

	secondPath := filepath.Join(root, "legacy-second.bin")
	if _, err := os.Stat(secondPath + types.IncompleteSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("second legacy same-URL request left a working reservation %s: %v", secondPath+types.IncompleteSuffix, err)
	}
	if _, err := os.Stat(secondPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("second legacy same-URL request created a destination %s: %v", secondPath, err)
	}
}

// TestCollisionAskFinalizingSameURLAdmissionBlocked holds the lifecycle
// finalization of a completed same-URL download after the scheduler has marked
// Done and removed its pool record but before the completed record is
// published. A second collision_policy=ask request for that URL must not be
// admitted/queued during that finalization window.
func TestCollisionAskFinalizingSameURLAdmissionBlocked(t *testing.T) {
	root := setupEventStateDB(t)
	const (
		firstFilename  = "finalizing-first.bin"
		secondFilename = "finalizing-second.bin"
	)
	payload := []byte("finalizing same URL admission payload")

	var actualTransfers atomic.Int32
	releaseSecond := make(chan struct{})
	var releaseSecondOnce sync.Once
	releaseSecondTransfer := func() { releaseSecondOnce.Do(func() { close(releaseSecond) }) }
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", `attachment; filename="`+firstFilename+`"`)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			if r.Method != http.MethodHead {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(payload)
			}
			return
		}
		if actualTransfers.Add(1) == 1 {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		select {
		case <-releaseSecond:
		case <-r.Context().Done():
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	requestURL := origin.URL + "/finalizing-same-url"

	bus := NewEventBus()
	core, cleanupCore := bus.SubscribeLifecycle()
	pool := scheduler.New(bus.InputCh, 1)
	settings := config.DefaultSettings()
	mgr := NewLifecycleManager(pool, bus, settings)
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()

	previousRename := renameArtifactNoReplace
	renameEntered := make(chan struct{})
	releaseRenameCh := make(chan struct{})
	var renameEnteredOnce sync.Once
	var releaseRenameOnce sync.Once
	releaseRename := func() { releaseRenameOnce.Do(func() { close(releaseRenameCh) }) }
	renameArtifactNoReplace = func(from, to string) error {
		if filepath.Base(to) == firstFilename {
			renameEnteredOnce.Do(func() { close(renameEntered) })
			<-releaseRenameCh
		}
		return previousRename(from, to)
	}

	enqueueCtx, cancelEnqueues := context.WithCancel(context.Background())
	var enqueues sync.WaitGroup
	t.Cleanup(func() {
		releaseRename()
		releaseSecondTransfer()
		cancelEnqueues()
		cleanupCore()
		workerStopped := waitSurguiCollisionNamingDone(t, "finalizing lifecycle worker", workerDone, 10*time.Second)
		enqueuesStopped := waitSurguiCollisionNamingWaitGroup(t, "finalizing enqueue goroutine", &enqueues, 10*time.Second)
		mgrStopped := shutdownSurguiCollisionNamingManager(t, mgr)
		busStopped := false
		if mgrStopped {
			busStopped = runSurguiCollisionNamingBounded(t, "event bus shutdown", bus.Shutdown)
		}
		closeSurguiCollisionNamingTestServer(t, origin)
		if workerStopped && enqueuesStopped && mgrStopped && busStopped {
			renameArtifactNoReplace = previousRename
		}
	})

	firstCtx, cancelFirst := context.WithTimeout(enqueueCtx, 10*time.Second)
	firstID, firstResolved, err := mgr.Enqueue(firstCtx, &DownloadRequest{
		URL:             requestURL,
		Filename:        firstFilename,
		Path:            root,
		CollisionPolicy: "ask",
	})
	cancelFirst()
	if err != nil {
		t.Fatalf("enqueue first finalizing download: %v", err)
	}
	if firstID == "" || firstResolved != firstFilename {
		t.Fatalf("first finalizing download = id %q filename %q, want non-empty id and %q", firstID, firstResolved, firstFilename)
	}

	select {
	case <-renameEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("finalizing download did not reach the lifecycle publication barrier")
	}

	windowDeadline := time.Now().Add(5 * time.Second)
	for {
		active := pool.GetAll()
		if len(active) == 0 && pool.IsFinalizing(firstID) {
			break
		}
		if !time.Now().Before(windowDeadline) {
			t.Fatalf("scheduler did not reach Done/removed pool window while finalization held: pool=%#v finalizing=%v status=%s",
				active, pool.IsFinalizing(firstID), collisionDownloadStatus(firstID))
		}
		time.Sleep(time.Millisecond)
	}

	finalPath := filepath.Join(root, firstFilename)
	workingPath := finalPath + types.IncompleteSuffix
	if got := collisionDownloadStatus(firstID); got == "completed" {
		t.Fatalf("lifecycle published completed before finalization barrier released: status=%s", got)
	}
	if _, err := os.Stat(finalPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("final destination exists before publication at barrier: %v", err)
	}
	if _, err := os.Stat(workingPath); err != nil {
		t.Fatalf("working file missing at finalization barrier: %v", err)
	}

	activeSnapshot := func() map[string]*types.DownloadRecord {
		active := make(map[string]*types.DownloadRecord)
		for _, cfg := range pool.GetAll() {
			c := cfg
			active[c.ID] = &c
		}
		return active
	}
	dup := CheckForDuplicate(requestURL, activeSnapshot)
	if dup == nil || !dup.IsActive {
		t.Errorf("finalizing same-URL download was not reported active by early CheckForDuplicate: result=%#v pool=%#v finalizing=%v status=%s",
			dup, pool.GetAll(), pool.IsFinalizing(firstID), collisionDownloadStatus(firstID))
	}

	type finalizingEnqueueResult struct {
		id       string
		filename string
		err      error
	}
	secondDone := make(chan finalizingEnqueueResult, 1)
	enqueues.Add(1)
	go func() {
		defer enqueues.Done()
		secondCtx, cancelSecond := context.WithTimeout(enqueueCtx, 10*time.Second)
		defer cancelSecond()
		id, filename, err := mgr.Enqueue(secondCtx, &DownloadRequest{
			URL:             requestURL,
			Filename:        secondFilename,
			Path:            root,
			CollisionPolicy: "ask",
		})
		secondDone <- finalizingEnqueueResult{id: id, filename: filename, err: err}
	}()
	var second finalizingEnqueueResult
	select {
	case second = <-secondDone:
	case <-time.After(10 * time.Second):
		t.Fatal("second same-URL enqueue did not return while first was finalizing")
	}
	if !errors.Is(second.err, types.ErrAlreadyActive) {
		t.Errorf("second same-URL collision enqueue while first finalizing = %#v, want errors.Is(err, types.ErrAlreadyActive)", second)
	}
	if second.id != "" || second.filename != "" {
		t.Errorf("rejected finalizing same-URL enqueue returned id=%q filename=%q, want empty", second.id, second.filename)
	}

	for _, record := range pool.GetAll() {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(requestURL, "/") && record.ID != firstID {
			t.Errorf("second same-URL download was admitted while first finalizing: %#v", record)
		}
	}
	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master list during finalization: %v", err)
	}
	for _, record := range master.Downloads {
		if strings.TrimRight(record.URL, "/") == strings.TrimRight(requestURL, "/") && record.ID != firstID {
			t.Errorf("second same-URL master record was created while first finalizing: %#v", record)
		}
	}
	secondPath := filepath.Join(root, secondFilename)
	if _, err := os.Stat(secondPath + types.IncompleteSuffix); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("second same-URL enqueue left working reservation %s: %v", secondPath+types.IncompleteSuffix, err)
	}
	if _, err := os.Stat(secondPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("second same-URL enqueue created destination %s: %v", secondPath, err)
	}

	releaseRename()
	completedDeadline := time.Now().Add(10 * time.Second)
	for collisionDownloadStatus(firstID) != "completed" {
		if !time.Now().Before(completedDeadline) {
			t.Fatalf("first download did not complete after releasing finalization barrier: status=%s", collisionDownloadStatus(firstID))
		}
		time.Sleep(5 * time.Millisecond)
	}
	completed, err := store.GetDownload(firstID)
	if err != nil || completed == nil || completed.URL != requestURL || completed.Status != "completed" {
		t.Errorf("completed first record = %#v (err=%v), want completed URL %q", completed, err, requestURL)
	}
	finalBytes, err := os.ReadFile(finalPath)
	if err != nil || !bytes.Equal(finalBytes, payload) {
		t.Errorf("completed first destination bytes = %q (err=%v), want %q", finalBytes, err, payload)
	}
	if _, err := os.Stat(workingPath); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("completed first download left working file %s: %v", workingPath, err)
	}
	dupCompleted := CheckForDuplicate(requestURL, activeSnapshot)
	if dupCompleted == nil || !dupCompleted.Exists || dupCompleted.IsActive {
		t.Errorf("completed history was not retained after finalization: %#v (status=%s)", dupCompleted, collisionDownloadStatus(firstID))
	}
}
