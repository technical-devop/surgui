package orchestrator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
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
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/SurgeDM/Surge/internal/config"
	"github.com/SurgeDM/Surge/internal/progress"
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

	mgr := newSurguiTestLifecycleWithWorker(t, nil, config.DefaultSettings())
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

	mgr := newSurguiTestLifecycleWithWorker(t, nil, config.DefaultSettings())
	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("cancel before completion: %v", err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
		t.Fatalf("Cancel did not durably retire the attempt identity: state=%q err=%v", state, err)
	}
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("cancel did not durably remove the cancelled record, status=%s", got)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != oldContents {
		t.Fatalf("target changed after cancellation: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("working artifact changed after cancellation: %q %v", data, err)
	}
	assertReplacementBackupsUnchanged(t, dir, backupSnapshot)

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
	if got := collisionDownloadStatus(id); got != "<deleted>" {
		t.Fatalf("late completion resurrected the cancelled record, status=%s", got)
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != oldContents {
		t.Fatalf("target changed after late completion: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || string(data) != newContents {
		t.Fatalf("record removal must retain the incomplete working bytes: %q %v", data, err)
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
	url := "https://example.invalid/removed-job"
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:       "removed-job",
		URL:      url,
		URLHash:  store.URLHash(url),
		Filename: "artifact.bin",
		DestPath: target,
		Status:   "downloading",
	}); err != nil {
		t.Fatalf("seed record: %v", err)
	}

	// An externally injected removal event without a registered pending
	// request has no per-attempt authorization and must be ignored fail-closed.
	dispatchLifecycleEvent(t, types.DownloadEvent{Type: types.EventRemoved, DownloadID: "removed-job"})
	if !replacementResumeAllowed("removed-job", policy) {
		t.Fatal("unauthorized removal event revoked the live authorization")
	}
	if record, err := store.GetDownload("removed-job"); err != nil || record == nil {
		t.Fatalf("unauthorized removal event deleted the record: %#v %v", record, err)
	}

	// An authorized cancellation revokes the authorization once and removes the
	// record durably. A repeated stale removal event remains a no-op.
	mgr := newSurguiTestLifecycleWithWorker(t, nil, config.DefaultSettings())
	if err := mgr.Cancel("removed-job"); err != nil {
		t.Fatalf("authorized cancel: %v", err)
	}
	if replacementResumeAllowed("removed-job", policy) {
		t.Fatal("authorized removal must revoke the live authorization")
	}
	if _, ok := claimReplacementAuthorization("removed-job", policy, target); ok {
		t.Fatal("removed authorization must not be claimable")
	}
	dispatchLifecycleEvent(t, types.DownloadEvent{Type: types.EventRemoved, DownloadID: "removed-job"})
	if record, err := store.GetDownload("removed-job"); err != nil || record != nil {
		t.Fatalf("stale removal resurrected/retained record: %#v %v", record, err)
	}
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
	seedSurguiAttemptResumeDetail(t, id, fixture.URL+"/artifact.bin", target, "artifact.bin", record.Status)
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

	mgr := newSurguiTestLifecycleWithWorker(t, nil, config.DefaultSettings())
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

	mgr := newSurguiTestLifecycleWithWorker(t, nil, config.DefaultSettings())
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
			go func() {
				for range core {
				}
			}()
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
			go func() {
				for range core {
				}
			}()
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

func setupSurguiAttemptRuntime(t *testing.T) (*LifecycleManager, *scheduler.Scheduler, *EventBus) {
	t.Helper()
	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, settings)
	core, cleanupCore := bus.SubscribeLifecycle()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		cleanupCore()
		pool.GracefulShutdown()
		bus.Shutdown()
		select {
		case <-workerDone:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		mgr.Shutdown()
	})
	return mgr, pool, bus
}

func newSurguiTestLifecycleWithWorker(t *testing.T, pool *scheduler.Scheduler, settings *config.Settings) *LifecycleManager {
	t.Helper()
	if settings == nil {
		settings = config.DefaultSettings()
	}
	cloned := settings.Clone()
	cloned.General.DownloadCompleteNotification.Value = false
	bus := NewEventBus()
	mgr := NewLifecycleManager(pool, bus, cloned)
	core, _ := bus.SubscribeLifecycle()
	done := make(chan struct{})
	go func() {
		defer close(done)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		bus.Shutdown()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Log("lifecycle worker did not stop before cleanup timeout")
		}
		mgr.Shutdown()
	})
	return mgr
}

func waitSurguiAttemptCondition(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !condition() {
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitSurguiAttemptStoredRecordAbsent(t *testing.T, id string) {
	t.Helper()
	waitSurguiAttemptCondition(t, "attempt record absent", func() bool {
		record, err := store.GetDownload(id)
		return err == nil && record == nil
	})
}

func waitSurguiAttemptIdentityState(t *testing.T, id, want string) {
	t.Helper()
	waitSurguiAttemptCondition(t, "attempt identity state "+want, func() bool {
		state, err := store.AttemptIdentityState(id)
		return err == nil && state == want
	})
}

func seedSurguiAttemptResumeDetail(t *testing.T, id, url, target, filename, status string) {
	t.Helper()
	if err := store.SaveStateWithOptions(url, target, &types.DownloadRecord{
		ID: id, URL: url, DestPath: target, Filename: filename, Status: status,
	}, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed resume detail for %s: %v", id, err)
	}
}

func waitSurguiAttemptFilePrefix(t *testing.T, path string, prefix []byte) []byte {
	t.Helper()
	var snapshot []byte
	waitSurguiAttemptCondition(t, "working file prefix", func() bool {
		data, err := os.ReadFile(path)
		if err != nil || len(data) < len(prefix) || !bytes.Equal(data[:len(prefix)], prefix) {
			return false
		}
		snapshot = append([]byte(nil), data...)
		return true
	})
	return snapshot
}

func TestSurguiAttemptActiveCancelSettlesAndSuppressesRetry(t *testing.T) {
	_ = setupEventStateDB(t)
	mgr, pool, bus := setupSurguiAttemptRuntime(t)

	const id = "surgui-attempt-active-cancel-retry"
	const filename = "surgui-attempt-active-cancel-retry.bin"
	payload := []byte("partial bytes before a retryable scheduler failure")
	prefix := payload[:12]
	var actualDownloads atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Range") != "" {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
			return
		}
		actualDownloads.Add(1)
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(prefix)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		if hijacker, ok := w.(http.Hijacker); ok {
			if conn, _, err := hijacker.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
	}))
	t.Cleanup(origin.Close)

	outcomeParked := make(chan struct{})
	releaseOutcome := make(chan struct{})
	var parkOnce sync.Once
	var releaseOnce sync.Once
	releaseParked := func() { releaseOnce.Do(func() { close(releaseOutcome) }) }
	t.Cleanup(releaseParked)
	pool.SetWorkerDoneHookForTest(func() {
		parkOnce.Do(func() {
			pool.SetWorkerDoneHookForTest(nil)
			close(outcomeParked)
			<-releaseOutcome
		})
	})
	t.Cleanup(func() { pool.SetWorkerDoneHookForTest(nil) })

	observer, stopObserver := bus.Subscribe()
	t.Cleanup(stopObserver)
	events := make(chan types.DownloadEvent, 64)
	go func() {
		for event := range observer {
			if event.DownloadID == id {
				select {
				case events <- event:
				default:
				}
			}
		}
	}()

	dir := t.TempDir()
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL:      origin.URL + "/retryable",
		Path:     dir,
		Filename: filename,
	}, id); err != nil {
		t.Fatalf("enqueue active retry attempt: %v", err)
	}
	select {
	case <-outcomeParked:
	case <-time.After(10 * time.Second):
		t.Fatal("worker never reached the post-download outcome barrier")
	}
	workingPath := filepath.Join(dir, filename) + types.IncompleteSuffix
	workingSnapshot := waitSurguiAttemptFilePrefix(t, workingPath, prefix)

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()
	waitSurguiAttemptCondition(t, "scheduler cancellation authority", func() bool {
		return pool.RemovalUnconfirmed(id)
	})
	select {
	case err := <-cancelDone:
		t.Fatalf("Cancel returned before worker outcome settlement: %v", err)
	default:
	}
	if state := mgr.attemptSnapshot(id).phase; state != attemptPhaseRetiring {
		t.Fatalf("attempt phase while cancel is parked = %v, want retiring", state)
	}
	if record, err := store.GetDownload(id); err != nil || record == nil {
		t.Fatalf("record vanished before cancellation settled: %+v %v", record, err)
	}
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL:      origin.URL + "/other-retry",
		Path:     t.TempDir(),
		Filename: "other-retry.bin",
	}, id); !errors.Is(err, types.ErrIDExists) {
		t.Fatalf("same-ID enqueue during unconfirmed cancellation = %v, want ErrIDExists", err)
	}
	if err := mgr.Resume(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
		t.Fatalf("resume during unconfirmed cancellation = %v, want ErrRemovalUnconfirmed", err)
	}

	releaseParked()
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel after settlement returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Cancel did not return after worker settlement")
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)

	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, workingSnapshot) {
		t.Fatalf("record removal changed or removed incomplete working file: %q %v", data, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, filename)); !os.IsNotExist(err) {
		t.Fatalf("cancelled retry published a final file: %v", err)
	}
	if !pool.RemovalSettled(id) {
		t.Fatal("scheduler did not report full removal settlement")
	}
	if all := pool.GetAll(); len(all) != 0 {
		t.Fatalf("cancelled attempt left pool entries: %#v", all)
	}

	queuedCount := 0
	removalSeen := false
	eventDeadline := time.After(5 * time.Second)
	for !removalSeen {
		select {
		case event := <-events:
			if event.Type == types.EventError || event.Type == types.EventComplete {
				t.Fatalf("cancelled attempt emitted terminal event %v", event.Type)
			}
			if event.Type == types.EventQueued {
				queuedCount++
			}
			if event.Type == types.EventRemoved {
				removalSeen = true
			}
		case <-eventDeadline:
			t.Fatal("never observed removal event for cancelled attempt")
		}
	}
	if queuedCount != 1 {
		t.Fatalf("cancelled attempt queued %d times, want 1 (retry suppressed)", queuedCount)
	}

	delayed := []types.DownloadEvent{
		{Type: types.EventQueued, DownloadID: id, URL: origin.URL + "/retryable", Filename: filename, DestPath: filepath.Join(dir, filename)},
		{Type: types.EventStarted, DownloadID: id, URL: origin.URL + "/retryable", Filename: filename, DestPath: filepath.Join(dir, filename)},
		{Type: types.EventPaused, DownloadID: id, URL: origin.URL + "/retryable", Filename: filename, DestPath: filepath.Join(dir, filename)},
		{Type: types.EventError, DownloadID: id, URL: origin.URL + "/retryable", Filename: filename, DestPath: filepath.Join(dir, filename), Err: errors.New("delayed stale failure")},
		{Type: types.EventComplete, DownloadID: id, Filename: filename, DestPath: filepath.Join(dir, filename)},
		{Type: types.EventRemoved, DownloadID: id, Filename: filename, DestPath: filepath.Join(dir, filename)},
	}
	for _, event := range delayed {
		if err := bus.Publish(event); err != nil {
			t.Fatalf("publish delayed stale event: %v", err)
		}
	}
	const barrierID = "surgui-attempt-cancel-delayed-barrier"
	const barrierURL = "https://example.invalid/delayed-barrier"
	if err := bus.Publish(types.DownloadEvent{
		Type:       types.EventQueued,
		DownloadID: barrierID,
		URL:        barrierURL,
		Filename:   "barrier.bin",
		DestPath:   filepath.Join(dir, "barrier.bin"),
	}); err != nil {
		t.Fatalf("publish delayed-event barrier: %v", err)
	}
	waitSurguiAttemptCondition(t, "delayed-event barrier persisted", func() bool {
		record, err := store.GetDownload(barrierID)
		return err == nil && record != nil
	})

	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("delayed stale event resurrected retired record: %#v %v", record, err)
	}
	if data, err := os.ReadFile(workingPath); err != nil || !bytes.Equal(data, workingSnapshot) {
		t.Fatalf("delayed stale event changed incomplete working bytes: %q %v", data, err)
	}
	if _, err := os.Lstat(filepath.Join(dir, filename)); !os.IsNotExist(err) {
		t.Fatalf("delayed stale completion published a final file: %v", err)
	}
	if got := actualDownloads.Load(); got != 1 {
		t.Fatalf("cancelled attempt issued %d origin downloads, want 1", got)
	}
}

func TestSurguiAttemptRemovalRetainsFilesAndRetriesFailedDelete(t *testing.T) {
	_ = setupEventStateDB(t)
	mgr, pool, _ := setupSurguiAttemptRuntime(t)

	const id = "surgui-attempt-delete-retry"
	const filename = "surgui-attempt-delete-retry.bin"
	const recordURL = "https://example.invalid/delete-retry"
	dir := t.TempDir()
	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	finalBytes := []byte("completed user file bytes must survive removal")
	partialBytes := []byte("incomplete file bytes must survive removal")
	if err := os.WriteFile(target, finalBytes, 0o600); err != nil {
		t.Fatalf("seed final file: %v", err)
	}
	if err := os.WriteFile(working, partialBytes, 0o600); err != nil {
		t.Fatalf("seed incomplete file: %v", err)
	}
	record := types.DownloadRecord{
		ID:         id,
		URL:        recordURL,
		URLHash:    store.URLHash(recordURL),
		Filename:   filename,
		OutputPath: dir,
		DestPath:   target,
		Status:     "error",
		Tasks:      []types.Task{{Offset: 0, Length: int64(len(partialBytes))}},
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed attempt record: %v", err)
	}
	if err := store.SaveStateWithOptions(recordURL, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed attempt detail state: %v", err)
	}

	firstDeleteAttempt := make(chan struct{})
	var deleteCalls atomic.Int32
	originalDelete := deleteAttemptRecordState
	t.Cleanup(func() { deleteAttemptRecordState = originalDelete })
	deleteAttemptRecordState = func(candidate string) error {
		if candidate == id && deleteCalls.Add(1) == 1 {
			close(firstDeleteAttempt)
			return errors.New("injected durable delete failure")
		}
		return originalDelete(candidate)
	}

	if err := mgr.Cancel(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
		t.Fatalf("cancel for failed delete = %v, want ErrRemovalUnconfirmed", err)
	}
	select {
	case <-firstDeleteAttempt:
	case <-time.After(10 * time.Second):
		t.Fatal("removal never attempted the durable record delete")
	}
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementPending)
	if current, err := store.GetDownload(id); err != nil || current == nil || current.Status != "error" {
		t.Fatalf("failed delete lost the pending record: %#v %v", current, err)
	}
	if data, err := os.ReadFile(target); err != nil || !bytes.Equal(data, finalBytes) {
		t.Fatalf("failed delete changed final user file: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partialBytes) {
		t.Fatalf("failed delete changed incomplete file: %q %v", data, err)
	}

	freshOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(freshOrigin.Close)
	otherDir := t.TempDir()
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL:      freshOrigin.URL + "/reuse",
		Path:     otherDir,
		Filename: "reuse.bin",
	}, id); !errors.Is(err, types.ErrIDExists) {
		t.Fatalf("pending-retirement ID reuse = %v, want ErrIDExists", err)
	}
	if entries, err := os.ReadDir(otherDir); err != nil || len(entries) != 0 {
		t.Fatalf("rejected pending-retirement reuse left artifacts: %v %v", entries, err)
	}
	if err := mgr.Resume(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
		t.Fatalf("resume of pending-retirement ID = %v, want ErrRemovalUnconfirmed", err)
	}

	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("retry cancel for failed delete: %v", err)
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if states, err := store.LoadStates([]string{id}); err != nil || states[id] != nil {
		t.Fatalf("removal retained detail resume state: %#v %v", states, err)
	}
	if data, err := os.ReadFile(target); err != nil || !bytes.Equal(data, finalBytes) {
		t.Fatalf("record removal changed final user file: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partialBytes) {
		t.Fatalf("record removal changed incomplete file: %q %v", data, err)
	}
	if !pool.RemovalSettled(id) || len(pool.GetAll()) != 0 {
		t.Fatalf("retry removal left scheduler state: settled=%v pool=%#v", pool.RemovalSettled(id), pool.GetAll())
	}
}

func TestSurguiAttemptResumeDeleteSerialized(t *testing.T) {
	root := setupEventStateDB(t)
	mgr, pool, _ := setupSurguiAttemptRuntime(t)

	const id = "surgui-attempt-resume-delete-race"
	const filename = "surgui-attempt-resume-delete-race.bin"
	dir := t.TempDir()
	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	partial := []byte("paused partial bytes must survive removal")
	if err := os.WriteFile(working, partial, 0o600); err != nil {
		t.Fatalf("seed paused working file: %v", err)
	}
	releaseDownload := make(chan struct{})
	var releaseOnce sync.Once
	releaseServer := func() { releaseOnce.Do(func() { close(releaseDownload) }) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-releaseDownload:
			w.Header().Set("Content-Length", strconv.Itoa(len(partial)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(partial)
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		releaseServer()
		closeSurguiCollisionNamingTestServer(t, server)
	})
	resumeURL := server.URL + "/resume-race"
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:         id,
		URL:        resumeURL,
		URLHash:    store.URLHash(resumeURL),
		Filename:   filename,
		OutputPath: dir,
		DestPath:   target,
		Status:     "paused",
		Downloaded: int64(len(partial)),
	}); err != nil {
		t.Fatalf("seed paused record: %v", err)
	}
	seedSurguiAttemptResumeDetail(t, id, resumeURL, target, filename, "paused")

	resumeEntered := make(chan struct{})
	releaseResume := make(chan struct{})
	var resumeOnce sync.Once
	var resumeReleaseOnce sync.Once
	releaseResumeGate := func() { resumeReleaseOnce.Do(func() { close(releaseResume) }) }
	t.Cleanup(releaseResumeGate)
	attemptResumeAfterCheckHook = func(candidate string) {
		if candidate != id {
			return
		}
		resumeOnce.Do(func() {
			close(resumeEntered)
			<-releaseResume
		})
	}
	t.Cleanup(func() { attemptResumeAfterCheckHook = nil })

	resumeDone := make(chan error, 1)
	go func() { resumeDone <- mgr.Resume(id) }()
	select {
	case <-resumeEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("resume never reached the post-check authority barrier")
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()
	waitSurguiAttemptCondition(t, "cancel waiting on resume authority", func() bool {
		return collisionDownloadLockUsers(mgr, id) >= 2
	})
	select {
	case err := <-cancelDone:
		t.Fatalf("Cancel overtook in-progress Resume: %v", err)
	default:
	}
	if record, err := store.GetDownload(id); err != nil || record == nil || record.Status != "paused" {
		t.Fatalf("record changed before resume dispatch: %#v %v", record, err)
	}
	if pool.GetStatus(id) != nil {
		t.Fatal("resume dispatched before releasing the authority barrier")
	}

	releaseResumeGate()
	select {
	case err := <-resumeDone:
		if err != nil {
			t.Fatalf("Resume after barrier returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Resume did not finish after releasing authority")
	}
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel after serialized Resume returned %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Cancel did not finish after serialized Resume")
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
		t.Fatalf("serialized remove changed incomplete file: %q %v", data, err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("serialized remove published final file: %v", err)
	}
	if !pool.RemovalSettled(id) || len(pool.GetAll()) != 0 {
		t.Fatalf("serialized remove left scheduler state: settled=%v pool=%#v", pool.RemovalSettled(id), pool.GetAll())
	}
	waitSurguiAttemptCondition(t, "manager removal state cleared", func() bool {
		return mgr.attemptSnapshot(id).phase == attemptPhaseNone
	})

	store.CloseDB()
	store.Configure(filepath.Join(root, "surge.db"))
	if err := mgr.Resume(id); !errors.Is(err, types.ErrNotFound) {
		t.Fatalf("stale resume of retired ID after restart = %v, want ErrNotFound", err)
	}
	if errs := mgr.ResumeBatch([]string{id}); len(errs) != 1 || !errors.Is(errs[0], types.ErrNotFound) {
		t.Fatalf("stale batch resume of retired ID after restart = %v, want ErrNotFound", errs)
	}
	if record, err := store.GetDownload(id); err != nil || record != nil {
		t.Fatalf("stale resume recreated retired record: %#v %v", record, err)
	}
	if len(pool.GetAll()) != 0 {
		t.Fatalf("stale resume queued retired attempt: %#v", pool.GetAll())
	}
}

func TestSurguiAttemptEnqueueIDRecheckUnderAuthority(t *testing.T) {
	_ = setupEventStateDB(t)
	mgr, pool, _ := setupSurguiAttemptRuntime(t)

	const (
		id       = "surgui-attempt-enqueue-recheck"
		filename = "fresh.bin"
	)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(origin.Close)

	dir := t.TempDir()
	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	var preRecheckBytes []byte
	var preRecheckErr error
	recheckEntered := make(chan struct{})
	releaseRecheck := make(chan struct{})
	var recheckOnce sync.Once
	var releaseOnce sync.Once
	releaseGate := func() { releaseOnce.Do(func() { close(releaseRecheck) }) }
	t.Cleanup(releaseGate)
	attemptBeforeAdmissionHook = func(candidate string) {
		if candidate != id {
			return
		}
		recheckOnce.Do(func() {
			preRecheckBytes, preRecheckErr = os.ReadFile(working)
			close(recheckEntered)
			<-releaseRecheck
		})
	}
	t.Cleanup(func() { attemptBeforeAdmissionHook = nil })

	type enqueueResult struct {
		id       string
		filename string
		err      error
	}
	enqueueDone := make(chan enqueueResult, 1)
	go func() {
		gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      origin.URL + "/fresh",
			Path:     dir,
			Filename: filename,
		}, id)
		enqueueDone <- enqueueResult{id: gotID, filename: gotFilename, err: err}
	}()
	select {
	case <-recheckEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("enqueue never reached the pre-admission recheck barrier")
	}
	existingURL := "https://example.invalid/already-persisted"
	existingDir := t.TempDir()
	existingPath := filepath.Join(existingDir, "existing.bin")
	if err := store.AddToMasterList(types.DownloadRecord{
		ID:         id,
		URL:        existingURL,
		URLHash:    store.URLHash(existingURL),
		Filename:   "existing.bin",
		OutputPath: existingDir,
		DestPath:   existingPath,
		Status:     "completed",
	}); err != nil {
		t.Fatalf("seed persisted identity during admission barrier: %v", err)
	}
	savedBefore, err := store.GetDownload(id)
	if err != nil || savedBefore == nil {
		t.Fatalf("read seeded persisted record during admission barrier: %#v %v", savedBefore, err)
	}
	releaseGate()
	select {
	case result := <-enqueueDone:
		if !errors.Is(result.err, types.ErrIDExists) {
			t.Fatalf("enqueue after persisted ID recheck = %v, want ErrIDExists", result.err)
		}
		var sanitized *sanitizedAdmissionError
		if !errors.As(result.err, &sanitized) {
			t.Fatalf("enqueue after persisted ID recheck error type = %T, want *sanitizedAdmissionError", result.err)
		}
		message := result.err.Error()
		if message != "download ID already exists; working reservation may require inspection" {
			t.Fatalf("post-reservation unavailable error = %q, want exact inspection message", message)
		}
		for _, sensitive := range []string{dir, target, working, existingDir, existingPath} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("post-reservation unavailable error leaked sensitive value %q in %q", sensitive, message)
			}
		}
		if result.id != "" || result.filename != "" {
			t.Fatalf("rejected enqueue returned id=%q filename=%q", result.id, result.filename)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("enqueue did not finish after recheck barrier")
	}
	if preRecheckErr != nil {
		t.Fatalf("capture pre-recheck working reservation bytes: %v", preRecheckErr)
	}
	if _, err := statRegularFile(working); err != nil {
		t.Fatalf("retained working reservation is not a regular file: %v", err)
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, preRecheckBytes) {
		t.Fatalf("retained working reservation bytes = %q (%v), want unchanged %q", data, err, preRecheckBytes)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected enqueue created final destination: %v", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read rejected enqueue destination directory: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != filename+types.IncompleteSuffix {
		t.Fatalf("rejected enqueue destination entries = %v, want only %s", entries, filename+types.IncompleteSuffix)
	}
	current, err := store.GetDownload(id)
	if err != nil || current == nil || current.URL != existingURL || current.Status != "completed" {
		t.Fatalf("recheck overwrote persisted record: %#v %v", current, err)
	}
	if !reflect.DeepEqual(current, savedBefore) {
		t.Fatalf("recheck changed persisted original record: got %#v want %#v", current, savedBefore)
	}
	if len(pool.GetAll()) != 0 {
		t.Fatalf("rejected enqueue entered pool: %#v", pool.GetAll())
	}
}

func TestSurguiAttemptStaleAdmissionStateFencesEnqueueID(t *testing.T) {
	origNotify := notify
	notify = func(title, message string) {}
	t.Cleanup(func() { notify = origNotify })

	root, err := os.MkdirTemp("", "surge-stale-admission-*")
	if err != nil {
		t.Fatalf("create stale admission root: %v", err)
	}
	stateDir := filepath.Join(root, "state")
	fixtureRoot := filepath.Join(root, "fixtures")

	var (
		origin          *httptest.Server
		bus             *EventBus
		pool            *scheduler.Scheduler
		mgr             *LifecycleManager
		cleanupCore     = func() {}
		workerDone      chan struct{}
		storeConfigured bool
	)
	t.Cleanup(func() {
		cleanupCore()
		workerStopped := true
		if workerDone != nil {
			workerStopped = waitSurguiCollisionNamingDone(t, "stale admission lifecycle worker", workerDone, 10*time.Second)
		}
		mgrStopped := shutdownSurguiCollisionNamingManager(t, mgr)
		schedulerStopped := true
		if pool != nil {
			schedulerStopped = runSurguiCollisionNamingBounded(t, "stale admission scheduler shutdown", pool.GracefulShutdown)
		}
		busStopped := true
		if bus != nil {
			busStopped = false
			if mgrStopped {
				busStopped = runSurguiCollisionNamingBounded(t, "stale admission event bus shutdown", bus.Shutdown)
			}
		}
		serverStopped := true
		if origin != nil {
			serverStopped = runSurguiCollisionNamingBounded(t, "stale admission test server close", origin.Close)
			if !serverStopped {
				origin.CloseClientConnections()
			}
		}
		if !workerStopped || !mgrStopped || !schedulerStopped || !busStopped || !serverStopped {
			t.Errorf("stale admission runtime cleanup incomplete; preserving state root %s and fixture root %s for explicit inspection", stateDir, fixtureRoot)
			return
		}
		if storeConfigured {
			store.CloseDB()
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove stale admission root %s: %v", root, err)
		}
	})

	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		t.Fatalf("create stale admission state root: %v", err)
	}
	stateDB := filepath.Join(stateDir, "surge.db")
	store.Configure(stateDB)
	storeConfigured = true

	const (
		intentID    = "surgui-attempt-stale-admission-intent"
		committedID = "surgui-attempt-stale-admission-committed"
		freshID     = "surgui-attempt-stale-admission-fresh"
		filename    = "stale-admission.bin"
	)
	if err := store.BeginAdmission(intentID); err != nil {
		t.Fatalf("begin intent-only admission state: %v", err)
	}
	if err := store.BeginAdmission(committedID); err != nil {
		t.Fatalf("begin committed admission state: %v", err)
	}
	if err := store.CommitAdmission(committedID); err != nil {
		t.Fatalf("commit admission state: %v", err)
	}
	if state, err := store.AdmissionState(intentID); err != nil || state != store.AdmissionIntent {
		t.Fatalf("seeded intent state = %q (%v), want %q", state, err, store.AdmissionIntent)
	}
	if state, err := store.AdmissionState(committedID); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("seeded committed state = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}

	store.CloseDB()
	store.Configure(stateDB)
	if state, err := store.AdmissionState(intentID); err != nil || state != store.AdmissionIntent {
		t.Fatalf("persisted intent state after reconfigure = %q (%v), want %q", state, err, store.AdmissionIntent)
	}
	if state, err := store.AdmissionState(committedID); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("persisted committed state after reconfigure = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}
	for _, id := range []string{intentID, committedID} {
		if unavailable, err := store.AttemptIDUnavailable(id); err != nil || unavailable {
			t.Fatalf("legacy availability for admission-only %s = %t (%v), want available", id, unavailable, err)
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record != nil {
			t.Fatalf("admission-only %s unexpectedly has master record %#v (%v)", id, record, err)
		}
	}

	intentExistingDir := filepath.Join(fixtureRoot, "intent-existing")
	intentWouldBeDir := filepath.Join(fixtureRoot, "intent-would-be")
	committedExistingDir := filepath.Join(fixtureRoot, "committed-existing")
	committedWouldBeDir := filepath.Join(fixtureRoot, "committed-would-be")
	freshDir := filepath.Join(fixtureRoot, "fresh-control")
	for _, dir := range []string{intentExistingDir, intentWouldBeDir, committedExistingDir, committedWouldBeDir, freshDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatalf("create stale admission fixture directory %s: %v", dir, err)
		}
	}

	var probeGets atomic.Int32
	var workerGets atomic.Int32
	payload := []byte("fresh admission control payload")
	origin = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("Range") != "" {
			probeGets.Add(1)
		} else {
			workerGets.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	bus = NewEventBus()
	pool = scheduler.New(bus.InputCh, 1)
	mgr = NewLifecycleManager(pool, bus, settings)
	core, cleanup := bus.SubscribeLifecycle()
	cleanupCore = cleanup
	workerDone = make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()

	type staleCase struct {
		id            string
		existingDir   string
		existingBytes []byte
		wouldBeDir    string
		wouldBeBytes  []byte
	}
	cases := []staleCase{
		{
			id:            intentID,
			existingDir:   intentExistingDir,
			existingBytes: []byte("existing intent working bytes must remain"),
			wouldBeDir:    intentWouldBeDir,
			wouldBeBytes:  []byte("would-be intent working bytes must remain"),
		},
		{
			id:            committedID,
			existingDir:   committedExistingDir,
			existingBytes: []byte("existing committed working bytes must remain"),
			wouldBeDir:    committedWouldBeDir,
			wouldBeBytes:  []byte("would-be committed working bytes must remain"),
		},
	}
	// The pre-existing working file is an unrelated filesystem sentinel, not a
	// durable master binding; stale admission IDs intentionally have no store
	// master record so the admission-only fence is what rejects enqueue.
	for _, tc := range cases {
		existingWorking := filepath.Join(tc.existingDir, filename) + types.IncompleteSuffix
		if err := os.WriteFile(existingWorking, tc.existingBytes, 0o600); err != nil {
			t.Fatalf("seed existing working bytes for %s: %v", tc.id, err)
		}
		wouldBeWorking := filepath.Join(tc.wouldBeDir, filename) + types.IncompleteSuffix
		if err := os.WriteFile(wouldBeWorking, tc.wouldBeBytes, 0o600); err != nil {
			t.Fatalf("seed would-be working bytes for %s: %v", tc.id, err)
		}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		probesBefore := probeGets.Load()
		gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
			URL:      origin.URL + "/" + tc.id,
			Path:     tc.wouldBeDir,
			Filename: filename,
		}, tc.id)
		cancel()
		if !errors.Is(err, types.ErrIDExists) {
			t.Fatalf("stale admission enqueue for %s = %q %q %v, want ErrIDExists", tc.id, gotID, gotFilename, err)
		}
		if gotID != "" || gotFilename != "" {
			t.Fatalf("rejected stale admission returned id=%q filename=%q", gotID, gotFilename)
		}
		if got := probeGets.Load(); got != probesBefore+1 {
			t.Fatalf("stale admission %s preflight GET count = %d, want %d", tc.id, got-probesBefore, 1)
		}
		if got := workerGets.Load(); got != 0 {
			t.Fatalf("stale admission %s started %d worker GETs", tc.id, got)
		}
		if data, err := os.ReadFile(existingWorking); err != nil || !bytes.Equal(data, tc.existingBytes) {
			t.Fatalf("stale admission %s changed existing working bytes: %q %v", tc.id, data, err)
		}
		if data, err := os.ReadFile(wouldBeWorking); err != nil || !bytes.Equal(data, tc.wouldBeBytes) {
			t.Fatalf("stale admission %s changed would-be working bytes: %q %v", tc.id, data, err)
		}
		if entries, err := os.ReadDir(tc.wouldBeDir); err != nil || len(entries) != 1 || entries[0].Name() != filename+types.IncompleteSuffix {
			t.Fatalf("stale admission %s changed destination entries: %v %v", tc.id, entries, err)
		}
	}
	if state, err := store.AdmissionState(intentID); err != nil || state != store.AdmissionIntent {
		t.Fatalf("intent state after rejected enqueue = %q (%v), want %q", state, err, store.AdmissionIntent)
	}
	if state, err := store.AdmissionState(committedID); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("committed state after rejected enqueue = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
		URL:      origin.URL + "/fresh-control",
		Path:     freshDir,
		Filename: "fresh-control.bin",
	}, freshID)
	if err != nil {
		t.Fatalf("fresh unrelated ID enqueue: %v", err)
	}
	if gotID != freshID || gotFilename != "fresh-control.bin" {
		t.Fatalf("fresh unrelated ID enqueue = %q %q, want %q %q", gotID, gotFilename, freshID, "fresh-control.bin")
	}
	waitSurguiAttemptCondition(t, "fresh admission control completed", func() bool {
		record, err := store.GetDownload(freshID)
		return err == nil && record != nil && record.Status == "completed"
	})
	if data, err := os.ReadFile(filepath.Join(freshDir, "fresh-control.bin")); err != nil || !bytes.Equal(data, payload) {
		t.Fatalf("fresh admission control bytes = %q (%v), want %q", data, err, payload)
	}
	if state, err := store.AdmissionState(freshID); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("fresh admission control state = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}
}

func TestSurguiAttemptPostReservationUnavailableRetainsSubstitutedReservation(t *testing.T) {
	root := setupEventStateDB(t)
	const (
		id       = "surgui-attempt-post-reservation-unavailable"
		filename = "post-reservation-unavailable.bin"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	unrelatedPath := filepath.Join(dir, "unrelated-user.bin")
	unrelatedBytes := []byte("unrelated user bytes must remain")
	if err := os.WriteFile(unrelatedPath, unrelatedBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated user bytes: %v", err)
	}
	syntheticBytes := []byte("synthetic substituted reservation bytes must remain exact")
	swapDir := t.TempDir()
	syntheticSource := filepath.Join(swapDir, "synthetic-substitute.bin")
	if err := os.WriteFile(syntheticSource, syntheticBytes, 0o600); err != nil {
		t.Fatalf("seed synthetic substitute: %v", err)
	}

	var probeGets atomic.Int32
	var workerGets atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("Range") != "" {
			probeGets.Add(1)
		} else {
			workerGets.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
	}))

	previousBeforeAdmission := attemptBeforeAdmissionHook
	var hookCalls atomic.Int32
	attemptBeforeAdmissionHook = func(candidate string) {
		if candidate != id {
			return
		}
		hookCalls.Add(1)
		if info, err := os.Lstat(working); err != nil || !info.Mode().IsRegular() {
			t.Errorf("reservation before swap = %v (%v), want regular working file", info, err)
			return
		}
		if err := store.BeginAdmission(id); err != nil {
			t.Errorf("create admission intent under fixture: %v", err)
			return
		}
		if err := os.Remove(working); err != nil {
			t.Errorf("remove original reservation before swap: %v", err)
			return
		}
		if err := os.Rename(syntheticSource, working); err != nil {
			t.Errorf("swap synthetic file onto reservation path: %v", err)
		}
	}

	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr := NewLifecycleManager(pool, bus, settings)
	core, cleanupCore := bus.SubscribeLifecycle()
	workerDone := make(chan struct{})
	go func() {
		defer close(workerDone)
		mgr.StartEventWorker(core)
	}()
	t.Cleanup(func() {
		cleanupCore()
		workerStopped := waitSurguiCollisionNamingDone(t, "post-reservation lifecycle worker", workerDone, 10*time.Second)
		mgrStopped := shutdownSurguiCollisionNamingManager(t, mgr)
		busStopped := false
		if mgrStopped {
			busStopped = runSurguiCollisionNamingBounded(t, "post-reservation event bus shutdown", bus.Shutdown)
		}
		closeSurguiCollisionNamingTestServer(t, origin)
		if !workerStopped || !mgrStopped || !busStopped {
			t.Error("post-reservation runtime cleanup incomplete; leaving global hook and test roots for explicit inspection")
			return
		}
		attemptBeforeAdmissionHook = previousBeforeAdmission
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
		URL:      origin.URL + "/post-reservation-unavailable",
		Path:     dir,
		Filename: filename,
	}, id)
	if err == nil {
		t.Fatal("EnqueueWithID succeeded despite post-reservation ID becoming unavailable")
	}
	if gotID != "" || gotFilename != "" {
		t.Fatalf("failed enqueue returned id=%q filename=%q, want empty", gotID, gotFilename)
	}
	if calls := hookCalls.Load(); calls != 1 {
		t.Fatalf("pre-admission hook calls = %d, want exactly 1", calls)
	}
	if got := probeGets.Load(); got != 1 {
		t.Fatalf("post-reservation unavailable preflight GET count = %d, want 1", got)
	}
	if !errors.Is(err, types.ErrIDExists) {
		t.Fatalf("post-reservation unavailable error = %v, want ErrIDExists", err)
	}
	var sanitized *sanitizedAdmissionError
	if !errors.As(err, &sanitized) {
		t.Fatalf("post-reservation unavailable error type = %T, want *sanitizedAdmissionError", err)
	}
	message := err.Error()
	if message != "download ID already exists; working reservation may require inspection" {
		t.Fatalf("post-reservation unavailable error = %q, want exact inspection message", message)
	}
	for _, sensitive := range []string{dir, target, working, swapDir, syntheticSource, "synthetic"} {
		if strings.Contains(message, sensitive) {
			t.Fatalf("post-reservation unavailable error leaked sensitive value %q in %q", sensitive, message)
		}
	}
	if info, statErr := os.Lstat(working); statErr != nil || !info.Mode().IsRegular() {
		t.Fatalf("substituted synthetic reservation was unlinked or replaced: %v %v", info, statErr)
	}
	if data, readErr := os.ReadFile(working); readErr != nil || !bytes.Equal(data, syntheticBytes) {
		t.Fatalf("substituted synthetic reservation bytes changed or missing: %q %v", data, readErr)
	}
	if data, readErr := os.ReadFile(unrelatedPath); readErr != nil || !bytes.Equal(data, unrelatedBytes) {
		t.Fatalf("unrelated user bytes changed or missing: %q %v", data, readErr)
	}
	if _, statErr := os.Lstat(target); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed enqueue created final destination: %v", statErr)
	}
	entries, readErr := os.ReadDir(dir)
	if readErr != nil || len(entries) != 2 {
		t.Fatalf("failed enqueue changed destination entries: %v %v", entries, readErr)
	}
	seenUnrelated, seenReplacement := false, false
	for _, entry := range entries {
		switch entry.Name() {
		case "unrelated-user.bin":
			seenUnrelated = true
		case filename + types.IncompleteSuffix:
			seenReplacement = true
		}
	}
	if !seenUnrelated || !seenReplacement {
		t.Fatalf("destination entries = %v, want unrelated file and retained synthetic reservation", entries)
	}
	if state, stateErr := store.AdmissionState(id); stateErr != nil || state != store.AdmissionIntent {
		t.Fatalf("admission state after rejection = %q (%v), want %q", state, stateErr, store.AdmissionIntent)
	}
	if record, readErr := store.GetDownload(id); readErr != nil || record != nil {
		t.Fatalf("failed enqueue persisted target record: %#v %v", record, readErr)
	}
	if _, statErr := os.Lstat(filepath.Join(root, "details", id+".gob")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("failed enqueue persisted target detail: %v", statErr)
	}
	if status := pool.GetStatus(id); status != nil {
		t.Fatalf("failed enqueue entered scheduler status: %#v", status)
	}
	if all := pool.GetAll(); len(all) != 0 {
		t.Fatalf("failed enqueue entered scheduler: %#v", all)
	}
	if got := workerGets.Load(); got != 0 {
		t.Fatalf("failed enqueue started %d worker GETs", got)
	}
}

func TestSurguiAttemptAdmissionStateCheckPreservesInjectedSentinel(t *testing.T) {
	root := setupEventStateDB(t)
	const (
		id       = "surgui-attempt-admission-state-check-sentinel"
		filename = "admission-state-check-sentinel.bin"
	)
	if err := store.BeginAdmission(id); err != nil {
		t.Fatalf("seed admission state for sentinel check: %v", err)
	}
	sentinel := errors.New("SURGUI_SENSITIVE_INJECTED_SYNC_SENTINEL_5d1e")
	sensitivePath := filepath.Join(root, "private-state-dir", sentinel.Error()+".gob")
	admissionPath := filepath.Join(root, "admission-commit.gob")
	var syncHookCalls atomic.Int32
	restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
		if syncPath != admissionPath {
			return real(syncPath)
		}
		syncHookCalls.Add(1)
		return fmt.Errorf("%w at %s", sentinel, sensitivePath)
	})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))

	var mgr *LifecycleManager
	t.Cleanup(func() {
		mgrStopped := true
		if mgr != nil {
			mgrStopped = shutdownSurguiCollisionNamingManager(t, mgr)
		}
		closeSurguiCollisionNamingTestServer(t, origin)
		if !mgrStopped {
			t.Error("scheduler workers still live; leaving global store hook installed")
			return
		}
		if restoreHook != nil {
			restoreHook()
			restoreHook = nil
		}
	})

	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr = NewLifecycleManager(pool, bus, settings)

	dir := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
		URL:      origin.URL + "/admission-state-check-sentinel",
		Path:     dir,
		Filename: filename,
	}, id)
	if err == nil {
		t.Fatal("EnqueueWithID succeeded despite injected non-parent-sync sentinel failure")
	}
	if gotID != "" || gotFilename != "" {
		t.Fatalf("failed enqueue returned id=%q filename=%q, want empty", gotID, gotFilename)
	}
	if calls := syncHookCalls.Load(); calls != 1 {
		t.Fatalf("admission state sync hook calls = %d, want exactly 1", calls)
	}
	if !errors.Is(err, sentinel) {
		t.Fatalf("admission state check error lost exact injected sentinel via errors.Is: %v", err)
	}
	if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
		!errors.Is(err, store.ErrParentSyncUncertain) ||
		!store.IsAdmissionOutcomeUnknown(err) {
		t.Fatalf("admission state check error lost structured classification: %v", err)
	}
	var sanitized *sanitizedAdmissionError
	if !errors.As(err, &sanitized) {
		t.Fatalf("admission state check error type = %T, want *sanitizedAdmissionError", err)
	}
	message := err.Error()
	if message != "unable to check download admission state" {
		t.Fatalf("admission state check error = %q, want exact generic message", message)
	}
	for _, sensitive := range []string{sentinel.Error(), sensitivePath, root, admissionPath, "injected"} {
		if strings.Contains(message, sensitive) {
			t.Fatalf("admission state check error leaked sensitive value %q in %q", sensitive, message)
		}
	}
	if errors.Unwrap(err) == nil {
		t.Fatal("sanitized admission failure did not preserve a structured cause")
	}
	if entries, readErr := os.ReadDir(dir); readErr != nil || len(entries) != 0 {
		t.Fatalf("admission state check failure left destination artifacts: %v %v", entries, readErr)
	}
	if status := pool.GetStatus(id); status != nil {
		t.Fatalf("admission state check failure entered scheduler: %#v", status)
	}
}

func TestSurguiAttemptAdmissionStateCheckErrorSanitized(t *testing.T) {
	t.Run("no_reservation_first_check", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-admission-state-check-first"
			filename = "admission-state-check-first.bin"
		)
		if err := store.BeginAdmission(id); err != nil {
			t.Fatalf("seed admission state for first check: %v", err)
		}
		const sentinel = "SURGUI_SENSITIVE_ADMISSION_STATE_CHECK_FIRST_SENTINEL_3a7c"
		sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
		admissionPath := filepath.Join(root, "admission-commit.gob")
		var syncHookCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			syncHookCalls.Add(1)
			return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, sentinel, sensitivePath)
		})
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("x"))
			}
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global store hook installed")
				return
			}
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		dir := t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
			URL:      origin.URL + "/admission-state-check-first",
			Path:     dir,
			Filename: filename,
		}, id)
		if err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected admission state check failure")
		}
		if gotID != "" || gotFilename != "" {
			t.Fatalf("failed enqueue returned id=%q filename=%q", gotID, gotFilename)
		}
		if calls := syncHookCalls.Load(); calls != 1 {
			t.Fatalf("admission state sync hook calls = %d, want exactly 1", calls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("admission state check error lost structured classification: %v", err)
		}
		var sanitized *sanitizedAdmissionError
		if !errors.As(err, &sanitized) {
			t.Fatalf("admission state check error type = %T, want *sanitizedAdmissionError", err)
		}
		message := err.Error()
		if message != "unable to check download admission state" {
			t.Fatalf("admission state check error = %q, want exact generic message", message)
		}
		for _, sensitive := range []string{sentinel, sensitivePath, root, admissionPath, "injected"} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("admission state check error leaked sensitive value %q in %q", sensitive, message)
			}
		}
		if strings.Contains(message, "reservation") || strings.Contains(message, "retained") {
			t.Fatalf("admission state check error claimed reservation state without a reservation: %q", message)
		}
		if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
			t.Fatalf("first admission state check failure left destination artifacts: %v %v", entries, err)
		}
		if status := pool.GetStatus(id); status != nil {
			t.Fatalf("first admission state check failure entered scheduler: %#v", status)
		}
	})

	t.Run("reservation_created_second_check", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-admission-state-check-second"
			filename = "admission-state-check-second.bin"
		)
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		reservationBytes := []byte("reservation bytes must survive second admission state check failure")
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("x"))
			}
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		admissionPath := filepath.Join(root, "admission-commit.gob")
		const sentinel = "SURGUI_SENSITIVE_ADMISSION_STATE_CHECK_SECOND_SENTINEL_8e2f"
		sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
		var syncHookCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			if syncHookCalls.Add(1) == 2 {
				return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, sentinel, sensitivePath)
			}
			return real(syncPath)
		})
		previousBeforeAdmission := attemptBeforeAdmissionHook
		var beforeAdmissionCalls atomic.Int32
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			beforeAdmissionCalls.Add(1)
			if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
				t.Errorf("seed reservation bytes before second admission state check: %v", err)
			}
			if err := store.BeginAdmission(id); err != nil {
				t.Errorf("seed admission state before second admission state check: %v", err)
			}
		}
		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global test hooks installed")
				return
			}
			attemptBeforeAdmissionHook = previousBeforeAdmission
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
			URL:      origin.URL + "/admission-state-check-second",
			Path:     dir,
			Filename: filename,
		}, id)
		if err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected second admission state check failure")
		}
		if gotID != "" || gotFilename != "" {
			t.Fatalf("failed enqueue returned id=%q filename=%q", gotID, gotFilename)
		}
		if calls := beforeAdmissionCalls.Load(); calls != 1 {
			t.Fatalf("pre-admission hook calls = %d, want exactly 1", calls)
		}
		if calls := syncHookCalls.Load(); calls != 2 {
			t.Fatalf("admission state sync hook calls = %d, want exactly 2", calls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("second admission state check error lost structured classification: %v", err)
		}
		var sanitized *sanitizedAdmissionError
		if !errors.As(err, &sanitized) {
			t.Fatalf("second admission state check error type = %T, want *sanitizedAdmissionError", err)
		}
		message := err.Error()
		if message != "unable to check download admission state; working reservation may require inspection" {
			t.Fatalf("second admission state check error = %q, want exact inspection message", message)
		}
		for _, sensitive := range []string{sentinel, sensitivePath, root, admissionPath, working, target, "injected"} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("second admission state check error leaked sensitive value %q in %q", sensitive, message)
			}
		}
		if info, statErr := os.Lstat(working); statErr != nil || !info.Mode().IsRegular() {
			t.Fatalf("second admission state check failure removed or replaced working reservation: %v %v", info, statErr)
		}
		if data, readErr := os.ReadFile(working); readErr != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("second admission state check failure changed reservation bytes: %q %v", data, readErr)
		}
		if _, statErr := os.Lstat(target); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("second admission state check failure created final destination: %v", statErr)
		}
		if entries, readErr := os.ReadDir(dir); readErr != nil || len(entries) != 1 || entries[0].Name() != filename+types.IncompleteSuffix {
			t.Fatalf("second admission state check failure changed destination artifacts: %v %v", entries, readErr)
		}
		if record, readErr := store.GetDownload(id); readErr != nil || record != nil {
			t.Fatalf("second admission state check failure persisted target record: %#v %v", record, readErr)
		}
		if _, statErr := os.Lstat(filepath.Join(root, "details", id+".gob")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("second admission state check failure persisted target detail: %v", statErr)
		}
		if status := pool.GetStatus(id); status != nil {
			t.Fatalf("second admission state check failure entered scheduler: %#v", status)
		}
	})
}

func TestSurguiAttemptEnqueueIntentFailureAbortsBeforeMetadata(t *testing.T) {
	t.Run("aborts_before_metadata", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-enqueue-intent-failure"
			keepID   = "surgui-attempt-unrelated-keep"
			filename = "intent-failure.bin"
		)
		keepURL := "https://example.invalid/unrelated-keep"
		keepDir := t.TempDir()
		keepPath := filepath.Join(keepDir, "keep.bin")
		keepWorking := keepPath + types.IncompleteSuffix
		keepFinalBytes := []byte("unrelated completed bytes must remain")
		keepWorkingBytes := []byte("unrelated working bytes must remain")
		if err := os.WriteFile(keepPath, keepFinalBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated final bytes: %v", err)
		}
		if err := os.WriteFile(keepWorking, keepWorkingBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated working bytes: %v", err)
		}
		keep := types.DownloadRecord{
			ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL),
			Filename: "keep.bin", OutputPath: keepDir, DestPath: keepPath, Status: "paused",
		}
		if err := store.AddToMasterList(keep); err != nil {
			t.Fatalf("seed unrelated master record: %v", err)
		}
		if err := store.SaveStateWithOptions(keepURL, keepPath, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed unrelated detail record: %v", err)
		}

		targetDir := t.TempDir()
		userPath := filepath.Join(targetDir, "unrelated-user.bin")
		userBytes := []byte("unrelated target directory user bytes")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		var probeGets atomic.Int32
		var extraGets atomic.Int32
		probeFired := make(chan struct{})
		var probeOnce sync.Once
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			if probeGets.Add(1) == 1 {
				probeOnce.Do(func() { close(probeFired) })
			} else {
				extraGets.Add(1)
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("x"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		admissionPath := filepath.Join(root, "admission-commit.gob")
		var intentFailureCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			intentFailureCalls.Add(1)
			return fmt.Errorf("%w: injected admission intent storage failure", store.ErrParentSyncUncertain)
		})
		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global store hook installed")
				return
			}
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      origin.URL + "/intent-failure",
			Path:     targetDir,
			Filename: filename,
			Headers:  map[string]string{"Authorization": "Bearer intent-failure-test"},
		}, id)
		if err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected admission intent failure")
		}
		if gotID != "" || gotFilename != "" {
			t.Fatalf("failed enqueue returned id=%q filename=%q", gotID, gotFilename)
		}
		if calls := intentFailureCalls.Load(); calls != 1 {
			t.Fatalf("injected admission intent failure calls = %d, want 1", calls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("intent failure error = %v, want admission-outcome-unknown + parent-sync-uncertain", err)
		}
		if got, want := err.Error(), "download admission outcome is unknown; working reservation was retained"; got != want {
			t.Fatalf("intent failure error = %q, want %q", got, want)
		}
		select {
		case <-probeFired:
		case <-time.After(10 * time.Second):
			t.Fatal("pre-enqueue probe GET never fired")
		}
		probeBaseline := probeGets.Load()
		if probeBaseline != 1 {
			t.Fatalf("completed probe GET baseline = %d, want exactly 1", probeBaseline)
		}
		if status := pool.GetStatus(id); status != nil {
			t.Fatalf("intent failure entered scheduler status: %#v", status)
		}
		if all := pool.GetAll(); len(all) != 0 {
			t.Fatalf("intent failure entered scheduler: %#v", all)
		}
		if count := pool.ActiveCount(); count != 0 {
			t.Fatalf("intent failure left %d active scheduler workers", count)
		}
		if !shutdownSurguiCollisionNamingManager(t, mgr) {
			t.Fatal("scheduler workers did not complete after intent failure")
		}
		if got := probeGets.Load(); got != probeBaseline {
			t.Fatalf("intent failure started %d subsequent GETs (total=%d baseline=%d)", got-probeBaseline, got, probeBaseline)
		}
		if got := extraGets.Load(); got != 0 {
			t.Fatalf("intent failure started %d subsequent GETs", got)
		}

		workingPath := filepath.Join(targetDir, filename) + types.IncompleteSuffix
		if info, statErr := os.Lstat(workingPath); statErr != nil || !info.Mode().IsRegular() {
			t.Fatalf("failed enqueue did not retain working reservation: %v %v", info, statErr)
		}
		if _, statErr := os.Stat(filepath.Join(targetDir, filename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("failed enqueue created final destination: %v", statErr)
		}
		entries, err := os.ReadDir(targetDir)
		if err != nil || len(entries) != 2 {
			t.Fatalf("failed enqueue changed target directory entries: %v %v", entries, err)
		}
		seenUser, seenReservation := false, false
		for _, entry := range entries {
			switch entry.Name() {
			case "unrelated-user.bin":
				seenUser = true
			case filename + types.IncompleteSuffix:
				seenReservation = true
			}
		}
		if !seenUser || !seenReservation {
			t.Fatalf("failed enqueue target directory entries = %v, want unrelated user file and retained reservation", entries)
		}

		master, err := store.LoadMasterList()
		if err != nil {
			t.Fatalf("load master after intent failure: %v", err)
		}
		foundTarget, foundKeep := false, false
		for _, record := range master.Downloads {
			if record.ID == id {
				foundTarget = true
			}
			if record.ID == keepID && record.URL == keep.URL && record.URLHash == keep.URLHash &&
				record.Filename == keep.Filename && record.DestPath == keep.DestPath && record.Status == keep.Status {
				foundKeep = true
			}
		}
		if foundTarget {
			t.Fatal("intent failure left a master record")
		}
		if !foundKeep {
			t.Fatalf("intent failure changed unrelated master record: %#v", master.Downloads)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		if _, statErr := os.Lstat(detailPath); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("intent failure left target detail row: %v", statErr)
		}
		states, err := store.LoadStates([]string{id, keepID})
		if err != nil {
			t.Fatalf("load detail rows after intent failure: %v", err)
		}
		if states[id] != nil {
			t.Fatalf("intent failure left target detail state: %#v", states[id])
		}
		if state := states[keepID]; state == nil || state.URL != keep.URL || state.DestPath != keep.DestPath {
			t.Fatalf("intent failure changed unrelated detail state: %#v", state)
		}

		if data, err := os.ReadFile(keepPath); err != nil || !bytes.Equal(data, keepFinalBytes) {
			t.Fatalf("unrelated final bytes changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(keepWorking); err != nil || !bytes.Equal(data, keepWorkingBytes) {
			t.Fatalf("unrelated working bytes changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("unrelated target user bytes changed: %q %v", data, err)
		}
	})

	t.Run("error_redacted_through_enqueue_caller", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-enqueue-intent-redaction"
			filename = "intent-redaction.bin"
		)
		dir := t.TempDir()
		const sentinel = "SURGUI_SENSITIVE_ADMISSION_STATE_SENTINEL_7f3a"
		sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("x"))
			}
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		admissionPath := filepath.Join(root, "admission-commit.gob")
		var intentFailureCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			intentFailureCalls.Add(1)
			return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, sentinel, sensitivePath)
		})
		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global store hook installed")
				return
			}
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		_, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      origin.URL + "/intent-redaction",
			Path:     dir,
			Filename: filename,
		}, id)
		if err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected admission intent failure")
		}
		if calls := intentFailureCalls.Load(); calls != 1 {
			t.Fatalf("injected admission intent failure calls = %d, want 1", calls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("redacted intent failure lost structured classification: %v", err)
		}
		message := err.Error()
		if message != "download admission outcome is unknown; working reservation was retained" {
			t.Fatalf("redacted intent failure message = %q, want exact sanitized admission result", message)
		}
		for _, sensitive := range []string{sentinel, sensitivePath, root, "injected admission"} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("admission failure leaked sensitive value %q in %q", sensitive, message)
			}
		}
		if errors.Unwrap(err) == nil {
			t.Fatal("sanitized admission failure did not preserve a structured cause")
		}
		workingPath := filepath.Join(dir, filename) + types.IncompleteSuffix
		if info, statErr := os.Lstat(workingPath); statErr != nil || !info.Mode().IsRegular() {
			t.Fatalf("redacted intent failure did not retain working reservation: %v %v", info, statErr)
		}
		if _, statErr := os.Lstat(filepath.Join(dir, filename)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("redacted intent failure created final destination: %v", statErr)
		}
		if entries, readErr := os.ReadDir(dir); readErr != nil || len(entries) != 1 || entries[0].Name() != filename+types.IncompleteSuffix {
			t.Fatalf("redacted intent failure changed destination artifacts: %v %v", entries, readErr)
		}
	})

	t.Run("reservation_bytes_preserved_without_cleanup", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-enqueue-intent-reservation-preserved"
			filename = "intent-reservation-preserved.bin"
		)
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		reservationBytes := []byte("reserved working bytes must survive intent failure")
		userPath := filepath.Join(dir, "unrelated-user.bin")
		userBytes := []byte("unrelated target user bytes must survive")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		var probeGets atomic.Int32
		probeFired := make(chan struct{})
		var probeOnce sync.Once
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			if probeGets.Add(1) == 1 {
				probeOnce.Do(func() { close(probeFired) })
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("x"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		previousBeforeAdmission := attemptBeforeAdmissionHook
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
				t.Errorf("seed reservation bytes: %v", err)
			}
		}

		admissionPath := filepath.Join(root, "admission-commit.gob")
		const sentinel = "SURGUI_SENSITIVE_RESERVATION_STATE_SENTINEL_4b91"
		sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
		var intentFailureCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			intentFailureCalls.Add(1)
			return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, sentinel, sensitivePath)
		})
		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global test hooks installed")
				return
			}
			attemptBeforeAdmissionHook = previousBeforeAdmission
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      origin.URL + "/intent-reservation-preserved",
			Path:     dir,
			Filename: filename,
		}, id)
		if err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected admission intent failure")
		}
		if gotID != "" || gotFilename != "" {
			t.Fatalf("failed enqueue returned id=%q filename=%q", gotID, gotFilename)
		}
		if calls := intentFailureCalls.Load(); calls != 1 {
			t.Fatalf("injected admission intent failure calls = %d, want 1", calls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("reservation failure error lost structured classification: %v", err)
		}
		message := err.Error()
		if message != "download admission outcome is unknown; working reservation was retained" {
			t.Fatalf("reservation failure message = %q, want exact retained-reservation result", message)
		}
		for _, sensitive := range []string{sentinel, sensitivePath, root, "injected admission", working} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("reservation failure leaked sensitive value %q in %q", sensitive, message)
			}
		}
		select {
		case <-probeFired:
		case <-time.After(10 * time.Second):
			t.Fatal("pre-enqueue probe GET never fired")
		}
		probeBaseline := probeGets.Load()
		if probeBaseline != 1 {
			t.Fatalf("completed probe GET baseline = %d, want exactly 1", probeBaseline)
		}
		if status := pool.GetStatus(id); status != nil {
			t.Fatalf("intent failure entered scheduler status: %#v", status)
		}
		if all := pool.GetAll(); len(all) != 0 {
			t.Fatalf("intent failure entered scheduler: %#v", all)
		}
		if count := pool.ActiveCount(); count != 0 {
			t.Fatalf("intent failure left %d active scheduler workers", count)
		}
		if !shutdownSurguiCollisionNamingManager(t, mgr) {
			t.Fatal("scheduler workers did not complete after intent failure")
		}
		if got := probeGets.Load(); got != probeBaseline {
			t.Fatalf("intent failure started %d subsequent GETs", got-probeBaseline)
		}

		if data, readErr := os.ReadFile(working); readErr != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("intent failure changed or removed reservation bytes: %q %v", data, readErr)
		}
		if data, readErr := os.ReadFile(userPath); readErr != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("intent failure changed unrelated user bytes: %q %v", data, readErr)
		}
		if _, statErr := os.Lstat(target); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("intent failure created final destination: %v", statErr)
		}
		if record, readErr := store.GetDownload(id); readErr != nil || record != nil {
			t.Fatalf("intent failure persisted target record: %#v %v", record, readErr)
		}
		if _, statErr := os.Lstat(filepath.Join(root, "details", id+".gob")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("intent failure persisted target detail: %v", statErr)
		}
	})

	t.Run("substituted_synthetic_file_not_unlinked_at_admission_barrier", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-enqueue-intent-substituted-path"
			filename = "intent-substituted-path.bin"
		)
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		syntheticBytes := []byte("synthetic substituted file must not be unlinked")
		userPath := filepath.Join(dir, "unrelated-user.bin")
		userBytes := []byte("unrelated target user bytes must survive substitution")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		var probeGets atomic.Int32
		probeFired := make(chan struct{})
		var probeOnce sync.Once
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "1")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			if probeGets.Add(1) == 1 {
				probeOnce.Do(func() { close(probeFired) })
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("x"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		previousBeforeAdmission := attemptBeforeAdmissionHook
		barrierEntered := make(chan struct{})
		releaseBarrier := make(chan struct{})
		var barrierOnce sync.Once
		var releaseOnce sync.Once
		releaseGate := func() { releaseOnce.Do(func() { close(releaseBarrier) }) }
		defer releaseGate()
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			barrierOnce.Do(func() {
				close(barrierEntered)
				<-releaseBarrier
			})
		}

		admissionPath := filepath.Join(root, "admission-commit.gob")
		const sentinel = "SURGUI_SENSITIVE_SUBSTITUTED_STATE_SENTINEL_9c2d"
		sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
		var intentFailureCalls atomic.Int32
		restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != admissionPath {
				return real(syncPath)
			}
			intentFailureCalls.Add(1)
			return fmt.Errorf("%w: %s at %s", store.ErrParentSyncUncertain, sentinel, sensitivePath)
		})
		var mgr *LifecycleManager
		t.Cleanup(func() {
			if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global test hooks installed")
				return
			}
			attemptBeforeAdmissionHook = previousBeforeAdmission
			if restoreHook != nil {
				restoreHook()
				restoreHook = nil
			}
		})

		settings := config.DefaultSettings()
		settings.General.DownloadCompleteNotification.Value = false
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr = NewLifecycleManager(pool, bus, settings)

		type enqueueResult struct {
			id       string
			filename string
			err      error
		}
		enqueueDone := make(chan enqueueResult, 1)
		go func() {
			gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
				URL:      origin.URL + "/intent-substituted-path",
				Path:     dir,
				Filename: filename,
			}, id)
			enqueueDone <- enqueueResult{id: gotID, filename: gotFilename, err: err}
		}()
		select {
		case <-barrierEntered:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue never reached the pre-admission barrier")
		}
		if info, statErr := os.Lstat(working); statErr != nil || !info.Mode().IsRegular() {
			t.Fatalf("pre-admission reservation = %v (%v), want regular working file", info, statErr)
		}
		swapDir := t.TempDir()
		syntheticSource := filepath.Join(swapDir, "synthetic-substitute.bin")
		if err := os.WriteFile(syntheticSource, syntheticBytes, 0o600); err != nil {
			t.Fatalf("create synthetic substitute: %v", err)
		}
		if err := os.Remove(working); err != nil {
			t.Fatalf("remove original reservation before path swap: %v", err)
		}
		if err := os.Rename(syntheticSource, working); err != nil {
			t.Fatalf("swap synthetic file onto reservation path: %v", err)
		}
		releaseGate()

		var result enqueueResult
		select {
		case result = <-enqueueDone:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue did not finish after the admission barrier")
		}
		if result.err == nil {
			t.Fatal("EnqueueWithID succeeded despite injected admission intent failure")
		}
		if result.id != "" || result.filename != "" {
			t.Fatalf("failed enqueue returned id=%q filename=%q", result.id, result.filename)
		}
		if calls := intentFailureCalls.Load(); calls != 1 {
			t.Fatalf("injected admission intent failure calls = %d, want 1", calls)
		}
		if !errors.Is(result.err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(result.err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(result.err) {
			t.Fatalf("substituted-path failure error lost structured classification: %v", result.err)
		}
		message := result.err.Error()
		if message != "download admission outcome is unknown; working reservation was retained" {
			t.Fatalf("substituted-path failure message = %q, want exact retained-reservation result", message)
		}
		for _, sensitive := range []string{sentinel, sensitivePath, root, "injected admission", working} {
			if strings.Contains(message, sensitive) {
				t.Fatalf("substituted-path failure leaked sensitive value %q in %q", sensitive, message)
			}
		}
		select {
		case <-probeFired:
		case <-time.After(10 * time.Second):
			t.Fatal("pre-enqueue probe GET never fired")
		}
		probeBaseline := probeGets.Load()
		if probeBaseline != 1 {
			t.Fatalf("completed probe GET baseline = %d, want exactly 1", probeBaseline)
		}
		if status := pool.GetStatus(id); status != nil {
			t.Fatalf("intent failure entered scheduler status: %#v", status)
		}
		if all := pool.GetAll(); len(all) != 0 {
			t.Fatalf("intent failure entered scheduler: %#v", all)
		}
		if count := pool.ActiveCount(); count != 0 {
			t.Fatalf("intent failure left %d active scheduler workers", count)
		}
		if !shutdownSurguiCollisionNamingManager(t, mgr) {
			t.Fatal("scheduler workers did not complete after intent failure")
		}
		if got := probeGets.Load(); got != probeBaseline {
			t.Fatalf("intent failure started %d subsequent GETs", got-probeBaseline)
		}

		if info, statErr := os.Lstat(working); statErr != nil || !info.Mode().IsRegular() {
			t.Fatalf("substituted synthetic file was unlinked or replaced: %v %v", info, statErr)
		}
		if data, readErr := os.ReadFile(working); readErr != nil || !bytes.Equal(data, syntheticBytes) {
			t.Fatalf("substituted synthetic file bytes changed or missing: %q %v", data, readErr)
		}
		if data, readErr := os.ReadFile(userPath); readErr != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("intent failure changed unrelated user bytes: %q %v", data, readErr)
		}
		if _, statErr := os.Lstat(target); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("intent failure created final destination: %v", statErr)
		}
		entries, readErr := os.ReadDir(dir)
		if readErr != nil || len(entries) != 2 {
			t.Fatalf("intent failure changed target directory entries: %v %v", entries, readErr)
		}
		seenUser, seenSubstitute := false, false
		for _, entry := range entries {
			switch entry.Name() {
			case "unrelated-user.bin":
				seenUser = true
			case filename + types.IncompleteSuffix:
				seenSubstitute = true
			}
		}
		if !seenUser || !seenSubstitute {
			t.Fatalf("intent failure target directory entries = %v, want unrelated user file and retained substituted file", entries)
		}
		if record, readErr := store.GetDownload(id); readErr != nil || record != nil {
			t.Fatalf("intent failure persisted target record: %#v %v", record, readErr)
		}
		if _, statErr := os.Lstat(filepath.Join(root, "details", id+".gob")); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("intent failure persisted target detail: %v", statErr)
		}
	})
}

func TestSurguiAttemptCommitUncertainPreservesState(t *testing.T) {
	root := setupEventStateDB(t)
	const (
		id       = "surgui-attempt-commit-uncertain"
		filename = "commit-uncertain.bin"
		keepID   = "surgui-attempt-commit-uncertain-keep"
	)
	keepURL := "https://example.invalid/commit-uncertain-keep"
	keepDir := t.TempDir()
	keepPath := filepath.Join(keepDir, "keep.bin")
	keepWorking := keepPath + types.IncompleteSuffix
	keepFinalBytes := []byte("unrelated final bytes must remain after commit uncertainty")
	keepWorkingBytes := []byte("unrelated working bytes must remain after commit uncertainty")
	if err := os.WriteFile(keepPath, keepFinalBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated final bytes: %v", err)
	}
	if err := os.WriteFile(keepWorking, keepWorkingBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated working bytes: %v", err)
	}
	keep := types.DownloadRecord{
		ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL),
		Filename: "keep.bin", OutputPath: keepDir, DestPath: keepPath, Status: "paused",
	}
	if err := store.AddToMasterList(keep); err != nil {
		t.Fatalf("seed unrelated master record: %v", err)
	}
	if err := store.SaveStateWithOptions(keepURL, keepPath, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed unrelated detail record: %v", err)
	}

	targetDir := t.TempDir()
	userPath := filepath.Join(targetDir, "unrelated-user.bin")
	userBytes := []byte("unrelated target directory user bytes must remain")
	if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated target user bytes: %v", err)
	}

	var probeGets atomic.Int32
	probeFired := make(chan struct{})
	var probeOnce sync.Once
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if probeGets.Add(1) == 1 {
			probeOnce.Do(func() { close(probeFired) })
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("x"))
	}))
	t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })
	targetURL := origin.URL + "/commit-uncertain"

	targetPath := filepath.Join(targetDir, filename)
	workingPath := targetPath + types.IncompleteSuffix
	workingBytes := []byte("reserved working bytes must remain after commit uncertainty")
	previousBeforeAdmission := attemptBeforeAdmissionHook
	attemptBeforeAdmissionHook = func(candidate string) {
		if candidate != id {
			return
		}
		if err := os.WriteFile(workingPath, workingBytes, 0o600); err != nil {
			t.Errorf("seed working bytes before admission: %v", err)
		}
	}

	admissionPath := filepath.Join(root, "admission-commit.gob")
	const sentinel = "SURGUI_SENSITIVE_COMMIT_STATE_SENTINEL_6e4c"
	sensitivePath := filepath.Join(root, "private-state-dir", sentinel+".gob")
	var admissionSyncCalls atomic.Int32
	restoreHook := store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
		if syncPath != admissionPath {
			return real(syncPath)
		}
		if admissionSyncCalls.Add(1) == 2 {
			return fmt.Errorf("%w: %s at %s: injected commit parent sync failure", store.ErrParentSyncUncertain, sentinel, sensitivePath)
		}
		return real(syncPath)
	})
	var mgr *LifecycleManager
	t.Cleanup(func() {
		if mgr != nil && !shutdownSurguiCollisionNamingManager(t, mgr) {
			t.Error("scheduler workers still live; leaving global test hooks installed")
			return
		}
		attemptBeforeAdmissionHook = previousBeforeAdmission
		if restoreHook != nil {
			restoreHook()
			restoreHook = nil
		}
	})

	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	bus := NewEventBus()
	pool := scheduler.New(bus.InputCh, 1)
	mgr = NewLifecycleManager(pool, bus, settings)
	var queuedBroadcasts atomic.Int32
	mgr.beforeQueuedPublish = func() { queuedBroadcasts.Add(1) }

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	gotID, gotFilename, err := mgr.EnqueueWithID(ctx, &DownloadRequest{
		URL:      targetURL,
		Path:     targetDir,
		Filename: filename,
	}, id)
	if err == nil {
		t.Fatal("EnqueueWithID succeeded despite injected second admission sync failure")
	}
	if gotID != "" || gotFilename != "" {
		t.Fatalf("failed enqueue returned id=%q filename=%q", gotID, gotFilename)
	}
	if calls := admissionSyncCalls.Load(); calls != 2 {
		t.Fatalf("admission registry parent sync calls = %d, want 2", calls)
	}
	if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
		!errors.Is(err, store.ErrParentSyncUncertain) ||
		!store.IsAdmissionOutcomeUnknown(err) {
		t.Fatalf("commit uncertainty error = %v, want admission-outcome-unknown + parent-sync-uncertain", err)
	}
	message := err.Error()
	if want := "download admission outcome is unknown; working reservation was retained"; message != want {
		t.Fatalf("commit uncertainty error = %q, want %q", message, want)
	}
	for _, sensitive := range []string{sentinel, sensitivePath, root, targetDir, workingPath, "injected commit"} {
		if strings.Contains(message, sensitive) {
			t.Fatalf("commit uncertainty error leaked sensitive value %q in %q", sensitive, message)
		}
	}
	if calls := queuedBroadcasts.Load(); calls != 0 {
		t.Fatalf("commit uncertainty triggered %d queued broadcast call(s), want 0", calls)
	}
	select {
	case <-probeFired:
	case <-time.After(10 * time.Second):
		t.Fatal("pre-enqueue probe GET never fired")
	}
	probeBaseline := probeGets.Load()
	if probeBaseline != 1 {
		t.Fatalf("completed probe GET baseline = %d, want exactly 1", probeBaseline)
	}
	if status := pool.GetStatus(id); status != nil {
		t.Fatalf("commit uncertainty entered scheduler status: %#v", status)
	}
	if all := pool.GetAll(); len(all) != 0 {
		t.Fatalf("commit uncertainty entered scheduler: %#v", all)
	}
	if count := pool.ActiveCount(); count != 0 {
		t.Fatalf("commit uncertainty left %d active scheduler workers", count)
	}
	if !shutdownSurguiCollisionNamingManager(t, mgr) {
		t.Fatal("scheduler workers did not complete after commit uncertainty")
	}
	if got := probeGets.Load(); got != probeBaseline {
		t.Fatalf("commit uncertainty started %d subsequent GETs (total=%d baseline=%d)", got-probeBaseline, got, probeBaseline)
	}

	if info, statErr := os.Lstat(workingPath); statErr != nil || !info.Mode().IsRegular() {
		t.Fatalf("commit uncertainty did not retain working reservation: %v %v", info, statErr)
	}
	if data, readErr := os.ReadFile(workingPath); readErr != nil || !bytes.Equal(data, workingBytes) {
		t.Fatalf("commit uncertainty changed or removed working bytes: %q %v", data, readErr)
	}
	if _, statErr := os.Lstat(targetPath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("commit uncertainty created final destination: %v", statErr)
	}
	entries, readErr := os.ReadDir(targetDir)
	if readErr != nil || len(entries) != 2 {
		t.Fatalf("commit uncertainty changed target directory entries: %v %v", entries, readErr)
	}
	seenUser, seenReservation := false, false
	for _, entry := range entries {
		switch entry.Name() {
		case "unrelated-user.bin":
			seenUser = true
		case filename + types.IncompleteSuffix:
			seenReservation = true
		}
	}
	if !seenUser || !seenReservation {
		t.Fatalf("commit uncertainty target directory entries = %v, want unrelated user file and retained reservation", entries)
	}

	master, err := store.LoadMasterList()
	if err != nil {
		t.Fatalf("load master after commit uncertainty: %v", err)
	}
	foundTarget, foundKeep := false, false
	for _, record := range master.Downloads {
		if record.ID == id {
			foundTarget = true
			if !record.AdmissionManaged {
				t.Fatal("persisted target master record missing AdmissionManaged marker")
			}
			if record.URL != targetURL || record.URLHash != store.URLHash(targetURL) ||
				record.Filename != filename || record.DestPath != targetPath || record.Status != "queued" {
				t.Fatalf("persisted target master record = %#v, want queued target %s", record, targetPath)
			}
		}
		if record.ID == keepID && record.URL == keep.URL && record.URLHash == keep.URLHash &&
			record.Filename == keep.Filename && record.DestPath == keep.DestPath && record.Status == keep.Status {
			foundKeep = true
		}
	}
	if !foundTarget {
		t.Fatal("commit uncertainty lost the persisted master row")
	}
	if !foundKeep {
		t.Fatalf("commit uncertainty changed unrelated master record: %#v", master.Downloads)
	}
	states, err := store.LoadStates([]string{id, keepID})
	if err != nil {
		t.Fatalf("load detail rows after commit uncertainty: %v", err)
	}
	if states[id] != nil {
		t.Fatalf("commit uncertainty persisted unexpected target detail state: %#v", states[id])
	}
	if state := states[keepID]; state == nil || state.URL != keep.URL || state.DestPath != keep.DestPath {
		t.Fatalf("commit uncertainty changed unrelated detail state: %#v", state)
	}

	if data, err := os.ReadFile(keepPath); err != nil || !bytes.Equal(data, keepFinalBytes) {
		t.Fatalf("unrelated final bytes changed: %q %v", data, err)
	}
	if data, err := os.ReadFile(keepWorking); err != nil || !bytes.Equal(data, keepWorkingBytes) {
		t.Fatalf("unrelated working bytes changed: %q %v", data, err)
	}
	if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
		t.Fatalf("unrelated target user bytes changed: %q %v", data, err)
	}
}

func TestSurguiAttemptUnsupportedMasterPreservesHistoryAndRejectsAdmission(t *testing.T) {
	root := setupEventStateDB(t)

	const (
		targetID  = "unsupported-master-target"
		keepID    = "unsupported-master-keep"
		targetURL = "https://example.invalid/unsupported-target"
		keepURL   = "https://example.invalid/unsupported-keep"
	)
	dir := t.TempDir()
	targetDest := filepath.Join(dir, "target.bin")
	keepDest := filepath.Join(dir, "keep.bin")
	target := types.DownloadRecord{
		ID: targetID, URL: targetURL, URLHash: store.URLHash(targetURL),
		Filename: "target.bin", OutputPath: dir, DestPath: targetDest, Status: "error",
	}
	keep := types.DownloadRecord{
		ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL),
		Filename: "keep.bin", OutputPath: dir, DestPath: keepDest, Status: "completed",
	}
	if err := store.AddToMasterList(target); err != nil {
		t.Fatalf("seed target record: %v", err)
	}
	if err := store.AddToMasterList(keep); err != nil {
		t.Fatalf("seed keep record: %v", err)
	}
	if err := store.SaveStateWithOptions(targetURL, targetDest, &target, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed target detail: %v", err)
	}
	if err := store.SaveStateWithOptions(keepURL, keepDest, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed keep detail: %v", err)
	}

	var encoded bytes.Buffer
	if err := gob.NewEncoder(&encoded).Encode(store.MasterState{
		Version:   99,
		Downloads: []types.DownloadRecord{target, keep},
	}); err != nil {
		t.Fatalf("encode unsupported master: %v", err)
	}
	masterPath := filepath.Join(root, "master.gob")
	if err := os.WriteFile(masterPath, encoded.Bytes(), 0o600); err != nil {
		t.Fatalf("write unsupported master: %v", err)
	}
	targetDetailPath := filepath.Join(root, "details", targetID+".gob")
	keepDetailPath := filepath.Join(root, "details", keepID+".gob")
	targetDetailBefore, err := os.ReadFile(targetDetailPath)
	if err != nil {
		t.Fatalf("read target detail before: %v", err)
	}
	keepDetailBefore, err := os.ReadFile(keepDetailPath)
	if err != nil {
		t.Fatalf("read keep detail before: %v", err)
	}
	masterBefore, err := os.ReadFile(masterPath)
	if err != nil {
		t.Fatalf("read master before: %v", err)
	}

	if err := store.DeleteDownloadStateRecord(targetID); err == nil {
		t.Fatal("delete metadata accepted unsupported master version")
	}
	if unavailable, err := store.AttemptIDUnavailable(targetID); err == nil || !unavailable {
		t.Fatalf("admission availability = %t, %v; want fail-closed error", unavailable, err)
	}

	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })
	pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
	t.Cleanup(pool.GracefulShutdown)
	mgr := NewLifecycleManager(pool, nil, config.DefaultSettings())
	t.Cleanup(mgr.Shutdown)
	workDir := t.TempDir()
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL: origin.URL + "/reject", Path: workDir, Filename: "reject.bin",
	}, targetID); err == nil {
		t.Fatal("admission accepted ID while master list was unsupported")
	}
	if entries, err := os.ReadDir(workDir); err != nil || len(entries) != 0 {
		t.Fatalf("rejected admission left destination artifacts: %#v %v", entries, err)
	}

	masterAfter, err := os.ReadFile(masterPath)
	if err != nil || !bytes.Equal(masterAfter, masterBefore) {
		t.Fatalf("unsupported master bytes changed: %v", err)
	}
	targetDetailAfter, err := os.ReadFile(targetDetailPath)
	if err != nil || !bytes.Equal(targetDetailAfter, targetDetailBefore) {
		t.Fatalf("target detail bytes changed: %v", err)
	}
	keepDetailAfter, err := os.ReadFile(keepDetailPath)
	if err != nil || !bytes.Equal(keepDetailAfter, keepDetailBefore) {
		t.Fatalf("unrelated detail bytes changed: %v", err)
	}
}

func TestSurguiAttemptRemovalUnconfirmedWhenBusUnavailable(t *testing.T) {
	for _, tc := range []struct {
		name string
		bus  func() *EventBus
	}{
		{name: "nil_bus", bus: func() *EventBus { return nil }},
		{name: "stopped_bus", bus: func() *EventBus {
			bus := NewEventBus()
			bus.Shutdown()
			return bus
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_ = setupEventStateDB(t)
			const id = "bus-unavailable-attempt"
			const url = "https://example.invalid/bus-unavailable"
			dir := t.TempDir()
			dest := filepath.Join(dir, "unavailable.bin")
			record := types.DownloadRecord{
				ID: id, URL: url, URLHash: store.URLHash(url),
				Filename: "unavailable.bin", OutputPath: dir, DestPath: dest, Status: "error",
			}
			if err := store.AddToMasterList(record); err != nil {
				t.Fatalf("seed record: %v", err)
			}
			if err := store.SaveStateWithOptions(url, dest, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
				t.Fatalf("seed detail: %v", err)
			}

			bus := tc.bus()
			mgr := NewLifecycleManager(nil, bus, config.DefaultSettings())
			t.Cleanup(mgr.Shutdown)
			done := make(chan error, 1)
			go func() { done <- mgr.Cancel(id) }()
			select {
			case err := <-done:
				if !errors.Is(err, types.ErrRemovalUnconfirmed) {
					t.Fatalf("Cancel = %v, want ErrRemovalUnconfirmed", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("Cancel did not return unconfirmed when event bus was unavailable")
			}
			if current, err := store.GetDownloadStrict(id); err != nil || current == nil || current.Status != "error" {
				t.Fatalf("unconfirmed Cancel changed/deleted record: %#v %v", current, err)
			}
			states, err := store.LoadStates([]string{id})
			if err != nil || states[id] == nil {
				t.Fatalf("unconfirmed Cancel removed detail state: %#v %v", states, err)
			}
			if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
				t.Fatalf("unconfirmed Cancel changed durable identity state: %q %v", state, err)
			}
		})
	}
}

func TestSurguiAttemptPendingTombstoneRestartRecovery(t *testing.T) {
	root := setupEventStateDB(t)

	const (
		targetID  = "pending-restart-target"
		missingID = "pending-restart-missing"
		keepID    = "pending-restart-keep"
	)
	targetURL := "https://example.invalid/pending-target"
	keepURL := "https://example.invalid/pending-keep"
	dir := t.TempDir()
	targetDest := filepath.Join(dir, "target.bin")
	keepDest := filepath.Join(dir, "keep.bin")
	target := types.DownloadRecord{ID: targetID, URL: targetURL, URLHash: store.URLHash(targetURL), Filename: "target.bin", OutputPath: dir, DestPath: targetDest, Status: "error"}
	keep := types.DownloadRecord{ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL), Filename: "keep.bin", OutputPath: dir, DestPath: keepDest, Status: "completed"}
	if err := store.AddToMasterList(target); err != nil {
		t.Fatalf("seed target: %v", err)
	}
	if err := store.AddToMasterList(keep); err != nil {
		t.Fatalf("seed keep: %v", err)
	}
	if err := store.SaveStateWithOptions(targetURL, targetDest, &target, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed target detail: %v", err)
	}
	if err := store.SaveStateWithOptions(keepURL, keepDest, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed keep detail: %v", err)
	}
	keepDetailPath := filepath.Join(root, "details", keepID+".gob")
	keepDetailBefore, err := os.ReadFile(keepDetailPath)
	if err != nil {
		t.Fatalf("read keep detail before: %v", err)
	}

	if err := store.BeginAttemptRetirement(targetID); err != nil {
		t.Fatalf("begin target tombstone: %v", err)
	}
	if err := store.DeleteDownloadStateRecord(targetID); err != nil {
		t.Fatalf("delete target metadata before crash: %v", err)
	}
	if err := store.BeginAttemptRetirement(missingID); err != nil {
		t.Fatalf("begin missing-record tombstone: %v", err)
	}
	if state, err := store.AttemptIdentityState(targetID); err != nil || state != store.AttemptRetirementPending {
		t.Fatalf("target state before recovery = %q %v, want pending", state, err)
	}
	if state, err := store.AttemptIdentityState(missingID); err != nil || state != store.AttemptRetirementPending {
		t.Fatalf("missing state before recovery = %q %v, want pending", state, err)
	}
	if record, err := store.GetDownloadStrict(targetID); err != nil || record != nil {
		t.Fatalf("target record not deleted before recovery: %#v %v", record, err)
	}
	if record, err := store.GetDownloadStrict(keepID); err != nil || record == nil {
		t.Fatalf("unrelated record missing before recovery: %#v %v", record, err)
	}

	if err := store.RecoverAttemptRetirements(); err != nil {
		t.Fatalf("recover pending tombstones: %v", err)
	}
	if err := store.RecoverAttemptRetirements(); err != nil {
		t.Fatalf("idempotent recovery replay: %v", err)
	}
	for _, id := range []string{targetID, missingID} {
		if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
			t.Fatalf("%s state after recovery = %q %v, want retired", id, state, err)
		}
		if unavailable, err := store.AttemptIDUnavailable(id); err != nil || !unavailable {
			t.Fatalf("%s availability after recovery = %t %v, want unavailable", id, unavailable, err)
		}
	}
	if keepDetailAfter, err := os.ReadFile(keepDetailPath); err != nil || !bytes.Equal(keepDetailAfter, keepDetailBefore) {
		t.Fatalf("recovery changed unrelated detail bytes: %v", err)
	}
	if record, err := store.GetDownloadStrict(keepID); err != nil || record == nil || record.URL != keepURL || record.Status != "completed" {
		t.Fatalf("recovery changed unrelated record: %#v %v", record, err)
	}
	if unavailable, err := store.AttemptIDUnavailable("pending-restart-free"); err != nil || unavailable {
		t.Fatalf("free identity availability after recovery = %t %v, want available", unavailable, err)
	}

	t.Run("corrupt_master_fails_closed", func(t *testing.T) {
		root := setupEventStateDB(t)
		const id = "pending-corrupt-master"
		const url = "https://example.invalid/pending-corrupt"
		dir := t.TempDir()
		dest := filepath.Join(dir, "corrupt.bin")
		record := types.DownloadRecord{ID: id, URL: url, URLHash: store.URLHash(url), Filename: "corrupt.bin", OutputPath: dir, DestPath: dest, Status: "error"}
		if err := store.AddToMasterList(record); err != nil {
			t.Fatalf("seed record: %v", err)
		}
		if err := store.SaveStateWithOptions(url, dest, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed detail: %v", err)
		}
		if err := store.BeginAttemptRetirement(id); err != nil {
			t.Fatalf("begin tombstone: %v", err)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil {
			t.Fatalf("read detail: %v", err)
		}
		masterPath := filepath.Join(root, "master.gob")
		corrupt := []byte{0xff, 0x00, 0xff, 0x13, 0x37}
		if err := os.WriteFile(masterPath, corrupt, 0o600); err != nil {
			t.Fatalf("corrupt master: %v", err)
		}
		if err := store.RecoverAttemptRetirements(); err == nil {
			t.Fatal("recovery accepted corrupt master state")
		}
		if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementPending {
			t.Fatalf("state after failed recovery = %q %v, want pending", state, err)
		}
		if detailAfter, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(detailAfter, detailBefore) {
			t.Fatalf("failed recovery changed detail bytes: %v", err)
		}
		if masterAfter, err := os.ReadFile(masterPath); err != nil || !bytes.Equal(masterAfter, corrupt) {
			t.Fatalf("failed recovery changed corrupt master bytes: %v", err)
		}
	})
}

func TestSurguiAttemptStaleRemovalRejectedAcrossRestart(t *testing.T) {
	root := setupEventStateDB(t)
	const id = "stale-removal-legacy"
	const url = "https://example.invalid/stale-removal"
	dir := t.TempDir()
	dest := filepath.Join(dir, "stale.bin")
	record := types.DownloadRecord{ID: id, URL: url, URLHash: store.URLHash(url), Filename: "stale.bin", OutputPath: dir, DestPath: dest, Status: "completed", Downloaded: 7, TotalSize: 7}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	if err := store.SaveStateWithOptions(url, dest, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed detail: %v", err)
	}
	if err := os.WriteFile(dest, []byte("payload"), 0o600); err != nil {
		t.Fatalf("seed final file: %v", err)
	}
	detailPath := filepath.Join(root, "details", id+".gob")
	detailBefore, err := os.ReadFile(detailPath)
	if err != nil {
		t.Fatalf("read detail: %v", err)
	}

	mgr, _, bus := setupSurguiAttemptRuntime(t)
	if err := bus.Publish(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id, Filename: "stale.bin", DestPath: dest}); err != nil {
		t.Fatalf("publish stale removal: %v", err)
	}
	if err := bus.Publish(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id, RemovalToken: "forged-token"}); err != nil {
		t.Fatalf("publish forged removal: %v", err)
	}
	const barrierID = "stale-removal-barrier"
	const barrierURL = "https://example.invalid/stale-barrier"
	if err := bus.Publish(types.DownloadEvent{Type: types.EventQueued, DownloadID: barrierID, URL: barrierURL, Filename: "barrier.bin", DestPath: filepath.Join(dir, "barrier.bin")}); err != nil {
		t.Fatalf("publish barrier: %v", err)
	}
	waitSurguiAttemptCondition(t, "stale removal barrier persisted", func() bool {
		rec, err := store.GetDownloadStrict(barrierID)
		return err == nil && rec != nil
	})
	if current, err := store.GetDownloadStrict(id); err != nil || current == nil {
		t.Fatalf("stale removal deleted legacy record: %#v %v", current, err)
	}
	if detailAfter, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(detailAfter, detailBefore) {
		t.Fatalf("stale removal changed detail bytes: %v", err)
	}

	// Simulate a restart: the in-memory manager has no registered request for
	// the legacy ID, so an externally injected removal must still fail closed.
	store.CloseDB()
	store.Configure(filepath.Join(root, "surge.db"))
	mgr.processAttemptRemoval(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id, RemovalToken: "restart-forged"})
	if current, err := store.GetDownloadStrict(id); err != nil || current == nil {
		t.Fatalf("post-restart stale removal deleted legacy record: %#v %v", current, err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
		t.Fatalf("stale removal changed legacy identity state: %q %v", state, err)
	}
	if data, err := os.ReadFile(dest); err != nil || string(data) != "payload" {
		t.Fatalf("stale removal changed final file: %q %v", data, err)
	}
}

func TestSurguiAttemptRetryPublishHeldCancelWaitsForSettlement(t *testing.T) {
	_ = setupEventStateDB(t)

	const id = "surgui-attempt-retry-publish-held"
	const filename = "surgui-attempt-retry-publish-held.bin"
	dir := t.TempDir()
	dest := filepath.Join(dir, filename)
	failedOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	failedURL := failedOrigin.URL + "/retryable"
	closeSurguiCollisionNamingTestServer(t, failedOrigin)
	record := types.DownloadRecord{
		ID: id, URL: failedURL, URLHash: store.URLHash(failedURL),
		Filename: filename, OutputPath: dir, DestPath: dest, Status: "queued",
	}
	if err := store.AddToMasterList(record); err != nil {
		t.Fatalf("seed queued record: %v", err)
	}

	heldProgress := make(chan types.DownloadEvent, 1)
	pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
	t.Cleanup(pool.GracefulShutdown)
	mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())

	state := progress.New(id, 0)
	state.SetDestPath(dest)
	if !pool.Add(types.DownloadRecord{
		ID:            id,
		URL:           failedURL,
		OutputPath:    dir,
		Filename:      filename,
		ProgressCh:    heldProgress,
		ProgressState: state,
		Runtime:       &types.RuntimeConfig{},
	}) {
		t.Fatal("failed to queue retry transfer")
	}
	waitSurguiAttemptCondition(t, "retry queued in flight", func() bool {
		status := pool.GetStatus(id)
		return status != nil && status.Status == "queued" && len(heldProgress) == 1
	})

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()
	waitSurguiAttemptCondition(t, "cancel to observe in-flight retry queued worker", func() bool {
		return pool.RemovalUnconfirmed(id)
	})
	select {
	case err := <-cancelDone:
		t.Fatalf("Cancel returned before the held retry EventQueued publish and settlement: %v", err)
	default:
	}
	if pool.RemovalSettled(id) {
		t.Fatal("scheduler reported full removal settlement while retry EventQueued publish was still held")
	}

	select {
	case event := <-heldProgress:
		if event.Type != types.EventStarted || event.DownloadID != id {
			t.Fatalf("first held event = %+v, want EventStarted for %s", event, id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("EventStarted was not held as expected")
	}
	select {
	case event := <-heldProgress:
		if event.Type != types.EventQueued || event.DownloadID != id {
			t.Fatalf("retry event = %+v, want EventQueued for %s", event, id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("held retry EventQueued did not finish publishing after release")
	}
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel after retry settlement returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Cancel did not finish after retry settlement")
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if !pool.RemovalSettled(id) || len(pool.GetAll()) != 0 {
		t.Fatalf("held retry cancel left scheduler state: settled=%v pool=%#v", pool.RemovalSettled(id), pool.GetAll())
	}
}

func TestSurguiAttemptDurabilityReplayRequiresDirectorySync(t *testing.T) {
	root := setupEventStateDB(t)
	registryPath := filepath.Join(root, "attempt-retirement.gob")
	masterPath := filepath.Join(root, "master.gob")
	syncCounts := make(map[string]int)
	failNext := make(map[string]int)
	restoreSync := store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
		syncCounts[path]++
		if failNext[path] > 0 {
			failNext[path]--
			return fmt.Errorf("%w: injected rename-then-sync failure", store.ErrParentSyncUncertain)
		}
		return real(path)
	})
	t.Cleanup(restoreSync)

	const pendingID = "surgui-attempt-durability-pending"
	failNext[registryPath] = 1
	if err := store.BeginAttemptRetirement(pendingID); !errors.Is(err, store.ErrParentSyncUncertain) {
		t.Fatalf("begin with injected rename-then-sync failure = %v, want ErrParentSyncUncertain", err)
	}
	if state, err := store.AttemptIdentityState(pendingID); err != nil || state != store.AttemptRetirementPending {
		t.Fatalf("visible pending state after failed sync = %q %v, want pending", state, err)
	}
	before := syncCounts[registryPath]
	if err := store.BeginAttemptRetirement(pendingID); err != nil {
		t.Fatalf("idempotent begin retry did not re-establish sync: %v", err)
	}
	if syncCounts[registryPath] <= before {
		t.Fatal("idempotent pending begin retry returned success without directory sync")
	}

	failNext[registryPath] = 1
	if err := store.CompleteAttemptRetirement(pendingID); !errors.Is(err, store.ErrParentSyncUncertain) {
		t.Fatalf("complete with injected rename-then-sync failure = %v, want ErrParentSyncUncertain", err)
	}
	if state, err := store.AttemptIdentityState(pendingID); err != nil || state != store.AttemptRetirementRetired {
		t.Fatalf("visible retired state after failed sync = %q %v, want retired", state, err)
	}
	before = syncCounts[registryPath]
	if err := store.CompleteAttemptRetirement(pendingID); err != nil {
		t.Fatalf("idempotent complete retry did not re-establish sync: %v", err)
	}
	if syncCounts[registryPath] <= before {
		t.Fatal("idempotent retired complete retry returned success without directory sync")
	}

	const recoverID = "surgui-attempt-durability-recover"
	if err := store.BeginAttemptRetirement(recoverID); err != nil {
		t.Fatalf("begin recovery fixture: %v", err)
	}
	failNext[registryPath] = 1
	if err := store.CompleteAttemptRetirement(recoverID); !errors.Is(err, store.ErrParentSyncUncertain) {
		t.Fatalf("complete recovery fixture = %v, want ErrParentSyncUncertain", err)
	}
	before = syncCounts[registryPath]
	if err := store.RecoverAttemptRetirements(); err != nil {
		t.Fatalf("recover with visible retired registry: %v", err)
	}
	if syncCounts[registryPath] <= before {
		t.Fatal("recovery returned success for visible retired registry without directory sync")
	}

	seedRecord := func(id, filename string) (string, string) {
		url := "https://example.invalid/" + id
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		record := types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "error",
		}
		if err := store.AddToMasterList(record); err != nil {
			t.Fatalf("seed master record for %s: %v", id, err)
		}
		if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed detail record for %s: %v", id, err)
		}
		return target, filepath.Join(root, "details", id+".gob")
	}

	const detailID = "surgui-attempt-durability-detail"
	_, detailPath := seedRecord(detailID, "detail-retry.bin")
	if err := store.BeginAttemptRetirement(detailID); err != nil {
		t.Fatalf("begin detail removal fixture: %v", err)
	}
	failNext[detailPath] = 1
	if err := store.DeleteDownloadStateRecord(detailID); !errors.Is(err, store.ErrParentSyncUncertain) {
		t.Fatalf("detail unlink sync failure = %v, want ErrParentSyncUncertain", err)
	}
	if _, err := os.Lstat(detailPath); !os.IsNotExist(err) {
		t.Fatalf("detail was not visibly removed after failed sync: %v", err)
	}
	if current, err := store.GetDownloadStrict(detailID); err != nil || current == nil {
		t.Fatalf("master record changed before detail retry: %#v %v", current, err)
	}
	before = syncCounts[detailPath]
	if err := store.DeleteDownloadStateRecord(detailID); err != nil {
		t.Fatalf("detail removal retry: %v", err)
	}
	if syncCounts[detailPath] <= before {
		t.Fatal("detail removal retry of already-absent detail returned success without directory sync")
	}
	if current, err := store.GetDownloadStrict(detailID); err != nil || current != nil {
		t.Fatalf("master record retained after successful detail retry: %#v %v", current, err)
	}

	const masterID = "surgui-attempt-durability-master"
	_, masterDetailPath := seedRecord(masterID, "master-retry.bin")
	if err := store.BeginAttemptRetirement(masterID); err != nil {
		t.Fatalf("begin master removal fixture: %v", err)
	}
	failNext[masterPath] = 1
	if err := store.DeleteDownloadStateRecord(masterID); !errors.Is(err, store.ErrParentSyncUncertain) {
		t.Fatalf("master rename sync failure = %v, want ErrParentSyncUncertain", err)
	}
	if current, err := store.GetDownloadStrict(masterID); err != nil || current != nil {
		t.Fatalf("master record not visibly removed after failed sync: %#v %v", current, err)
	}
	if _, err := os.Lstat(masterDetailPath); !os.IsNotExist(err) {
		t.Fatalf("detail not visibly removed before master retry: %v", err)
	}
	before = syncCounts[masterPath]
	detailBefore := syncCounts[masterDetailPath]
	if err := store.DeleteDownloadStateRecord(masterID); err != nil {
		t.Fatalf("master removal retry: %v", err)
	}
	if syncCounts[masterPath] <= before {
		t.Fatal("already-absent master retry returned success without master directory sync")
	}
	if syncCounts[masterDetailPath] <= detailBefore {
		t.Fatal("already-absent detail retry returned success without detail directory sync")
	}
}

func TestSurguiAttemptDetailOnlyRemovalRetiresMetadata(t *testing.T) {
	t.Run("clears_detail_and_retires", func(t *testing.T) {
		root := setupEventStateDB(t)
		mgr, pool, _ := setupSurguiAttemptRuntime(t)
		const id = "surgui-attempt-detail-only"
		const filename = "detail-only.bin"
		url := "https://example.invalid/detail-only"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		finalBytes := []byte("final bytes must survive detail-only removal")
		partialBytes := []byte("partial bytes must survive detail-only removal")
		if err := os.WriteFile(target, finalBytes, 0o600); err != nil {
			t.Fatalf("seed final file: %v", err)
		}
		if err := os.WriteFile(working, partialBytes, 0o600); err != nil {
			t.Fatalf("seed incomplete file: %v", err)
		}
		record := types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}
		if err := store.AddToMasterList(record); err != nil {
			t.Fatalf("seed master record: %v", err)
		}
		if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed detail state: %v", err)
		}
		if err := store.RemoveFromMasterList(id); err != nil {
			t.Fatalf("remove master record leaving detail: %v", err)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		masterPath := filepath.Join(root, "master.gob")
		if _, err := os.Stat(detailPath); err != nil {
			t.Fatalf("detail fixture missing: %v", err)
		}
		if current, err := store.GetDownloadStrict(id); err != nil || current != nil {
			t.Fatalf("master record still present: %#v %v", current, err)
		}
		masterBefore, err := os.ReadFile(masterPath)
		if err != nil {
			t.Fatalf("read master before: %v", err)
		}

		if err := mgr.Cancel(id); err != nil {
			t.Fatalf("Cancel detail-only removal = %v, want nil", err)
		}
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
		if _, err := os.Lstat(detailPath); !os.IsNotExist(err) {
			t.Fatalf("detail-only removal retained detail bytes: %v", err)
		}
		if states, err := store.LoadStates([]string{id}); err != nil || states[id] != nil {
			t.Fatalf("detail-only removal retained resume state: %#v %v", states, err)
		}
		masterAfter, err := os.ReadFile(masterPath)
		if err != nil || !bytes.Equal(masterAfter, masterBefore) {
			t.Fatalf("detail-only removal changed unrelated master bytes: %v", err)
		}
		if data, err := os.ReadFile(target); err != nil || !bytes.Equal(data, finalBytes) {
			t.Fatalf("detail-only removal changed final user file: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partialBytes) {
			t.Fatalf("detail-only removal changed incomplete file: %q %v", data, err)
		}
		if !pool.RemovalSettled(id) || len(pool.GetAll()) != 0 {
			t.Fatalf("detail-only removal left scheduler state: settled=%v pool=%#v", pool.RemovalSettled(id), pool.GetAll())
		}
	})

	t.Run("failed_delete_is_unconfirmed", func(t *testing.T) {
		root := setupEventStateDB(t)
		mgr, _, _ := setupSurguiAttemptRuntime(t)
		const id = "surgui-attempt-detail-only-fail"
		const filename = "detail-only-fail.bin"
		url := "https://example.invalid/detail-only-fail"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		record := types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}
		if err := store.AddToMasterList(record); err != nil {
			t.Fatalf("seed master record: %v", err)
		}
		if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed detail state: %v", err)
		}
		if err := store.RemoveFromMasterList(id); err != nil {
			t.Fatalf("remove master record leaving detail: %v", err)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil {
			t.Fatalf("read detail before: %v", err)
		}

		originalDelete := deleteAttemptRecordState
		t.Cleanup(func() { deleteAttemptRecordState = originalDelete })
		var calls atomic.Int32
		deleteAttemptRecordState = func(candidate string) error {
			if candidate == id && calls.Add(1) == 1 {
				return errors.New("injected detail-only delete failure")
			}
			return originalDelete(candidate)
		}
		if err := mgr.Cancel(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("detail-only failed delete Cancel = %v, want ErrRemovalUnconfirmed", err)
		}
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementPending)
		detailAfter, err := os.ReadFile(detailPath)
		if err != nil || !bytes.Equal(detailAfter, detailBefore) {
			t.Fatalf("failed detail-only delete changed detail bytes: %v", err)
		}
		if states, err := store.LoadStates([]string{id}); err != nil || states[id] == nil {
			t.Fatalf("failed detail-only delete lost detail state: %#v %v", states, err)
		}
		if err := mgr.Cancel(id); err != nil {
			t.Fatalf("detail-only retry Cancel = %v, want nil", err)
		}
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
		if _, err := os.Lstat(detailPath); !os.IsNotExist(err) {
			t.Fatalf("detail-only retry retained detail: %v", err)
		}
	})
}

func TestSurguiAttemptQueuedCancelSettlesWithoutWorker(t *testing.T) {
	_ = setupEventStateDB(t)
	mgr, pool, _ := setupSurguiAttemptRuntime(t)

	blockerRelease := make(chan struct{})
	var blockerOnce sync.Once
	releaseBlocker := func() { blockerOnce.Do(func() { close(blockerRelease) }) }
	blockerOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			w.Header().Set("Content-Length", "1")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("x"))
			}
			return
		}
		w.Header().Set("Content-Length", "1000000")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-blockerRelease:
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		releaseBlocker()
		blockerOrigin.Close()
	})

	targetOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1")
		w.WriteHeader(http.StatusOK)
		if r.Method != http.MethodHead {
			_, _ = w.Write([]byte("x"))
		}
	}))
	t.Cleanup(targetOrigin.Close)

	blockerDir := t.TempDir()
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL: blockerOrigin.URL + "/blocker", Path: blockerDir, Filename: "blocker.bin",
	}, "surgui-attempt-queued-blocker"); err != nil {
		t.Fatalf("enqueue blocker: %v", err)
	}
	waitSurguiAttemptCondition(t, "blocker active", func() bool {
		status := pool.GetStatus("surgui-attempt-queued-blocker")
		return status != nil && status.Status == "downloading"
	})

	const id = "surgui-attempt-queued-cancel"
	const filename = "queued-cancel.bin"
	targetDir := t.TempDir()
	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL: targetOrigin.URL + "/target", Path: targetDir, Filename: filename,
	}, id); err != nil {
		t.Fatalf("enqueue queued target: %v", err)
	}
	waitSurguiAttemptCondition(t, "target queued without worker", func() bool {
		status := pool.GetStatus(id)
		return status != nil && status.Status == "queued"
	})

	originalDelete := deleteAttemptRecordState
	t.Cleanup(func() { deleteAttemptRecordState = originalDelete })
	var deleteCalls atomic.Int32
	deleteAttemptRecordState = func(candidate string) error {
		if candidate == id {
			deleteCalls.Add(1)
		}
		return originalDelete(candidate)
	}

	if err := mgr.Cancel(id); err != nil {
		t.Fatalf("Cancel queued non-inflight task = %v, want settled success", err)
	}
	if got := deleteCalls.Load(); got != 1 {
		t.Fatalf("first queued Cancel delete calls = %d, want 1", got)
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if !pool.RemovalSettled(id) {
		t.Fatal("queued cancel left scheduler authority")
	}
	workingPath := filepath.Join(targetDir, filename) + types.IncompleteSuffix
	if _, err := os.Stat(workingPath); err != nil {
		t.Fatalf("queued cancel removed incomplete working file: %v", err)
	}
}

func TestSurguiAttemptHeldRetryQueuedPauseCancel(t *testing.T) {
	_ = setupEventStateDB(t)

	const id = "surgui-attempt-pause-cancel-retry"
	const filename = "pause-cancel-retry.bin"
	dir := t.TempDir()
	dest := filepath.Join(dir, filename)
	failedOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	failedURL := failedOrigin.URL + "/retryable"
	failedOrigin.Close()
	if err := store.AddToMasterList(types.DownloadRecord{
		ID: id, URL: failedURL, URLHash: store.URLHash(failedURL),
		Filename: filename, OutputPath: dir, DestPath: dest, Status: "queued",
	}); err != nil {
		t.Fatalf("seed queued record: %v", err)
	}

	heldProgress := make(chan types.DownloadEvent, 4)
	pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
	t.Cleanup(pool.GracefulShutdown)
	mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())

	retryEntered := make(chan struct{})
	releaseRetry := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseRetry) }) }
	t.Cleanup(release)
	pool.SetRetryQueuedHookForTest(func() {
		enteredOnce.Do(func() {
			close(retryEntered)
			<-releaseRetry
		})
	})
	t.Cleanup(func() { pool.SetRetryQueuedHookForTest(nil) })

	state := progress.New(id, 0)
	state.SetDestPath(dest)
	if !pool.Add(types.DownloadRecord{
		ID:            id,
		URL:           failedURL,
		OutputPath:    dir,
		Filename:      filename,
		ProgressCh:    heldProgress,
		ProgressState: state,
		Runtime:       &types.RuntimeConfig{},
	}) {
		t.Fatal("failed to queue retry transfer")
	}
	select {
	case <-retryEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("retry worker never reached held EventQueued publication")
	}

	if err := mgr.Pause(id); err != nil {
		t.Fatalf("Pause in-flight retry queue = %v, want nil", err)
	}
	if !pool.RemovalUnconfirmed(id) {
		t.Fatal("Pause removed in-flight retry entry without retaining worker authority")
	}
	if pool.RemovalSettled(id) {
		t.Fatal("Pause reported settled while retry worker was still in flight")
	}

	cancelDone := make(chan error, 1)
	go func() { cancelDone <- mgr.Cancel(id) }()
	waitSurguiAttemptCondition(t, "cancel observing paused in-flight worker authority", func() bool {
		return mgr.attemptSnapshot(id).phase == attemptPhaseRetiring
	})
	select {
	case err := <-cancelDone:
		t.Fatalf("Cancel returned before held retry EventQueued settlement: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if record, err := store.GetDownloadStrict(id); err != nil || record == nil {
		t.Fatalf("Cancel retired record before held retry outcome published: %#v %v", record, err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
		t.Fatalf("identity retired before held retry settlement: %q %v", state, err)
	}

	release()
	select {
	case err := <-cancelDone:
		if err != nil {
			t.Fatalf("Cancel after held retry pause settlement = %v, want nil", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Cancel did not finish after releasing held retry EventQueued")
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if !pool.RemovalSettled(id) || len(pool.GetAll()) != 0 {
		t.Fatalf("pause/cancel left scheduler state: settled=%v pool=%#v", pool.RemovalSettled(id), pool.GetAll())
	}

	queuedSeen := 0
	for {
		select {
		case event := <-heldProgress:
			if event.DownloadID == id && event.Type == types.EventQueued {
				queuedSeen++
			}
		default:
			goto drained
		}
	}
drained:
	if queuedSeen != 1 {
		t.Fatalf("held retry EventQueued deliveries = %d, want 1", queuedSeen)
	}

	const barrierID = "surgui-attempt-pause-cancel-barrier"
	const barrierURL = "https://example.invalid/pause-cancel-barrier"
	if err := mgr.eventBus.Publish(types.DownloadEvent{
		Type: types.EventQueued, DownloadID: barrierID, URL: barrierURL,
		Filename: "barrier.bin", DestPath: filepath.Join(dir, "barrier.bin"),
	}); err != nil {
		t.Fatalf("publish settlement barrier: %v", err)
	}
	waitSurguiAttemptCondition(t, "pause/cancel barrier persisted", func() bool {
		record, err := store.GetDownloadStrict(barrierID)
		return err == nil && record != nil
	})
	if record, err := store.GetDownloadStrict(id); err != nil || record != nil {
		t.Fatalf("stale retry mutation recreated retired record: %#v %v", record, err)
	}
	if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
		t.Fatalf("retired identity changed after stale mutation barrier: %q %v", state, err)
	}
}

func TestSurguiAttemptEventOrderingTerminalAware(t *testing.T) {
	t.Run("queued", func(t *testing.T) {
		_ = setupEventStateDB(t)
		originRelease := make(chan struct{})
		var originReleaseOnce sync.Once
		releaseOrigin := func() { originReleaseOnce.Do(func() { close(originRelease) }) }
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write([]byte("x"))
				}
				return
			}
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-originRelease:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			releaseOrigin()
			origin.Close()
		})

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		admitted := make(chan struct{})
		releasePublish := make(chan struct{})
		var admittedOnce sync.Once
		var releaseOnce sync.Once
		releasePublishOnce := func() { releaseOnce.Do(func() { close(releasePublish) }) }
		t.Cleanup(releasePublishOnce)
		mgr.beforeQueuedPublish = func() {
			admittedOnce.Do(func() {
				close(admitted)
				<-releasePublish
			})
		}

		const id = "surgui-attempt-event-order-queued"
		const filename = "event-order-queued.bin"
		dir := t.TempDir()
		enqueued := make(chan error, 1)
		go func() {
			_, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
				URL: origin.URL + "/queued", Path: dir, Filename: filename,
			}, id)
			enqueued <- err
		}()
		select {
		case <-admitted:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue never reached held queued publication")
		}
		cancelDone := make(chan error, 1)
		go func() { cancelDone <- mgr.Cancel(id) }()
		select {
		case err := <-cancelDone:
			t.Fatalf("Cancel overtook held EventQueued publication: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil {
			t.Fatalf("record vanished before queued publication finished: %#v %v", record, err)
		}
		releasePublishOnce()
		select {
		case err := <-enqueued:
			if err != nil {
				t.Fatalf("enqueue after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue did not finish after releasing publication")
		}
		select {
		case err := <-cancelDone:
			if err != nil {
				t.Fatalf("Cancel after ordering barrier = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Cancel did not finish after releasing publication")
		}
		waitSurguiAttemptStoredRecordAbsent(t, id)
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)

		queuedBefore := false
		removedSeen := false
		deadline := time.After(10 * time.Second)
		barrierPublished := false
		orderingDone := false
		for !orderingDone {
			if removedSeen && !barrierPublished {
				barrierPublished = true
				if err := mgr.eventBus.Publish(types.DownloadEvent{
					Type: types.EventSystem, Message: "event-order-queued-barrier",
				}); err != nil {
					t.Fatalf("publish ordering barrier: %v", err)
				}
			}
			select {
			case event := <-observer:
				if event.DownloadID == id {
					switch event.Type {
					case types.EventQueued:
						if removedSeen {
							t.Fatal("observer received EventQueued after EventRemoved")
						}
						queuedBefore = true
					case types.EventResumed:
						if removedSeen {
							t.Fatal("observer received EventResumed after EventRemoved")
						}
					case types.EventRemoved:
						removedSeen = true
					}
				}
				if barrierPublished && event.Type == types.EventSystem && event.Message == "event-order-queued-barrier" {
					if !queuedBefore {
						t.Fatal("observer never received EventQueued before EventRemoved")
					}
					if !removedSeen {
						t.Fatal("observer barrier arrived before EventRemoved")
					}
					orderingDone = true
				}
			case <-deadline:
				t.Fatal("timed out waiting for terminal-aware queued event ordering")
			}
		}
	})

	t.Run("resumed", func(t *testing.T) {
		_ = setupEventStateDB(t)
		originRelease := make(chan struct{})
		var originReleaseOnce sync.Once
		releaseOrigin := func() { originReleaseOnce.Do(func() { close(originRelease) }) }
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write([]byte("x"))
				}
				return
			}
			w.Header().Set("Content-Length", "100")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-originRelease:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			releaseOrigin()
			origin.Close()
		})

		const id = "surgui-attempt-event-order-resumed"
		const filename = "event-order-resumed.bin"
		url := origin.URL + "/resumed"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		if err := os.WriteFile(target+types.IncompleteSuffix, []byte("partial"), 0o600); err != nil {
			t.Fatalf("seed incomplete file: %v", err)
		}
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}); err != nil {
			t.Fatalf("seed paused record: %v", err)
		}
		seedSurguiAttemptResumeDetail(t, id, url, target, filename, "paused")

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		admitted := make(chan struct{})
		releasePublish := make(chan struct{})
		var admittedOnce sync.Once
		var releaseOnce sync.Once
		releasePublishOnce := func() { releaseOnce.Do(func() { close(releasePublish) }) }
		t.Cleanup(releasePublishOnce)
		mgr.beforeResumedPublish = func() {
			admittedOnce.Do(func() {
				close(admitted)
				<-releasePublish
			})
		}

		resumed := make(chan error, 1)
		go func() { resumed <- mgr.Resume(id) }()
		select {
		case <-admitted:
		case <-time.After(10 * time.Second):
			t.Fatal("Resume never reached held resumed publication")
		}
		cancelDone := make(chan error, 1)
		go func() { cancelDone <- mgr.Cancel(id) }()
		select {
		case err := <-cancelDone:
			t.Fatalf("Cancel overtook held EventResumed publication: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil {
			t.Fatalf("record vanished before resumed publication finished: %#v %v", record, err)
		}
		if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
			t.Fatalf("identity retired before resumed publication finished: %q %v", state, err)
		}
		releasePublishOnce()
		select {
		case err := <-resumed:
			if err != nil {
				t.Fatalf("Resume after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Resume did not finish after releasing publication")
		}
		select {
		case err := <-cancelDone:
			if err != nil {
				t.Fatalf("Cancel after ordering barrier = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Cancel did not finish after releasing publication")
		}
		waitSurguiAttemptStoredRecordAbsent(t, id)
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)

		resumedBefore := false
		removedSeen := false
		deadline := time.After(10 * time.Second)
		barrierPublished := false
		orderingDone := false
		for !orderingDone {
			if removedSeen && !barrierPublished {
				barrierPublished = true
				if err := mgr.eventBus.Publish(types.DownloadEvent{
					Type: types.EventSystem, Message: "event-order-resumed-barrier",
				}); err != nil {
					t.Fatalf("publish ordering barrier: %v", err)
				}
			}
			select {
			case event := <-observer:
				if event.DownloadID == id {
					switch event.Type {
					case types.EventQueued:
						if removedSeen {
							t.Fatal("observer received EventQueued after EventRemoved")
						}
					case types.EventResumed:
						if removedSeen {
							t.Fatal("observer received EventResumed after EventRemoved")
						}
						resumedBefore = true
					case types.EventRemoved:
						removedSeen = true
					}
				}
				if barrierPublished && event.Type == types.EventSystem && event.Message == "event-order-resumed-barrier" {
					if !resumedBefore {
						t.Fatal("observer never received EventResumed before EventRemoved")
					}
					if !removedSeen {
						t.Fatal("observer barrier arrived before EventRemoved")
					}
					orderingDone = true
				}
			case <-deadline:
				t.Fatal("timed out waiting for terminal-aware resumed event ordering")
			}
		}
	})

	t.Run("queued_publication_bus_shutdown", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-queued-bus-shutdown"
			filename = "queued-bus-shutdown.bin"
			keepID   = "surgui-attempt-queued-bus-shutdown-keep"
		)
		keepURL := "https://example.invalid/queued-shutdown-keep"
		keepDir := t.TempDir()
		keepPath := filepath.Join(keepDir, "keep.bin")
		keepWorking := keepPath + types.IncompleteSuffix
		keepFinalBytes := []byte("unrelated final bytes must remain after queued publication failure")
		keepWorkingBytes := []byte("unrelated working bytes must remain after queued publication failure")
		if err := os.WriteFile(keepPath, keepFinalBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated final bytes: %v", err)
		}
		if err := os.WriteFile(keepWorking, keepWorkingBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated working bytes: %v", err)
		}
		keep := types.DownloadRecord{
			ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL),
			Filename: "keep.bin", OutputPath: keepDir, DestPath: keepPath, Status: "paused",
		}
		if err := store.AddToMasterList(keep); err != nil {
			t.Fatalf("seed unrelated master record: %v", err)
		}
		if err := store.SaveStateWithOptions(keepURL, keepPath, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed unrelated detail record: %v", err)
		}

		var probeGets atomic.Int32
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				return
			}
			if r.Header.Get("Range") != "" {
				probeGets.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		reservationBytes := []byte("queued working reservation bytes must remain byte-identical after publication failure")
		userPath := filepath.Join(dir, "unrelated-user.bin")
		userBytes := []byte("unrelated target directory user bytes must remain after queued publication failure")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		previousBeforeAdmission := attemptBeforeAdmissionHook
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
				t.Errorf("seed queued admission reservation bytes: %v", err)
			}
		}

		bus := NewEventBus()
		bus.Shutdown()
		pool := scheduler.New(bus.InputCh, 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		var shutdownOnce sync.Once
		shutdown := func() {
			shutdownOnce.Do(func() {
				if !shutdownSurguiCollisionNamingManager(t, mgr) {
					t.Error("scheduler workers still live; leaving global test hook installed")
					return
				}
				attemptBeforeAdmissionHook = previousBeforeAdmission
			})
		}
		t.Cleanup(shutdown)

		url := origin.URL + "/queued-shutdown"
		returnedID, returnedName, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      url,
			Path:     dir,
			Filename: filename,
			Headers:  map[string]string{"Authorization": "Bearer queued-shutdown-test"},
		}, id)
		if err == nil || !errors.Is(err, ErrAdmissionCommittedNotScheduled) || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.Canceled) {
			t.Fatalf("enqueue with stopped bus = %q %q %v, want committed-but-not-scheduled unconfirmed publication error", returnedID, returnedName, err)
		}
		if got, want := err.Error(), "download admission was committed but not scheduled; working reservation was retained"; got != want {
			t.Fatalf("queued publication failure error = %q, want %q", got, want)
		}
		if returnedID != "" || returnedName != "" {
			t.Fatalf("failed admission returned id=%q filename=%q, want empty", returnedID, returnedName)
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("queued publication failure admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		record, err := store.GetDownloadStrict(id)
		if err != nil || record == nil || record.URL != url || record.URLHash != store.URLHash(url) ||
			record.Filename != filename || record.DestPath != target || record.Status != "queued" {
			t.Fatalf("queued publication failure changed persisted record: %#v %v", record, err)
		}
		states, err := store.LoadStates([]string{id, keepID})
		if err != nil {
			t.Fatalf("load detail rows after queued publication failure: %v", err)
		}
		state := states[id]
		if state == nil || state.URL != url || state.DestPath != target || state.Filename != filename ||
			state.Status != "queued" || len(state.Headers) != 1 || state.Headers["Authorization"] != "Bearer queued-shutdown-test" {
			t.Fatalf("queued publication failure lost or changed queued header detail: %#v", state)
		}
		if keepState := states[keepID]; keepState == nil || keepState.URL != keep.URL || keepState.DestPath != keep.DestPath {
			t.Fatalf("queued publication failure changed unrelated detail state: %#v", keepState)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil || len(detailBefore) == 0 {
			t.Fatalf("read queued detail after publication failure: len=%d err=%v", len(detailBefore), err)
		}
		if info, err := os.Lstat(working); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("queued publication failure did not retain working reservation: %v %v", info, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("queued publication failure changed or removed working bytes: %q %v", data, err)
		}
		if _, err := os.Lstat(target); !os.IsNotExist(err) {
			t.Fatalf("queued publication failure created final destination: %v", err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 2 {
			t.Fatalf("queued publication failure changed target directory entries: %v %v", entries, err)
		}
		seenUser, seenReservation := false, false
		for _, entry := range entries {
			switch entry.Name() {
			case "unrelated-user.bin":
				seenUser = true
			case filename + types.IncompleteSuffix:
				seenReservation = true
			}
		}
		if !seenUser || !seenReservation {
			t.Fatalf("queued publication failure target directory entries = %v, want unrelated user file and retained reservation", entries)
		}
		if data, err := os.ReadFile(keepPath); err != nil || !bytes.Equal(data, keepFinalBytes) {
			t.Fatalf("queued publication failure changed unrelated final bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(keepWorking); err != nil || !bytes.Equal(data, keepWorkingBytes) {
			t.Fatalf("queued publication failure changed unrelated working bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("queued publication failure changed unrelated user bytes: %q %v", data, err)
		}
		if got := probeGets.Load(); got != 1 {
			t.Fatalf("queued publication failure preflight GET count = %d, want exactly 1", got)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("queued publication failure started %d worker GETs beyond preflight", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 || pool.ActiveCount() != 0 {
			t.Fatalf("queued publication failure left scheduler task: status=%#v all=%#v active=%d", status, pool.GetAll(), pool.ActiveCount())
		}
		if identityState, err := store.AttemptIdentityState(id); err != nil || identityState != "" {
			t.Fatalf("queued publication failure unexpectedly retired identity: %q %v", identityState, err)
		}
		shutdown()
		if got := probeGets.Load(); got != 1 || actualGets.Load() != 0 {
			t.Fatalf("queued publication failure after shutdown had probe=%d worker=%d GETs", got, actualGets.Load())
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("queued publication failure post-shutdown admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("queued publication failure post-shutdown changed queued detail bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("queued publication failure post-shutdown changed working bytes: %q %v", data, err)
		}
	})

	t.Run("queued_publication_bus_full_timeout", func(t *testing.T) {
		root := setupEventStateDB(t)
		const (
			id       = "surgui-attempt-queued-bus-full"
			filename = "queued-bus-full.bin"
			keepID   = "surgui-attempt-queued-bus-full-keep"
		)
		keepURL := "https://example.invalid/queued-full-keep"
		keepDir := t.TempDir()
		keepPath := filepath.Join(keepDir, "keep.bin")
		keepWorking := keepPath + types.IncompleteSuffix
		keepFinalBytes := []byte("unrelated final bytes must remain after queued publication timeout")
		keepWorkingBytes := []byte("unrelated working bytes must remain after queued publication timeout")
		if err := os.WriteFile(keepPath, keepFinalBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated final bytes: %v", err)
		}
		if err := os.WriteFile(keepWorking, keepWorkingBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated working bytes: %v", err)
		}
		keep := types.DownloadRecord{
			ID: keepID, URL: keepURL, URLHash: store.URLHash(keepURL),
			Filename: "keep.bin", OutputPath: keepDir, DestPath: keepPath, Status: "paused",
		}
		if err := store.AddToMasterList(keep); err != nil {
			t.Fatalf("seed unrelated master record: %v", err)
		}
		if err := store.SaveStateWithOptions(keepURL, keepPath, &keep, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed unrelated detail record: %v", err)
		}

		var probeGets atomic.Int32
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				return
			}
			if r.Header.Get("Range") != "" {
				probeGets.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		reservationBytes := []byte("queued working reservation bytes must remain byte-identical after publication timeout")
		userPath := filepath.Join(dir, "unrelated-user.bin")
		userBytes := []byte("unrelated target directory user bytes must remain after queued publication timeout")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		previousBeforeAdmission := attemptBeforeAdmissionHook
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
				t.Errorf("seed queued admission reservation bytes: %v", err)
			}
		}

		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		core, stopCore := bus.SubscribeLifecycle()
		_ = core
		sub := collisionReliableSubscription(bus)
		if sub == nil {
			t.Fatal("reliable lifecycle subscription was not registered")
		}
		fillerDones := collisionStartBackpressureFillers(bus, "attempt-queued-full", 1)
		var shutdownOnce sync.Once
		shutdown := func() {
			shutdownOnce.Do(func() {
				stopCore()
				if !shutdownSurguiCollisionNamingManager(t, mgr) {
					t.Error("scheduler workers still live; leaving global test hook installed")
					return
				}
				collisionWaitForFillers(t, fillerDones)
				attemptBeforeAdmissionHook = previousBeforeAdmission
			})
		}
		t.Cleanup(shutdown)
		if !collisionWaitForSaturatedBus(t, bus, sub, 3*time.Second) {
			t.Fatalf("event ingress did not saturate (ingress=%d/%d reliable=%d/%d)", len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
		}
		url := origin.URL + "/queued-full"
		returnedID, returnedName, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      url,
			Path:     dir,
			Filename: filename,
			Headers:  map[string]string{"Authorization": "Bearer queued-full-test"},
		}, id)
		if err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("enqueue with full bus = %q %q %v, want committed-but-not-scheduled bounded unconfirmed publication timeout", returnedID, returnedName, err)
		}
		if got, want := err.Error(), "download admission was committed but not scheduled; working reservation was retained"; got != want {
			t.Fatalf("queued publication timeout error = %q, want %q", got, want)
		}
		if returnedID != "" || returnedName != "" {
			t.Fatalf("timed-out admission returned id=%q filename=%q, want empty", returnedID, returnedName)
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("queued publication timeout admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		record, err := store.GetDownloadStrict(id)
		if err != nil || record == nil || record.URL != url || record.URLHash != store.URLHash(url) ||
			record.Filename != filename || record.DestPath != target || record.Status != "queued" {
			t.Fatalf("queued publication timeout changed persisted record: %#v %v", record, err)
		}
		states, err := store.LoadStates([]string{id, keepID})
		if err != nil {
			t.Fatalf("load detail rows after queued publication timeout: %v", err)
		}
		state := states[id]
		if state == nil || state.URL != url || state.DestPath != target || state.Filename != filename ||
			state.Status != "queued" || len(state.Headers) != 1 || state.Headers["Authorization"] != "Bearer queued-full-test" {
			t.Fatalf("queued publication timeout lost or changed queued header detail: %#v", state)
		}
		if keepState := states[keepID]; keepState == nil || keepState.URL != keep.URL || keepState.DestPath != keep.DestPath {
			t.Fatalf("queued publication timeout changed unrelated detail state: %#v", keepState)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil || len(detailBefore) == 0 {
			t.Fatalf("read queued detail after publication timeout: len=%d err=%v", len(detailBefore), err)
		}
		if info, err := os.Lstat(working); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("queued publication timeout did not retain working reservation: %v %v", info, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("queued publication timeout changed or removed working bytes: %q %v", data, err)
		}
		if _, err := os.Lstat(target); !os.IsNotExist(err) {
			t.Fatalf("queued publication timeout created final destination: %v", err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 2 {
			t.Fatalf("queued publication timeout changed target directory entries: %v %v", entries, err)
		}
		seenUser, seenReservation := false, false
		for _, entry := range entries {
			switch entry.Name() {
			case "unrelated-user.bin":
				seenUser = true
			case filename + types.IncompleteSuffix:
				seenReservation = true
			}
		}
		if !seenUser || !seenReservation {
			t.Fatalf("queued publication timeout target directory entries = %v, want unrelated user file and retained reservation", entries)
		}
		if data, err := os.ReadFile(keepPath); err != nil || !bytes.Equal(data, keepFinalBytes) {
			t.Fatalf("queued publication timeout changed unrelated final bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(keepWorking); err != nil || !bytes.Equal(data, keepWorkingBytes) {
			t.Fatalf("queued publication timeout changed unrelated working bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("queued publication timeout changed unrelated user bytes: %q %v", data, err)
		}
		if got := probeGets.Load(); got != 1 {
			t.Fatalf("queued publication timeout preflight GET count = %d, want exactly 1", got)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("queued publication timeout started %d worker GETs beyond preflight", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 || pool.ActiveCount() != 0 {
			t.Fatalf("queued publication timeout left scheduler task: status=%#v all=%#v active=%d", status, pool.GetAll(), pool.ActiveCount())
		}
		if identityState, err := store.AttemptIdentityState(id); err != nil || identityState != "" {
			t.Fatalf("queued publication timeout unexpectedly retired identity: %q %v", identityState, err)
		}
		shutdown()
		if got := probeGets.Load(); got != 1 || actualGets.Load() != 0 {
			t.Fatalf("queued publication timeout after shutdown had probe=%d worker=%d GETs", got, actualGets.Load())
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("queued publication timeout post-shutdown admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("queued publication timeout post-shutdown changed queued detail bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("queued publication timeout post-shutdown changed working bytes: %q %v", data, err)
		}
	})

	t.Run("resumed_publication_bus_shutdown", func(t *testing.T) {
		_ = setupEventStateDB(t)
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				return
			}
			if r.Header.Get("Range") != "" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(origin.Close)
		const id = "surgui-attempt-resumed-bus-shutdown"
		const filename = "resumed-bus-shutdown.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		partial := []byte("paused working bytes preserved across failed resume")
		if err := os.WriteFile(working, partial, 0o600); err != nil {
			t.Fatalf("seed paused working file: %v", err)
		}
		url := origin.URL + "/resumed-shutdown"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}); err != nil {
			t.Fatalf("seed paused record: %v", err)
		}
		seedSurguiAttemptResumeDetail(t, id, url, target, filename, "paused")
		bus := NewEventBus()
		bus.Shutdown()
		pool := scheduler.New(bus.InputCh, 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		t.Cleanup(mgr.Shutdown)
		err := mgr.Resume(id)
		if err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.Canceled) {
			t.Fatalf("resume with stopped bus = %v, want unconfirmed publication error", err)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("failed resumed admission started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("failed resumed admission left scheduler task: status=%#v all=%#v", status, pool.GetAll())
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("failed resumed admission changed paused record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
			t.Fatalf("failed resumed admission changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("failed resumed admission created final destination: %v", err)
		}
	})

	t.Run("resumed_publication_bus_full_timeout", func(t *testing.T) {
		_ = setupEventStateDB(t)
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				return
			}
			if r.Header.Get("Range") != "" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(origin.Close)
		const id = "surgui-attempt-resumed-bus-full"
		const filename = "resumed-bus-full.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		partial := []byte("paused working bytes preserved across timed-out resume")
		if err := os.WriteFile(working, partial, 0o600); err != nil {
			t.Fatalf("seed paused working file: %v", err)
		}
		url := origin.URL + "/resumed-full"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}); err != nil {
			t.Fatalf("seed paused record: %v", err)
		}
		seedSurguiAttemptResumeDetail(t, id, url, target, filename, "paused")
		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		core, stopCore := bus.SubscribeLifecycle()
		_ = core
		sub := collisionReliableSubscription(bus)
		if sub == nil {
			t.Fatal("reliable lifecycle subscription was not registered")
		}
		fillerDones := collisionStartBackpressureFillers(bus, "attempt-resumed-full", 1)
		t.Cleanup(func() {
			stopCore()
			mgr.Shutdown()
			collisionWaitForFillers(t, fillerDones)
		})
		if !collisionWaitForSaturatedBus(t, bus, sub, 3*time.Second) {
			t.Fatalf("event ingress did not saturate (ingress=%d/%d reliable=%d/%d)", len(bus.InputCh), cap(bus.InputCh), len(sub.critical), cap(sub.critical))
		}
		err := mgr.Resume(id)
		if err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("resume with full bus = %v, want bounded unconfirmed publication timeout", err)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("timed-out resumed admission started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("timed-out resumed admission left scheduler task: status=%#v all=%#v", status, pool.GetAll())
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "paused" {
			t.Fatalf("timed-out resumed admission changed paused record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
			t.Fatalf("timed-out resumed admission changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("timed-out resumed admission created final destination: %v", err)
		}
	})
}

func TestSurguiAttemptRetiredShortcutRequiresDurableDirectorySync(t *testing.T) {
	type registrySyncPlan struct {
		mu     sync.Mutex
		calls  map[string]int
		failAt map[string]map[int]bool
	}
	newPlan := func() *registrySyncPlan {
		return &registrySyncPlan{
			calls:  make(map[string]int),
			failAt: make(map[string]map[int]bool),
		}
	}
	install := func(t *testing.T, plan *registrySyncPlan) {
		t.Helper()
		restore := store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
			plan.mu.Lock()
			plan.calls[path]++
			call := plan.calls[path]
			fail := plan.failAt[path][call]
			plan.mu.Unlock()
			if fail {
				return fmt.Errorf("%w: injected retired-shortcut post-rename sync failure", store.ErrParentSyncUncertain)
			}
			return real(path)
		})
		t.Cleanup(restore)
	}
	setFailure := func(plan *registrySyncPlan, path string, call int) {
		plan.mu.Lock()
		if plan.failAt[path] == nil {
			plan.failAt[path] = make(map[int]bool)
		}
		plan.failAt[path][call] = true
		plan.mu.Unlock()
	}
	callCount := func(plan *registrySyncPlan, path string) int {
		plan.mu.Lock()
		defer plan.mu.Unlock()
		return plan.calls[path]
	}

	seed := func(t *testing.T, id, filename string) (string, string) {
		t.Helper()
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		url := "https://example.invalid/" + id
		if err := os.WriteFile(target, []byte("final bytes"), 0o600); err != nil {
			t.Fatalf("seed final file: %v", err)
		}
		if err := os.WriteFile(target+types.IncompleteSuffix, []byte("working bytes"), 0o600); err != nil {
			t.Fatalf("seed working file: %v", err)
		}
		record := types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}
		if err := store.AddToMasterList(record); err != nil {
			t.Fatalf("seed master record: %v", err)
		}
		if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
			t.Fatalf("seed detail state: %v", err)
		}
		return target, filepath.Dir(target)
	}

	t.Run("cancel_retired_shortcut", func(t *testing.T) {
		root := setupEventStateDB(t)
		registryPath := filepath.Join(root, "attempt-retirement.gob")
		plan := newPlan()
		install(t, plan)
		const id = "surgui-attempt-retired-cancel-shortcut"
		const filename = "retired-cancel-shortcut.bin"
		_, _ = seed(t, id, filename)
		mgr, _, _ := setupSurguiAttemptRuntime(t)

		// Pending write succeeds, metadata delete succeeds, then pending->retired
		// rename succeeds but its directory sync fails.
		setFailure(plan, registryPath, 2)
		if err := mgr.Cancel(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("Cancel with post-rename registry sync failure = %v, want ErrRemovalUnconfirmed", err)
		}
		if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
			t.Fatalf("visible retired state after failed sync = %q %v, want retired", state, err)
		}
		if !mgr.pool.RemovalSettled(id) {
			t.Fatal("failed retirement did not settle scheduler authority")
		}
		firstSyncs := callCount(plan, registryPath)

		// The retired shortcut must fail closed while the registry directory
		// sync still fails, preserving retry.
		setFailure(plan, registryPath, 3)
		if err := mgr.Cancel(id); !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("retired shortcut with repeated sync failure = %v, want ErrRemovalUnconfirmed", err)
		}
		if got := mgr.attemptSnapshot(id).phase; got != attemptPhaseRemovalPending {
			t.Fatalf("retired shortcut sync failure cleared retry authority: phase=%v", got)
		}
		if got := callCount(plan, registryPath); got <= firstSyncs {
			t.Fatalf("retired shortcut sync failure did not attempt directory sync: before=%d after=%d", firstSyncs, got)
		}
		failedSyncs := callCount(plan, registryPath)

		if err := mgr.Cancel(id); err != nil {
			t.Fatalf("retired shortcut retry after sync recovery = %v, want nil", err)
		}
		if got := callCount(plan, registryPath); got <= failedSyncs {
			t.Fatalf("retired shortcut success did not re-establish directory sync: before=%d after=%d", failedSyncs, got)
		}
		if got := mgr.attemptSnapshot(id).phase; got != attemptPhaseNone {
			t.Fatalf("retired shortcut success did not clear attempt state: phase=%v", got)
		}
	})

	t.Run("process_removal_retired_shortcut", func(t *testing.T) {
		root := setupEventStateDB(t)
		registryPath := filepath.Join(root, "attempt-retirement.gob")
		plan := newPlan()
		install(t, plan)
		const id = "surgui-attempt-retired-process-shortcut"
		const filename = "retired-process-shortcut.bin"
		_, _ = seed(t, id, filename)
		mgr, _, _ := setupSurguiAttemptRuntime(t)

		if err := store.BeginAttemptRetirement(id); err != nil {
			t.Fatalf("begin pending retirement fixture: %v", err)
		}
		if err := store.DeleteDownloadStateRecord(id); err != nil {
			t.Fatalf("delete metadata fixture: %v", err)
		}
		setFailure(plan, registryPath, 2)
		if err := store.CompleteAttemptRetirement(id); !errors.Is(err, store.ErrParentSyncUncertain) {
			t.Fatalf("complete fixture with injected sync failure = %v, want ErrParentSyncUncertain", err)
		}
		beforeRetiredShortcut := callCount(plan, registryPath)

		setFailure(plan, registryPath, 3)
		if err := mgr.publishAttemptRemoval(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id}); !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("process removal retired shortcut first sync failure = %v, want ErrRemovalUnconfirmed", err)
		}
		if got := callCount(plan, registryPath); got <= beforeRetiredShortcut {
			t.Fatalf("process removal retired shortcut did not attempt directory sync: before=%d after=%d", beforeRetiredShortcut, got)
		}
		firstFailed := callCount(plan, registryPath)

		setFailure(plan, registryPath, 4)
		if err := mgr.publishAttemptRemoval(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id}); !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("process removal retired shortcut repeated sync failure = %v, want ErrRemovalUnconfirmed", err)
		}
		if got := callCount(plan, registryPath); got <= firstFailed {
			t.Fatalf("process removal repeated retired shortcut did not reattempt sync: before=%d after=%d", firstFailed, got)
		}
		secondFailed := callCount(plan, registryPath)

		if err := mgr.publishAttemptRemoval(types.DownloadEvent{Type: types.EventRemoved, DownloadID: id}); err != nil {
			t.Fatalf("process removal retired shortcut retry after sync recovery = %v, want nil", err)
		}
		if got := callCount(plan, registryPath); got <= secondFailed {
			t.Fatalf("process removal retired shortcut success did not establish directory sync: before=%d after=%d", secondFailed, got)
		}
		if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementRetired {
			t.Fatalf("retired identity changed after confirmed shortcut: %q %v", state, err)
		}
	})
}

func TestSurguiAttemptMetadataWriteUncertainPreservesBothCopies(t *testing.T) {
	const payload = "source and target bytes must both remain byte-identical"
	seedCompleted := func(t *testing.T, id, filename, pendingCategoryMove string) (string, string, string) {
		t.Helper()
		root := setupEventStateDB(t)
		dir := t.TempDir()
		source := filepath.Join(dir, filename)
		if err := os.WriteFile(source, []byte(payload), 0o600); err != nil {
			t.Fatalf("seed source file: %v", err)
		}
		url := "https://example.invalid/" + id
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: source,
			Status: "completed", CompletedAt: time.Now().Unix(),
			PendingCategoryMove: pendingCategoryMove,
		}); err != nil {
			t.Fatalf("seed completed record: %v", err)
		}
		return root, source, filepath.Join(root, "master.gob")
	}
	checkBothCopies := func(t *testing.T, source, target string) {
		t.Helper()
		for _, path := range []string{source, target} {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read retained file %s: %v", path, err)
			}
			if string(data) != payload {
				t.Fatalf("retained file bytes changed at %s: %q", path, data)
			}
		}
	}
	installPostRenameFailure := func(t *testing.T, masterPath string) {
		t.Helper()
		var once sync.Once
		restore := store.SetParentDirSyncHookForTest(func(path string, real func(string) error) error {
			failed := false
			if path == masterPath {
				once.Do(func() { failed = true })
			}
			if failed {
				return errors.New("injected post-rename metadata sync failure")
			}
			return real(path)
		})
		t.Cleanup(restore)
	}

	t.Run("add_to_master_list_uncertain", func(t *testing.T) {
		const id = "surgui-attempt-add-master-uncertain"
		const filename = "add-master-uncertain.bin"
		targetDir := t.TempDir()
		target := filepath.Join(targetDir, filename)
		root, source, masterPath := seedCompleted(t, id, filename, targetDir)
		_ = root
		installPostRenameFailure(t, masterPath)
		url := "https://example.invalid/" + id
		err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: filepath.Dir(source), DestPath: source,
			Status: "completed",
		})
		if err == nil || !errors.Is(err, store.ErrMetadataWriteUnconfirmed) || !errors.Is(err, store.ErrParentSyncUncertain) {
			t.Fatalf("AddToMasterList post-rename sync failure = %v, want metadata-unconfirmed and parent-sync-uncertain", err)
		}
		record, readErr := store.GetDownloadStrict(id)
		if readErr != nil || record == nil || record.DestPath != target || record.PendingCategoryMove != "" || record.Status != "completed" {
			t.Fatalf("uncertain AddToMasterList metadata = %#v (err=%v), want completed target %s", record, readErr, target)
		}
		checkBothCopies(t, source, target)
	})

	t.Run("move_completed_category_uncertain", func(t *testing.T) {
		const id = "surgui-attempt-move-category-uncertain"
		const filename = "move-category-uncertain.bin"
		_, source, masterPath := seedCompleted(t, id, filename, "")
		installPostRenameFailure(t, masterPath)
		targetDir := t.TempDir()
		target := filepath.Join(targetDir, filename)
		err := store.MoveCompletedCategory(id, "Videos", targetDir)
		if err == nil || !errors.Is(err, store.ErrMetadataWriteUnconfirmed) || !errors.Is(err, store.ErrParentSyncUncertain) {
			t.Fatalf("MoveCompletedCategory post-rename sync failure = %v, want metadata-unconfirmed and parent-sync-uncertain", err)
		}
		record, readErr := store.GetDownloadStrict(id)
		if readErr != nil || record == nil || record.DestPath != target || record.CategoryOverride == nil || *record.CategoryOverride != "Videos" || record.PendingCategoryMove != "" {
			t.Fatalf("uncertain MoveCompletedCategory metadata = %#v (err=%v), want Videos target %s", record, readErr, target)
		}
		checkBothCopies(t, source, target)
	})

	t.Run("success_paths_unchanged", func(t *testing.T) {
		const id = "surgui-attempt-category-success"
		const filename = "category-success.bin"
		_, source, _ := seedCompleted(t, id, filename, "")
		targetDir := t.TempDir()
		target := filepath.Join(targetDir, filename)
		if err := store.MoveCompletedCategory(id, "Videos", targetDir); err != nil {
			t.Fatalf("successful MoveCompletedCategory = %v, want nil", err)
		}
		if _, err := os.Stat(source); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("successful category move retained source: %v", err)
		}
		if data, err := os.ReadFile(target); err != nil || string(data) != payload {
			t.Fatalf("successful category move target = %q (err=%v)", data, err)
		}
		record, readErr := store.GetDownloadStrict(id)
		if readErr != nil || record == nil || record.DestPath != target || record.CategoryOverride == nil || *record.CategoryOverride != "Videos" {
			t.Fatalf("successful category metadata = %#v (err=%v)", record, readErr)
		}

		const addID = "surgui-attempt-add-success"
		const addFilename = "add-success.bin"
		addTargetDir := t.TempDir()
		addTarget := filepath.Join(addTargetDir, addFilename)
		_, addSource, _ := seedCompleted(t, addID, addFilename, addTargetDir)
		url := "https://example.invalid/" + addID
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: addID, URL: url, URLHash: store.URLHash(url),
			Filename: addFilename, OutputPath: filepath.Dir(addSource), DestPath: addSource,
			Status: "completed",
		}); err != nil {
			t.Fatalf("successful AddToMasterList pending move = %v, want nil", err)
		}
		if _, err := os.Stat(addSource); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("successful AddToMasterList move retained source: %v", err)
		}
		if data, err := os.ReadFile(addTarget); err != nil || string(data) != payload {
			t.Fatalf("successful AddToMasterList target = %q (err=%v)", data, err)
		}
		addRecord, readErr := store.GetDownloadStrict(addID)
		if readErr != nil || addRecord == nil || addRecord.DestPath != addTarget || addRecord.PendingCategoryMove != "" {
			t.Fatalf("successful AddToMasterList metadata = %#v (err=%v)", addRecord, readErr)
		}
	})
}

func waitSurguiAttemptObserverSequence(t *testing.T, bus *EventBus, observer <-chan types.DownloadEvent, id string, terminal types.EventType, barrier string) []types.EventType {
	t.Helper()
	var seq []types.EventType
	terminalSeen := false
	barrierPublished := false
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case event, ok := <-observer:
			if !ok {
				t.Fatal("observer closed before terminal ordering sequence completed")
			}
			if event.DownloadID == id {
				seq = append(seq, event.Type)
				if event.Type == terminal && !terminalSeen {
					terminalSeen = true
					if err := bus.Publish(types.DownloadEvent{Type: types.EventSystem, Message: barrier}); err != nil {
						t.Fatalf("publish observer ordering barrier: %v", err)
					}
					barrierPublished = true
				}
			}
			if barrierPublished && event.Type == types.EventSystem && event.Message == barrier {
				return seq
			}
		case <-deadline.C:
			t.Fatalf("timed out waiting for observer terminal %v and ordering barrier", terminal)
		}
	}
}

func TestSurguiAttemptEventOrderingFastCompletionAndPauseCancel(t *testing.T) {
	t.Run("queued_fast_completion", func(t *testing.T) {
		_ = setupEventStateDB(t)
		payload := []byte("fast completion payload")
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				if r.Method != http.MethodHead {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(payload)
				}
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		t.Cleanup(origin.Close)

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		admitted := make(chan struct{})
		releasePublish := make(chan struct{})
		var admittedOnce sync.Once
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePublish) }) }
		t.Cleanup(release)
		mgr.beforeQueuedPublish = func() {
			admittedOnce.Do(func() {
				close(admitted)
				<-releasePublish
			})
		}

		const id = "surgui-attempt-fast-queued"
		const filename = "fast-queued.bin"
		dir := t.TempDir()
		enqueued := make(chan error, 1)
		go func() {
			_, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
				URL: origin.URL + "/fast-queued", Path: dir, Filename: filename,
			}, id)
			enqueued <- err
		}()
		select {
		case <-admitted:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue never reached held queued publication")
		}
		if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
			t.Fatalf("held publication status = %#v, want queued reservation", status)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("task became runnable before queued announcement: actual GETs=%d", got)
		}
		if err := mgr.eventBus.Publish(types.DownloadEvent{Type: types.EventProgress, DownloadID: "unrelated-progress", Message: "progress-before-release"}); err != nil {
			t.Fatalf("publish unrelated progress: %v", err)
		}
		progressDeadline := time.NewTimer(5 * time.Second)
		progressSeen := false
		for !progressSeen {
			select {
			case event := <-observer:
				if event.Type == types.EventProgress && event.DownloadID == "unrelated-progress" && event.Message == "progress-before-release" {
					progressSeen = true
				}
			case <-progressDeadline.C:
				t.Fatal("unrelated progress was blocked by held queued publication")
			}
		}
		progressDeadline.Stop()
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("task ran while queued publication was held: actual GETs=%d", got)
		}

		release()
		select {
		case err := <-enqueued:
			if err != nil {
				t.Fatalf("enqueue after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue did not finish after releasing publication")
		}
		waitSurguiAttemptCondition(t, "fast queued completion", func() bool {
			return collisionDownloadStatus(id) == "completed"
		})
		seq := waitSurguiAttemptObserverSequence(t, mgr.eventBus, observer, id, types.EventComplete, "attempt-order-fast-queued-barrier")
		queuedIndex, completeIndex := -1, -1
		for i, typ := range seq {
			if typ == types.EventQueued && queuedIndex == -1 {
				queuedIndex = i
			}
			if typ == types.EventComplete && completeIndex == -1 {
				completeIndex = i
			}
			if completeIndex != -1 && (typ == types.EventQueued || typ == types.EventResumed) {
				t.Fatalf("queued fast-completion observer sequence = %v, queued/resumed observable after EventComplete", seq)
			}
		}
		if queuedIndex == -1 || completeIndex == -1 || queuedIndex > completeIndex {
			t.Fatalf("queued fast-completion observer sequence = %v, want EventQueued before EventComplete", seq)
		}
		if shutdownSurguiCollisionNamingManager(t, mgr) != true {
			t.Fatal("manager teardown hung after fast completion")
		}
	})

	t.Run("resumed_fast_completion", func(t *testing.T) {
		_ = setupEventStateDB(t)
		payload := []byte("fast resumed completion payload")
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/octet-stream")
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				if r.Method != http.MethodHead {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write(payload)
				}
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload)
		}))
		t.Cleanup(origin.Close)

		const id = "surgui-attempt-fast-resumed"
		const filename = "fast-resumed.bin"
		url := origin.URL + "/fast-resumed"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		if err := os.WriteFile(target+types.IncompleteSuffix, []byte{}, 0o600); err != nil {
			t.Fatalf("seed empty working file: %v", err)
		}
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "paused",
		}); err != nil {
			t.Fatalf("seed paused record: %v", err)
		}
		seedSurguiAttemptResumeDetail(t, id, url, target, filename, "paused")

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		admitted := make(chan struct{})
		releasePublish := make(chan struct{})
		var admittedOnce sync.Once
		var releaseOnce sync.Once
		release := func() { releaseOnce.Do(func() { close(releasePublish) }) }
		t.Cleanup(release)
		mgr.beforeResumedPublish = func() {
			admittedOnce.Do(func() {
				close(admitted)
				<-releasePublish
			})
		}

		resumed := make(chan error, 1)
		go func() { resumed <- mgr.Resume(id) }()
		select {
		case <-admitted:
		case <-time.After(10 * time.Second):
			t.Fatal("Resume never reached held resumed publication")
		}
		if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
			t.Fatalf("held resumed publication status = %#v, want queued reservation", status)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("resumed task became runnable before resumed announcement: actual GETs=%d", got)
		}
		release()
		select {
		case err := <-resumed:
			if err != nil {
				t.Fatalf("Resume after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Resume did not finish after releasing publication")
		}
		waitSurguiAttemptCondition(t, "fast resumed completion", func() bool {
			return collisionDownloadStatus(id) == "completed"
		})
		seq := waitSurguiAttemptObserverSequence(t, mgr.eventBus, observer, id, types.EventComplete, "attempt-order-fast-resumed-barrier")
		resumedIndex, completeIndex := -1, -1
		for i, typ := range seq {
			if typ == types.EventResumed && resumedIndex == -1 {
				resumedIndex = i
			}
			if typ == types.EventComplete && completeIndex == -1 {
				completeIndex = i
			}
			if completeIndex != -1 && (typ == types.EventQueued || typ == types.EventResumed) {
				t.Fatalf("resumed fast-completion observer sequence = %v, queued/resumed observable after EventComplete", seq)
			}
		}
		if resumedIndex == -1 || completeIndex == -1 || resumedIndex > completeIndex {
			t.Fatalf("resumed fast-completion observer sequence = %v, want EventResumed before EventComplete", seq)
		}
	})

	t.Run("pause_vs_cancel", func(t *testing.T) {
		_ = setupEventStateDB(t)
		blockerRelease := make(chan struct{})
		var blockerOnce sync.Once
		releaseBlocker := func() { blockerOnce.Do(func() { close(blockerRelease) }) }
		blockerOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write([]byte("x"))
				}
				return
			}
			w.Header().Set("Content-Length", "1000000")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-blockerRelease:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			releaseBlocker()
			blockerOrigin.Close()
		})
		payload := []byte("queued target payload")
		targetOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write(payload)
			}
		}))
		t.Cleanup(targetOrigin.Close)

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL: blockerOrigin.URL + "/blocker", Path: t.TempDir(), Filename: "blocker.bin",
		}, "surgui-attempt-pause-cancel-blocker"); err != nil {
			t.Fatalf("enqueue blocker: %v", err)
		}
		waitSurguiAttemptCondition(t, "blocker active", func() bool {
			status := pool.GetStatus("surgui-attempt-pause-cancel-blocker")
			return status != nil && status.Status == "downloading"
		})

		const id = "surgui-attempt-pause-cancel-target"
		const filename = "pause-cancel-target.bin"
		if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL: targetOrigin.URL + "/target", Path: t.TempDir(), Filename: filename,
		}, id); err != nil {
			t.Fatalf("enqueue queued target: %v", err)
		}
		waitSurguiAttemptCondition(t, "target queued behind blocker", func() bool {
			status := pool.GetStatus(id)
			return status != nil && status.Status == "queued"
		})

		pausedAdmitted := make(chan struct{})
		releasePaused := make(chan struct{})
		var pausedOnce sync.Once
		var releasePausedOnce sync.Once
		releasePausedPublish := func() { releasePausedOnce.Do(func() { close(releasePaused) }) }
		t.Cleanup(releasePausedPublish)
		mgr.beforePausedPublish = func() {
			pausedOnce.Do(func() {
				close(pausedAdmitted)
				<-releasePaused
			})
		}

		pauseDone := make(chan error, 1)
		go func() { pauseDone <- mgr.Pause(id) }()
		select {
		case <-pausedAdmitted:
		case <-time.After(10 * time.Second):
			t.Fatal("Pause never reached held EventPaused publication")
		}
		cancelDone := make(chan error, 1)
		go func() { cancelDone <- mgr.Cancel(id) }()
		select {
		case err := <-cancelDone:
			t.Fatalf("Cancel overtook held Pause publication: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil {
			t.Fatalf("record vanished before paused publication finished: %#v %v", record, err)
		}
		if state, err := store.AttemptIdentityState(id); err != nil || state != "" {
			t.Fatalf("identity changed before paused publication finished: %q %v", state, err)
		}

		var seq []types.EventType
		if err := mgr.eventBus.Publish(types.DownloadEvent{Type: types.EventProgress, DownloadID: "unrelated-progress", Message: "progress-during-pause"}); err != nil {
			t.Fatalf("publish unrelated progress during held Pause: %v", err)
		}
		progressDeadline := time.NewTimer(5 * time.Second)
		progressSeen := false
		for !progressSeen {
			select {
			case event := <-observer:
				if event.DownloadID == id {
					seq = append(seq, event.Type)
				}
				if event.Type == types.EventProgress && event.DownloadID == "unrelated-progress" && event.Message == "progress-during-pause" {
					progressSeen = true
				}
			case <-progressDeadline.C:
				t.Fatal("unrelated progress was blocked by held Pause publication")
			}
		}
		progressDeadline.Stop()

		releasePausedPublish()
		select {
		case err := <-pauseDone:
			if err != nil {
				t.Fatalf("Pause after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Pause did not finish after releasing publication")
		}
		select {
		case err := <-cancelDone:
			if err != nil {
				t.Fatalf("Cancel after Pause publication barrier = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Cancel did not finish after Pause publication barrier")
		}
		waitSurguiAttemptStoredRecordAbsent(t, id)
		waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)

		removedDeadline := time.NewTimer(10 * time.Second)
		removedSeen := false
		for !removedSeen {
			select {
			case event := <-observer:
				if event.DownloadID == id {
					seq = append(seq, event.Type)
					if event.Type == types.EventRemoved {
						removedSeen = true
					}
				}
			case <-removedDeadline.C:
				t.Fatal("timed out waiting for EventRemoved observer delivery")
			}
		}
		removedDeadline.Stop()
		if err := mgr.eventBus.Publish(types.DownloadEvent{Type: types.EventSystem, Message: "attempt-order-pause-cancel-barrier"}); err != nil {
			t.Fatalf("publish pause/cancel ordering barrier: %v", err)
		}
		barrierDeadline := time.NewTimer(10 * time.Second)
		barrierSeen := false
		for !barrierSeen {
			select {
			case event := <-observer:
				if event.DownloadID == id {
					seq = append(seq, event.Type)
				}
				if event.Type == types.EventSystem && event.Message == "attempt-order-pause-cancel-barrier" {
					barrierSeen = true
				}
			case <-barrierDeadline.C:
				t.Fatal("timed out waiting for pause/cancel ordering barrier")
			}
		}
		barrierDeadline.Stop()
		pausedIndex, removedIndex := -1, -1
		for i, typ := range seq {
			if typ == types.EventPaused && pausedIndex == -1 {
				pausedIndex = i
			}
			if typ == types.EventRemoved {
				if removedIndex == -1 {
					removedIndex = i
				} else if i > removedIndex {
					t.Fatalf("observer sequence = %v, duplicate EventRemoved", seq)
				}
			}
			if typ == types.EventPaused && removedIndex != -1 {
				t.Fatalf("observer sequence = %v, EventPaused observed after EventRemoved", seq)
			}
		}
		if pausedIndex == -1 || removedIndex == -1 || pausedIndex > removedIndex {
			t.Fatalf("observer sequence = %v, want EventPaused before EventRemoved", seq)
		}
		if err := mgr.Pause(id); !errors.Is(err, types.ErrNotFound) {
			t.Fatalf("Pause after removal = %v, want ErrNotFound", err)
		}
		if !pool.RemovalSettled(id) {
			t.Fatal("Pause/Cancel removal left scheduler authority")
		}
		releaseBlocker()
	})

	t.Run("pause_then_resume_waits_for_paused_publication", func(t *testing.T) {
		_ = setupEventStateDB(t)
		blockerRelease := make(chan struct{})
		var blockerOnce sync.Once
		releaseBlocker := func() { blockerOnce.Do(func() { close(blockerRelease) }) }
		blockerOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
				w.Header().Set("Content-Length", "1")
				w.WriteHeader(http.StatusOK)
				if r.Method != http.MethodHead {
					_, _ = w.Write([]byte("x"))
				}
				return
			}
			w.Header().Set("Content-Length", "1000000")
			w.WriteHeader(http.StatusOK)
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
			select {
			case <-blockerRelease:
			case <-r.Context().Done():
			}
		}))
		t.Cleanup(func() {
			releaseBlocker()
			blockerOrigin.Close()
		})
		targetOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("abc"))
			}
		}))
		t.Cleanup(targetOrigin.Close)

		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		observer, stopObserver := mgr.eventBus.Subscribe()
		t.Cleanup(stopObserver)

		if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL: blockerOrigin.URL + "/blocker", Path: t.TempDir(), Filename: "blocker.bin",
		}, "surgui-attempt-pause-resume-blocker"); err != nil {
			t.Fatalf("enqueue blocker: %v", err)
		}
		waitSurguiAttemptCondition(t, "blocker active", func() bool {
			status := pool.GetStatus("surgui-attempt-pause-resume-blocker")
			return status != nil && status.Status == "downloading"
		})

		const id = "surgui-attempt-pause-resume-target"
		const filename = "pause-resume-target.bin"
		targetDir := t.TempDir()
		targetPath := filepath.Join(targetDir, filename)
		if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL: targetOrigin.URL + "/target", Path: targetDir, Filename: filename,
		}, id); err != nil {
			t.Fatalf("enqueue queued target: %v", err)
		}
		waitSurguiAttemptCondition(t, "target queued behind blocker", func() bool {
			status := pool.GetStatus(id)
			return status != nil && status.Status == "queued"
		})
		seedSurguiAttemptResumeDetail(t, id, targetOrigin.URL+"/target", targetPath, filename, "queued")

		pausedAdmitted := make(chan struct{})
		releasePaused := make(chan struct{})
		var pausedOnce sync.Once
		var releasePausedOnce sync.Once
		releasePausedPublish := func() { releasePausedOnce.Do(func() { close(releasePaused) }) }
		t.Cleanup(releasePausedPublish)
		mgr.beforePausedPublish = func() {
			pausedOnce.Do(func() {
				close(pausedAdmitted)
				<-releasePaused
			})
		}

		pauseDone := make(chan error, 1)
		go func() { pauseDone <- mgr.Pause(id) }()
		select {
		case <-pausedAdmitted:
		case <-time.After(10 * time.Second):
			t.Fatal("Pause never reached held EventPaused publication")
		}

		resumeDone := make(chan error, 1)
		go func() { resumeDone <- mgr.Resume(id) }()
		select {
		case err := <-resumeDone:
			t.Fatalf("Resume returned while EventPaused publication still pending: %v", err)
		case <-time.After(50 * time.Millisecond):
		}
		if !mgr.attemptPublicationPending(id) {
			t.Fatal("paused publication was not pending at resume barrier")
		}
		var seq []types.EventType
		if err := mgr.eventBus.Publish(types.DownloadEvent{
			Type: types.EventProgress, DownloadID: "unrelated-progress", Message: "progress-during-pause-resume",
		}); err != nil {
			t.Fatalf("publish unrelated progress during held pause/resume: %v", err)
		}
		progressDeadline := time.NewTimer(5 * time.Second)
		progressSeen := false
		for !progressSeen {
			select {
			case event := <-observer:
				if event.DownloadID == id {
					seq = append(seq, event.Type)
				}
				if event.Type == types.EventProgress && event.DownloadID == "unrelated-progress" && event.Message == "progress-during-pause-resume" {
					progressSeen = true
				}
			case <-progressDeadline.C:
				t.Fatal("unrelated progress was blocked while Resume waited for paused publication")
			}
		}
		progressDeadline.Stop()
		for _, typ := range seq {
			if typ == types.EventResumed {
				t.Fatal("EventResumed was observed before paused publication settled")
			}
		}

		releasePausedPublish()
		select {
		case err := <-pauseDone:
			if err != nil {
				t.Fatalf("Pause after held publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Pause did not finish after releasing publication")
		}
		select {
		case err := <-resumeDone:
			if err != nil {
				t.Fatalf("Resume after paused publication = %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("Resume did not finish after paused publication settled")
		}
		if err := mgr.eventBus.Publish(types.DownloadEvent{Type: types.EventSystem, Message: "attempt-order-pause-resume-barrier"}); err != nil {
			t.Fatalf("publish pause/resume ordering barrier: %v", err)
		}
		barrierDeadline := time.NewTimer(10 * time.Second)
		barrierSeen := false
		for !barrierSeen {
			select {
			case event := <-observer:
				if event.DownloadID == id {
					seq = append(seq, event.Type)
				}
				if event.Type == types.EventSystem && event.Message == "attempt-order-pause-resume-barrier" {
					barrierSeen = true
				}
			case <-barrierDeadline.C:
				t.Fatal("timed out waiting for pause/resume ordering barrier")
			}
		}
		barrierDeadline.Stop()
		want := []types.EventType{types.EventQueued, types.EventPaused, types.EventResumed}
		if len(seq) != len(want) {
			t.Fatalf("target observer sequence = %v, want exact %v", seq, want)
		}
		for i := range want {
			if seq[i] != want[i] {
				t.Fatalf("target observer sequence = %v, want exact %v", seq, want)
			}
		}
		releaseBlocker()
	})

	t.Run("pause_publication_timeout_records_unconfirmed_resume_failure", func(t *testing.T) {
		_ = setupEventStateDB(t)
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				return
			}
			if r.Header.Get("Range") != "" {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(origin.Close)
		const id = "surgui-attempt-pause-timeout"
		const filename = "pause-timeout.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		partial := []byte("queued working bytes preserved across unconfirmed pause")
		if err := os.WriteFile(working, partial, 0o600); err != nil {
			t.Fatalf("seed queued working file: %v", err)
		}
		url := origin.URL + "/pause-timeout"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "queued",
		}); err != nil {
			t.Fatalf("seed queued record: %v", err)
		}
		ctx, cancel := context.WithCancel(context.Background())
		bus := &EventBus{InputCh: make(chan types.DownloadEvent, 1), ctx: ctx, cancel: cancel, listeners: make(map[*eventSubscription]struct{})}
		bus.InputCh <- types.DownloadEvent{Type: types.EventSystem, Message: "fill-paused-timeout"}
		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		t.Cleanup(mgr.Shutdown)

		if err := mgr.Pause(id); err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Pause with full bus = %v, want bounded unconfirmed publication timeout", err)
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "queued" {
			t.Fatalf("failed Pause changed queued record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
			t.Fatalf("failed Pause changed working bytes: %q %v", data, err)
		}
		select {
		case <-bus.InputCh:
		default:
			t.Fatal("timed-out Pause unexpectedly enqueued a paused event")
		}
		if err := mgr.Resume(id); err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) {
			t.Fatalf("Resume after failed Pause = %v, want explicit unconfirmed failure", err)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("Resume after failed Pause started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("Resume after failed Pause left scheduler task: status=%#v all=%#v", status, pool.GetAll())
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "queued" {
			t.Fatalf("Resume after failed Pause changed record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
			t.Fatalf("Resume after failed Pause changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("Resume after failed Pause created final destination: %v", err)
		}
	})

	t.Run("pause_publication_bus_shutdown_returns_unconfirmed", func(t *testing.T) {
		_ = setupEventStateDB(t)
		const id = "surgui-attempt-pause-bus-shutdown"
		const filename = "pause-bus-shutdown.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		partial := []byte("queued bytes preserved across shutdown pause")
		if err := os.WriteFile(working, partial, 0o600); err != nil {
			t.Fatalf("seed queued working file: %v", err)
		}
		url := "https://example.invalid/pause-bus-shutdown"
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filename, OutputPath: dir, DestPath: target, Status: "queued",
		}); err != nil {
			t.Fatalf("seed queued record: %v", err)
		}
		bus := NewEventBus()
		bus.Shutdown()
		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		t.Cleanup(mgr.Shutdown)
		if err := mgr.Pause(id); err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(err, context.Canceled) {
			t.Fatalf("Pause with stopped bus = %v, want unconfirmed publication error", err)
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "queued" {
			t.Fatalf("failed Pause changed queued record: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, partial) {
			t.Fatalf("failed Pause changed working bytes: %q %v", data, err)
		}
		if err := mgr.Resume(id); err == nil || !errors.Is(err, types.ErrLifecycleEventUnconfirmed) {
			t.Fatalf("Resume after failed Pause = %v, want explicit unconfirmed failure", err)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("Resume after failed Pause left scheduler task: status=%#v all=%#v", status, pool.GetAll())
		}
	})

	t.Run("queued_publication_failure_waits_for_concurrent_resume", func(t *testing.T) {
		root := setupEventStateDB(t)
		const id = "surgui-attempt-queued-held-resume"
		const filename = "queued-held-resume.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		reservationBytes := []byte("owned working reservation bytes must survive held queued publication failure")
		unrelatedWorking := filepath.Join(dir, "other-owned.bin") + types.IncompleteSuffix
		ownedBytes := []byte("other attempt owned bytes must stay intact through queued publication")
		if err := os.WriteFile(unrelatedWorking, ownedBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated owned working bytes: %v", err)
		}
		userPath := filepath.Join(dir, "unrelated-user.bin")
		userBytes := []byte("unrelated user bytes must stay intact through queued publication")
		if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
			t.Fatalf("seed unrelated target user bytes: %v", err)
		}

		var probeGets atomic.Int32
		var actualGets atomic.Int32
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.Header.Get("Range") != "" {
				probeGets.Add(1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("abc"))
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

		previousBeforeAdmission := attemptBeforeAdmissionHook
		attemptBeforeAdmissionHook = func(candidate string) {
			if candidate != id {
				return
			}
			if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
				t.Errorf("seed held queued reservation bytes: %v", err)
			}
		}

		bus := NewEventBus()
		pool := scheduler.New(bus.InputCh, 1)
		mgr := NewLifecycleManager(pool, bus, config.DefaultSettings())
		held := make(chan struct{})
		releaseHeld := make(chan struct{})
		var heldOnce sync.Once
		var releaseHeldOnce sync.Once
		releasePublication := func() { releaseHeldOnce.Do(func() { close(releaseHeld) }) }
		var shutdownOnce sync.Once
		shutdown := func() {
			shutdownOnce.Do(func() {
				releasePublication()
				if !shutdownSurguiCollisionNamingManager(t, mgr) {
					t.Error("scheduler workers still live; leaving global test hook installed")
					return
				}
				attemptBeforeAdmissionHook = previousBeforeAdmission
			})
		}
		t.Cleanup(shutdown)
		mgr.beforeQueuedPublish = func() {
			heldOnce.Do(func() {
				close(held)
				<-releaseHeld
			})
		}

		url := origin.URL + "/queued-held-resume"
		type enqueueResult struct {
			id       string
			filename string
			err      error
		}
		enqueued := make(chan enqueueResult, 1)
		go func() {
			gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
				URL:      url,
				Path:     dir,
				Filename: filename,
				Headers:  map[string]string{"Authorization": "Bearer queued-held-resume-test"},
			}, id)
			enqueued <- enqueueResult{id: gotID, filename: gotFilename, err: err}
		}()
		select {
		case <-held:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue never reached held queued publication")
		}
		if got := probeGets.Load(); got != 1 {
			t.Fatalf("held queued publication preflight GET count = %d, want exactly 1", got)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("held queued publication started %d worker GETs beyond preflight", got)
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("held queued publication admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		record, err := store.GetDownloadStrict(id)
		if err != nil || record == nil || record.URL != url || record.URLHash != store.URLHash(url) ||
			record.Filename != filename || record.DestPath != target || record.Status != "queued" {
			t.Fatalf("held queued publication record = %#v %v", record, err)
		}
		states, err := store.LoadStates([]string{id})
		if err != nil {
			t.Fatalf("load held queued detail: %v", err)
		}
		state := states[id]
		if state == nil || state.URL != url || state.DestPath != target || state.Filename != filename ||
			state.Status != "queued" || len(state.Headers) != 1 || state.Headers["Authorization"] != "Bearer queued-held-resume-test" {
			t.Fatalf("held queued publication lost or changed header detail: %#v", state)
		}
		detailPath := filepath.Join(root, "details", id+".gob")
		detailBefore, err := os.ReadFile(detailPath)
		if err != nil || len(detailBefore) == 0 {
			t.Fatalf("read held queued detail: len=%d err=%v", len(detailBefore), err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("held queued publication changed reservation bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
			t.Fatalf("held queued publication changed unrelated owned bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("held queued publication changed unrelated user bytes: %q %v", data, err)
		}
		if _, err := os.Lstat(target); !os.IsNotExist(err) {
			t.Fatalf("held queued publication created final destination: %v", err)
		}
		if !mgr.attemptPublicationPending(id) {
			t.Fatal("held queued publication was not registered")
		}
		if users := collisionDownloadLockUsers(mgr, id); users != 0 {
			t.Fatalf("held queued publication retained %d download lock user(s), want 0", users)
		}
		if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
			t.Fatalf("held queued publication scheduler status = %#v, want non-runnable queued task", status)
		}

		testUnlock := mgr.lockDownload(id)
		testLockHeld := true
		defer func() {
			if testLockHeld {
				testUnlock()
			}
		}()
		resumed := make(chan error, 1)
		go func() { resumed <- mgr.Resume(id) }()
		deadline := time.Now().Add(5 * time.Second)
		for collisionDownloadLockUsers(mgr, id) < 2 {
			select {
			case err := <-resumed:
				t.Fatalf("concurrent Resume completed while queued publication was held: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("concurrent Resume never reached download authority (users=%d)", collisionDownloadLockUsers(mgr, id))
			}
			time.Sleep(time.Millisecond)
		}
		testUnlock()
		testLockHeld = false
		for collisionDownloadLockUsers(mgr, id) > 0 {
			select {
			case err := <-resumed:
				t.Fatalf("concurrent Resume completed while queued publication was held: %v", err)
			default:
			}
			if time.Now().After(deadline) {
				t.Fatalf("concurrent Resume did not release download lock while awaiting publication (users=%d)", collisionDownloadLockUsers(mgr, id))
			}
			time.Sleep(time.Millisecond)
		}
		select {
		case err := <-resumed:
			t.Fatalf("concurrent Resume completed while queued publication was held: %v", err)
		case <-time.After(100 * time.Millisecond):
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("concurrent Resume started %d worker GETs during held publication", got)
		}
		if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "queued" {
			t.Fatalf("held queued publication lost queued record during Resume wait: %#v %v", record, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("concurrent Resume changed reservation bytes during held publication: %q %v", data, err)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("concurrent Resume changed queued detail bytes during held publication: %q %v", data, err)
		}
		var resumeErr error
		select {
		case resumeErr = <-resumed:
		case <-time.After(10 * time.Second):
			t.Fatal("concurrent Resume did not finish its bounded publication wait")
		}
		if !errors.Is(resumeErr, types.ErrRemovalUnconfirmed) {
			t.Fatalf("concurrent Resume during held queued publication = %v, want ErrRemovalUnconfirmed", resumeErr)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("concurrent Resume timeout started %d worker GETs", got)
		}
		if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
			t.Fatalf("concurrent Resume timeout changed scheduler status: %#v", status)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("concurrent Resume timeout changed reservation bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("concurrent Resume timeout changed queued detail bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
			t.Fatalf("concurrent Resume timeout changed unrelated owned bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("concurrent Resume timeout changed unrelated user bytes: %q %v", data, err)
		}
		if _, err := os.Lstat(target); !os.IsNotExist(err) {
			t.Fatalf("concurrent Resume timeout created final destination: %v", err)
		}

		bus.cancel()
		releasePublication()
		var result enqueueResult
		select {
		case result = <-enqueued:
		case <-time.After(10 * time.Second):
			t.Fatal("enqueue did not finish held queued publication failure")
		}
		if result.id != "" || result.filename != "" {
			t.Fatalf("failed held queued publication returned id=%q filename=%q, want empty", result.id, result.filename)
		}
		if result.err == nil || !errors.Is(result.err, types.ErrLifecycleEventUnconfirmed) || !errors.Is(result.err, context.Canceled) {
			t.Fatalf("held queued publication failure = %v, want unconfirmed canceled publication error", result.err)
		}
		if got, want := result.err.Error(), "download admission was committed but not scheduled; working reservation was retained"; got != want {
			t.Fatalf("held queued publication failure error = %q, want %q", got, want)
		}
		if mgr.attemptPublicationPending(id) {
			t.Fatal("held queued publication failure left publication authority registered")
		}
		if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
			t.Fatalf("held queued publication failure admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
		}
		record, err = store.GetDownloadStrict(id)
		if err != nil || record == nil || record.URL != url || record.URLHash != store.URLHash(url) ||
			record.Filename != filename || record.DestPath != target || record.Status != "queued" {
			t.Fatalf("held queued publication failure changed persisted record: %#v %v", record, err)
		}
		states, err = store.LoadStates([]string{id})
		if err != nil {
			t.Fatalf("load held queued detail after failure: %v", err)
		}
		state = states[id]
		if state == nil || state.URL != url || state.DestPath != target || state.Filename != filename ||
			state.Status != "queued" || len(state.Headers) != 1 || state.Headers["Authorization"] != "Bearer queued-held-resume-test" {
			t.Fatalf("held queued publication failure lost or changed header detail: %#v", state)
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
			t.Fatalf("held queued publication failure changed queued detail bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("held queued publication failure changed or removed working bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
			t.Fatalf("held queued publication failure changed unrelated owned bytes: %q %v", data, err)
		}
		if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
			t.Fatalf("held queued publication failure changed unrelated user bytes: %q %v", data, err)
		}
		if _, err := os.Lstat(target); !os.IsNotExist(err) {
			t.Fatalf("held queued publication failure created final destination: %v", err)
		}
		if got := probeGets.Load(); got != 1 {
			t.Fatalf("held queued publication failure preflight GET count = %d, want exactly 1", got)
		}
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("held queued publication failure started %d worker GETs beyond preflight", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 || pool.ActiveCount() != 0 {
			t.Fatalf("held queued publication failure left scheduler task: status=%#v all=%#v active=%d", status, pool.GetAll(), pool.ActiveCount())
		}
		if identityState, err := store.AttemptIdentityState(id); err != nil || identityState != "" {
			t.Fatalf("held queued publication failure changed identity state: %q %v", identityState, err)
		}
		shutdown()
		if got := probeGets.Load(); got != 1 || actualGets.Load() != 0 {
			t.Fatalf("held queued publication failure after shutdown had probe=%d worker=%d GETs", got, actualGets.Load())
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
			t.Fatalf("held queued publication failure post-shutdown changed working bytes: %q %v", data, err)
		}
	})
}

func TestSurguiAttemptResumeRejectsUnreadableOrCorruptDetail(t *testing.T) {
	seedPaused := func(t *testing.T, id, url, target string, downloaded int64) {
		t.Helper()
		if err := store.AddToMasterList(types.DownloadRecord{
			ID: id, URL: url, URLHash: store.URLHash(url),
			Filename: filepath.Base(target), OutputPath: filepath.Dir(target),
			DestPath: target, Status: "paused", Downloaded: downloaded,
		}); err != nil {
			t.Fatalf("seed paused record: %v", err)
		}
	}
	newRuntime := func(t *testing.T, actualGets *atomic.Int32) (*LifecycleManager, *scheduler.Scheduler) {
		t.Helper()
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "3")
			if r.Method == http.MethodHead {
				w.WriteHeader(http.StatusOK)
				return
			}
			actualGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
		}))
		t.Cleanup(origin.Close)
		pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
		t.Cleanup(pool.GracefulShutdown)
		mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
		return mgr, pool
	}

	t.Run("corrupt_detail_preserved", func(t *testing.T) {
		root := setupEventStateDB(t)
		const id = "surgui-attempt-corrupt-detail"
		const filename = "corrupt-detail.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		workingBytes := []byte("corrupt detail must not resume or change working bytes")
		if err := os.WriteFile(working, workingBytes, 0o600); err != nil {
			t.Fatalf("seed working bytes: %v", err)
		}
		var actualGets atomic.Int32
		mgr, pool := newRuntime(t, &actualGets)
		url := "https://example.invalid/corrupt-detail"
		seedPaused(t, id, url, target, int64(len(workingBytes)))
		detailPath := filepath.Join(root, "details", id+".gob")
		if err := os.MkdirAll(filepath.Dir(detailPath), 0o755); err != nil {
			t.Fatalf("create detail dir: %v", err)
		}
		corrupt := []byte("not-a-gob-corrupt-detail-bytes")
		if err := os.WriteFile(detailPath, corrupt, 0o600); err != nil {
			t.Fatalf("seed corrupt detail: %v", err)
		}

		if err := store.ValidateResumeState(id, target); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("ValidateResumeState corrupt detail = %v, want ErrIntegrityMismatch", err)
		}
		if err := mgr.Resume(id); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("Resume corrupt detail = %v, want ErrIntegrityMismatch", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("corrupt detail resume started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("corrupt detail admitted task: status=%#v all=%#v", status, pool.GetAll())
		}
		if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, corrupt) {
			t.Fatalf("corrupt detail bytes changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, workingBytes) {
			t.Fatalf("corrupt detail changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("corrupt detail created final destination: %v", err)
		}
	})

	t.Run("unreadable_preserved_detail", func(t *testing.T) {
		root := setupEventStateDB(t)
		const id = "surgui-attempt-unreadable-detail"
		const filename = "unreadable-detail.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		workingBytes := []byte("unreadable detail must not resume or change working bytes")
		if err := os.WriteFile(working, workingBytes, 0o600); err != nil {
			t.Fatalf("seed working bytes: %v", err)
		}
		var actualGets atomic.Int32
		mgr, pool := newRuntime(t, &actualGets)
		url := "https://example.invalid/unreadable-detail"
		seedPaused(t, id, url, target, int64(len(workingBytes)))
		detailPath := filepath.Join(root, "details", id+".gob")
		if err := os.MkdirAll(detailPath, 0o700); err != nil {
			t.Fatalf("seed unreadable detail directory: %v", err)
		}
		sentinelPath := filepath.Join(detailPath, "sentinel")
		sentinel := []byte("preserved unreadable detail sentinel")
		if err := os.WriteFile(sentinelPath, sentinel, 0o600); err != nil {
			t.Fatalf("seed detail sentinel: %v", err)
		}

		if err := store.ValidateResumeState(id, target); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("ValidateResumeState unreadable detail = %v, want ErrIntegrityMismatch", err)
		}
		if err := mgr.Resume(id); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("Resume unreadable detail = %v, want ErrIntegrityMismatch", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("unreadable detail resume started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("unreadable detail admitted task: status=%#v all=%#v", status, pool.GetAll())
		}
		if data, err := os.ReadFile(sentinelPath); err != nil || !bytes.Equal(data, sentinel) {
			t.Fatalf("unreadable detail sentinel changed: %q %v", data, err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, workingBytes) {
			t.Fatalf("unreadable detail changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("unreadable detail created final destination: %v", err)
		}
	})

	t.Run("missing_detail_with_existing_working_file", func(t *testing.T) {
		root := setupEventStateDB(t)
		const id = "surgui-attempt-missing-detail-working"
		const filename = "missing-detail-working.bin"
		dir := t.TempDir()
		target := filepath.Join(dir, filename)
		working := target + types.IncompleteSuffix
		workingBytes := []byte("working bytes without detail ownership must be retained")
		if err := os.WriteFile(working, workingBytes, 0o600); err != nil {
			t.Fatalf("seed working bytes: %v", err)
		}
		var actualGets atomic.Int32
		mgr, pool := newRuntime(t, &actualGets)
		url := "https://example.invalid/missing-detail-working"
		seedPaused(t, id, url, target, int64(len(workingBytes)))
		detailPath := filepath.Join(root, "details", id+".gob")

		if err := store.ValidateResumeState(id, target); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("ValidateResumeState missing detail with working file = %v, want ErrIntegrityMismatch", err)
		}
		if err := mgr.Resume(id); !errors.Is(err, types.ErrIntegrityMismatch) {
			t.Fatalf("Resume missing detail with working file = %v, want ErrIntegrityMismatch", err)
		}
		time.Sleep(50 * time.Millisecond)
		if got := actualGets.Load(); got != 0 {
			t.Fatalf("missing-detail resume started %d transfers", got)
		}
		if status := pool.GetStatus(id); status != nil || len(pool.GetAll()) != 0 {
			t.Fatalf("missing-detail resume admitted task: status=%#v all=%#v", status, pool.GetAll())
		}
		if _, err := os.Lstat(detailPath); !os.IsNotExist(err) {
			t.Fatalf("missing detail was recreated: %v", err)
		}
		if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, workingBytes) {
			t.Fatalf("missing-detail resume changed working bytes: %q %v", data, err)
		}
		if _, err := os.Stat(target); !os.IsNotExist(err) {
			t.Fatalf("missing-detail resume created final destination: %v", err)
		}
	})

	t.Run("missing_detail_fresh_record_without_working_bytes", func(t *testing.T) {
		setupEventStateDB(t)
		const id = "surgui-attempt-missing-detail-fresh"
		dir := t.TempDir()
		target := filepath.Join(dir, "fresh.bin")
		url := "https://example.invalid/missing-detail-fresh"
		seedPaused(t, id, url, target, 0)
		if err := store.ValidateResumeState(id, target); err != nil {
			t.Fatalf("missing detail fresh record without working bytes = %v, want nil", err)
		}
	})
}

func TestSurguiAttemptHeldQueuedPublicationCancelRetainsFiles(t *testing.T) {
	root := setupEventStateDB(t)
	const (
		id            = "surgui-attempt-held-queued-cancel"
		filename      = "held-queued-cancel.bin"
		blockerID     = "surgui-attempt-held-queued-cancel-blocker"
		blockerName   = "held-queued-cancel-blocker.bin"
		authorization = "Bearer held-queued-cancel-test"
	)
	dir := t.TempDir()
	target := filepath.Join(dir, filename)
	working := target + types.IncompleteSuffix
	reservationBytes := []byte("owned working bytes must survive held queued publication cancel")
	unrelatedWorking := filepath.Join(dir, "other-owned.bin") + types.IncompleteSuffix
	ownedBytes := []byte("other attempt owned working bytes must stay intact")
	if err := os.WriteFile(unrelatedWorking, ownedBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated owned working bytes: %v", err)
	}
	userPath := filepath.Join(dir, "unrelated-user.bin")
	userBytes := []byte("unrelated target user bytes must stay intact")
	if err := os.WriteFile(userPath, userBytes, 0o600); err != nil {
		t.Fatalf("seed unrelated target user bytes: %v", err)
	}

	var probeGets atomic.Int32
	var actualGets atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "3")
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if r.Header.Get("Range") != "" {
			probeGets.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("abc"))
			return
		}
		actualGets.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("abc"))
	}))
	t.Cleanup(func() { closeSurguiCollisionNamingTestServer(t, origin) })

	blockerRelease := make(chan struct{})
	var blockerReleaseOnce sync.Once
	releaseBlocker := func() { blockerReleaseOnce.Do(func() { close(blockerRelease) }) }
	blockerOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead || r.Header.Get("Range") != "" {
			w.Header().Set("Content-Length", "3")
			w.WriteHeader(http.StatusOK)
			if r.Method != http.MethodHead {
				_, _ = w.Write([]byte("abc"))
			}
			return
		}
		w.Header().Set("Content-Length", "100")
		w.WriteHeader(http.StatusOK)
		if flusher, ok := w.(http.Flusher); ok {
			flusher.Flush()
		}
		select {
		case <-blockerRelease:
			_, _ = w.Write(bytes.Repeat([]byte("b"), 100))
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(func() {
		releaseBlocker()
		closeSurguiCollisionNamingTestServer(t, blockerOrigin)
	})

	pool := scheduler.New(make(chan types.DownloadEvent, 1), 1)
	mgr := newSurguiTestLifecycleWithWorker(t, pool, config.DefaultSettings())
	bus := mgr.eventBus
	observer, stopObserver := bus.Subscribe()
	t.Cleanup(stopObserver)

	previousBeforeAdmission := attemptBeforeAdmissionHook
	attemptBeforeAdmissionHook = func(candidate string) {
		if candidate != id {
			return
		}
		if err := os.WriteFile(working, reservationBytes, 0o600); err != nil {
			t.Errorf("seed held queued reservation bytes: %v", err)
		}
	}
	held := make(chan struct{})
	releaseHeld := make(chan struct{})
	var heldOnce sync.Once
	var releaseHeldOnce sync.Once
	releasePublication := func() { releaseHeldOnce.Do(func() { close(releaseHeld) }) }
	var shutdownOnce sync.Once
	shutdown := func() {
		shutdownOnce.Do(func() {
			releasePublication()
			releaseBlocker()
			if !shutdownSurguiCollisionNamingManager(t, mgr) {
				t.Error("scheduler workers still live; leaving global test hook installed")
				return
			}
			attemptBeforeAdmissionHook = previousBeforeAdmission
		})
	}
	t.Cleanup(shutdown)

	if _, _, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
		URL:      blockerOrigin.URL + "/blocker",
		Path:     t.TempDir(),
		Filename: blockerName,
	}, blockerID); err != nil {
		t.Fatalf("enqueue blocker: %v", err)
	}
	waitSurguiAttemptCondition(t, "blocker active", func() bool {
		status := pool.GetStatus(blockerID)
		return status != nil && status.Status == "downloading"
	})
	mgr.beforeQueuedPublish = func() {
		heldOnce.Do(func() {
			close(held)
			<-releaseHeld
		})
	}

	url := origin.URL + "/held-cancel"
	type enqueueResult struct {
		id       string
		filename string
		err      error
	}
	enqueued := make(chan enqueueResult, 1)
	go func() {
		gotID, gotFilename, err := mgr.EnqueueWithID(context.Background(), &DownloadRequest{
			URL:      url,
			Path:     dir,
			Filename: filename,
			Headers:  map[string]string{"Authorization": authorization},
		}, id)
		enqueued <- enqueueResult{id: gotID, filename: gotFilename, err: err}
	}()
	select {
	case <-held:
	case <-time.After(10 * time.Second):
		t.Fatal("enqueue never reached held queued publication")
	}
	if got := probeGets.Load(); got != 1 {
		t.Fatalf("held queued publication preflight GET count = %d, want exactly 1", got)
	}
	if got := actualGets.Load(); got != 0 {
		t.Fatalf("held queued publication started %d worker GETs beyond preflight", got)
	}
	if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("held queued publication admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}
	record, err := store.GetDownloadStrict(id)
	if err != nil || record == nil || record.URL != url || record.URLHash != store.URLHash(url) ||
		record.Filename != filename || record.DestPath != target || record.Status != "queued" {
		t.Fatalf("held queued publication record = %#v %v", record, err)
	}
	states, err := store.LoadStates([]string{id})
	if err != nil {
		t.Fatalf("load held queued detail: %v", err)
	}
	state := states[id]
	if state == nil || state.URL != url || state.DestPath != target || state.Filename != filename ||
		state.Status != "queued" || len(state.Headers) != 1 || state.Headers["Authorization"] != authorization {
		t.Fatalf("held queued publication lost or changed header detail: %#v", state)
	}
	detailPath := filepath.Join(root, "details", id+".gob")
	detailBefore, err := os.ReadFile(detailPath)
	if err != nil || len(detailBefore) == 0 {
		t.Fatalf("read held queued detail: len=%d err=%v", len(detailBefore), err)
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
		t.Fatalf("held queued publication changed reservation bytes: %q %v", data, err)
	}
	if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
		t.Fatalf("held queued publication changed unrelated owned bytes: %q %v", data, err)
	}
	if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
		t.Fatalf("held queued publication changed unrelated user bytes: %q %v", data, err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("held queued publication created final destination: %v", err)
	}
	if !mgr.attemptPublicationPending(id) {
		t.Fatal("held queued publication was not registered")
	}
	if users := collisionDownloadLockUsers(mgr, id); users != 0 {
		t.Fatalf("held queued publication retained %d download lock user(s), want 0", users)
	}
	if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
		t.Fatalf("held queued publication scheduler status = %#v, want non-runnable queued task", status)
	}

	testUnlock := mgr.lockDownload(id)
	testLockHeld := true
	defer func() {
		if testLockHeld {
			testUnlock()
		}
	}()
	cancelled := make(chan error, 1)
	go func() { cancelled <- mgr.Cancel(id) }()
	deadline := time.Now().Add(5 * time.Second)
	for collisionDownloadLockUsers(mgr, id) < 2 {
		select {
		case err := <-cancelled:
			t.Fatalf("concurrent Cancel completed while queued publication was held: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("concurrent Cancel never reached download authority (users=%d)", collisionDownloadLockUsers(mgr, id))
		}
		time.Sleep(time.Millisecond)
	}
	testUnlock()
	testLockHeld = false
	for collisionDownloadLockUsers(mgr, id) > 0 {
		select {
		case err := <-cancelled:
			t.Fatalf("concurrent Cancel completed while queued publication was held: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("concurrent Cancel did not release download lock while awaiting publication (users=%d)", collisionDownloadLockUsers(mgr, id))
		}
		time.Sleep(time.Millisecond)
	}
	select {
	case err := <-cancelled:
		t.Fatalf("concurrent Cancel overtook held queued publication: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("held queued publication Cancel wait admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}
	if identityState, err := store.AttemptIdentityState(id); err != nil || identityState != "" {
		t.Fatalf("concurrent Cancel changed identity state during held publication: %q %v", identityState, err)
	}
	if record, err := store.GetDownloadStrict(id); err != nil || record == nil || record.Status != "queued" {
		t.Fatalf("concurrent Cancel removed queued record during held publication: %#v %v", record, err)
	}
	if data, err := os.ReadFile(detailPath); err != nil || !bytes.Equal(data, detailBefore) {
		t.Fatalf("concurrent Cancel changed queued detail bytes during held publication: %q %v", data, err)
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
		t.Fatalf("concurrent Cancel changed reservation bytes during held publication: %q %v", data, err)
	}
	if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
		t.Fatalf("concurrent Cancel changed unrelated owned bytes during held publication: %q %v", data, err)
	}
	if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
		t.Fatalf("concurrent Cancel changed unrelated user bytes during held publication: %q %v", data, err)
	}
	if got := actualGets.Load(); got != 0 {
		t.Fatalf("held queued publication admitted %d worker GETs during Cancel wait", got)
	}
	if status := pool.GetStatus(id); status == nil || status.Status != "queued" {
		t.Fatalf("held queued publication scheduler status changed during Cancel wait: %#v", status)
	}

	releasePublication()
	var result enqueueResult
	select {
	case result = <-enqueued:
	case <-time.After(10 * time.Second):
		t.Fatal("enqueue did not finish after releasing held queued publication")
	}
	if result.err != nil || result.id != id || result.filename != filename {
		t.Fatalf("held queued publication result = id %q filename %q err %v, want %q %q nil", result.id, result.filename, result.err, id, filename)
	}
	select {
	case err := <-cancelled:
		if err != nil {
			t.Fatalf("Cancel after held queued publication = %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Cancel did not finish after releasing held queued publication")
	}
	waitSurguiAttemptStoredRecordAbsent(t, id)
	waitSurguiAttemptIdentityState(t, id, store.AttemptRetirementRetired)
	if _, err := os.Lstat(detailPath); !os.IsNotExist(err) {
		t.Fatalf("authorized Cancel left queued detail after retirement: %v", err)
	}
	if mgr.attemptPublicationPending(id) {
		t.Fatal("held queued publication cancel left publication authority registered")
	}
	seq := waitSurguiAttemptObserverSequence(t, bus, observer, id, types.EventRemoved, "held-queued-cancel-barrier")
	wantSeq := []types.EventType{types.EventQueued, types.EventRemoved}
	if len(seq) != len(wantSeq) {
		t.Fatalf("held queued publication observer sequence = %v, want exact %v", seq, wantSeq)
	}
	for i := range wantSeq {
		if seq[i] != wantSeq[i] {
			t.Fatalf("held queued publication observer sequence = %v, want exact %v", seq, wantSeq)
		}
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
		t.Fatalf("authorized Cancel changed or removed retained working bytes: %q %v", data, err)
	}
	if data, err := os.ReadFile(unrelatedWorking); err != nil || !bytes.Equal(data, ownedBytes) {
		t.Fatalf("authorized Cancel changed unrelated owned bytes: %q %v", data, err)
	}
	if data, err := os.ReadFile(userPath); err != nil || !bytes.Equal(data, userBytes) {
		t.Fatalf("authorized Cancel changed unrelated user bytes: %q %v", data, err)
	}
	if _, err := os.Lstat(target); !os.IsNotExist(err) {
		t.Fatalf("authorized Cancel created final destination: %v", err)
	}
	if states, err := store.LoadStates([]string{id}); err != nil || states[id] != nil {
		t.Fatalf("authorized Cancel left detail state: %#v %v", states, err)
	}
	if status := pool.GetStatus(id); status != nil {
		t.Fatalf("authorized Cancel left scheduler status: %#v", status)
	}
	for _, cfg := range pool.GetAll() {
		if cfg.ID == id {
			t.Fatalf("authorized Cancel left scheduler task: %#v", cfg)
		}
	}
	if got := probeGets.Load(); got != 1 {
		t.Fatalf("held queued publication cancel preflight GET count = %d, want exactly 1", got)
	}
	if got := actualGets.Load(); got != 0 {
		t.Fatalf("held queued publication cancel started %d worker GETs beyond preflight", got)
	}
	if state, err := store.AdmissionState(id); err != nil || state != store.AdmissionCommitted {
		t.Fatalf("held queued publication cancel admission state = %q (%v), want %q", state, err, store.AdmissionCommitted)
	}
	shutdown()
	if got := probeGets.Load(); got != 1 || actualGets.Load() != 0 {
		t.Fatalf("held queued publication cancel after shutdown had probe=%d worker=%d GETs", got, actualGets.Load())
	}
	if data, err := os.ReadFile(working); err != nil || !bytes.Equal(data, reservationBytes) {
		t.Fatalf("held queued publication cancel post-shutdown changed retained working bytes: %q %v", data, err)
	}
}

type surguiResumeAdmissionRuntime struct {
	t                *testing.T
	payload          []byte
	root             string
	stateDir         string
	fixtureRoot      string
	admissionPath    string
	bus              *EventBus
	pool             *scheduler.Scheduler
	mgr              *LifecycleManager
	origin           *httptest.Server
	observer         <-chan types.DownloadEvent
	stopObserver     func()
	cleanupCore      func()
	workerDone       chan struct{}
	storeConfigured  bool
	restoreSyncHook  func()
	getsMu           sync.Mutex
	workerGets       map[string]int
	resumedPublishes atomic.Int32
}

func newSurguiResumeAdmissionRuntime(t *testing.T, payload []byte) *surguiResumeAdmissionRuntime {
	t.Helper()
	origNotify := notify
	notify = func(title, message string) {}
	t.Cleanup(func() { notify = origNotify })

	root, err := os.MkdirTemp("", "surge-resume-admission-*")
	if err != nil {
		t.Fatalf("create resume admission root: %v", err)
	}
	rt := &surguiResumeAdmissionRuntime{
		t:           t,
		payload:     append([]byte(nil), payload...),
		root:        root,
		stateDir:    filepath.Join(root, "state"),
		fixtureRoot: filepath.Join(root, "fixtures"),
		workerGets:  make(map[string]int),
	}
	t.Cleanup(func() {
		handlerStopped := true
		if rt.cleanupCore != nil {
			handlerStopped = runSurguiCollisionNamingBounded(t, "resume admission lifecycle handler cleanup", rt.cleanupCore)
			if handlerStopped {
				rt.cleanupCore = nil
			}
		}
		workerStopped := true
		if rt.workerDone != nil {
			workerStopped = waitSurguiCollisionNamingDone(t, "resume admission lifecycle worker", rt.workerDone, 10*time.Second)
		}
		mgrStopped := shutdownSurguiCollisionNamingManager(t, rt.mgr)
		schedulerStopped := true
		if rt.pool != nil {
			schedulerStopped = runSurguiCollisionNamingBounded(t, "resume admission scheduler shutdown", rt.pool.GracefulShutdown)
		}
		busStopped := true
		if rt.bus != nil {
			busStopped = false
			if mgrStopped {
				busStopped = runSurguiCollisionNamingBounded(t, "resume admission event bus shutdown", rt.bus.Shutdown)
			}
		}
		serverStopped := true
		if rt.origin != nil {
			serverStopped = runSurguiCollisionNamingBounded(t, "resume admission test server close", rt.origin.Close)
			if !serverStopped {
				rt.origin.CloseClientConnections()
			}
		}
		observerStopped := true
		if rt.stopObserver != nil {
			observerStopped = runSurguiCollisionNamingBounded(t, "resume admission observer stop", rt.stopObserver)
			if observerStopped {
				rt.stopObserver = nil
			}
		}
		if !handlerStopped || !workerStopped || !mgrStopped || !schedulerStopped || !busStopped || !serverStopped || !observerStopped {
			fmt.Fprintln(os.Stderr, "SURGUI_RESUME_ADMISSION_CLEANUP_INCOMPLETE: teardown could not be confirmed; retaining roots and aborting test process")
			os.Exit(1)
		}
		if rt.restoreSyncHook != nil {
			rt.restoreSyncHook()
			rt.restoreSyncHook = nil
		}
		if rt.storeConfigured {
			store.CloseDB()
			rt.storeConfigured = false
		}
		if err := os.RemoveAll(rt.root); err != nil {
			t.Errorf("remove resume admission root %s: %v", rt.root, err)
		}
	})
	rt.admissionPath = filepath.Join(rt.stateDir, "admission-commit.gob")
	if err := os.MkdirAll(rt.stateDir, 0o700); err != nil {
		t.Fatalf("create resume admission state root: %v", err)
	}
	if err := os.MkdirAll(rt.fixtureRoot, 0o700); err != nil {
		t.Fatalf("create resume admission fixture root: %v", err)
	}
	store.Configure(filepath.Join(rt.stateDir, "surge.db"))
	rt.storeConfigured = true

	rt.origin = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Content-Length", strconv.Itoa(len(rt.payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		rt.getsMu.Lock()
		rt.workerGets[r.URL.Path]++
		rt.getsMu.Unlock()
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(rt.payload)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(rt.payload)
	}))

	settings := config.DefaultSettings()
	settings.General.DownloadCompleteNotification.Value = false
	rt.bus = NewEventBus()
	rt.pool = scheduler.New(rt.bus.InputCh, 2)
	rt.mgr = NewLifecycleManager(rt.pool, rt.bus, settings)
	rt.mgr.beforeResumedPublish = func() { rt.resumedPublishes.Add(1) }
	rt.observer, rt.stopObserver = rt.bus.Subscribe()
	core, cleanupCore := rt.bus.SubscribeLifecycle()
	rt.cleanupCore = cleanupCore
	rt.workerDone = make(chan struct{})
	go func() {
		defer close(rt.workerDone)
		rt.mgr.StartEventWorker(core)
	}()
	return rt
}

func (rt *surguiResumeAdmissionRuntime) recordDir(id string) string {
	return filepath.Join(rt.fixtureRoot, id)
}

func (rt *surguiResumeAdmissionRuntime) targetPath(id string) string {
	return filepath.Join(rt.recordDir(id), id+".bin")
}

func (rt *surguiResumeAdmissionRuntime) workingPath(id string) string {
	return rt.targetPath(id) + types.IncompleteSuffix
}

func (rt *surguiResumeAdmissionRuntime) detailPath(id string) string {
	return filepath.Join(rt.stateDir, "details", id+".gob")
}

func (rt *surguiResumeAdmissionRuntime) masterPath() string {
	return filepath.Join(rt.stateDir, "master.gob")
}

func (rt *surguiResumeAdmissionRuntime) workerGetsFor(id string) int {
	rt.getsMu.Lock()
	defer rt.getsMu.Unlock()
	return rt.workerGets["/"+id]
}

func (rt *surguiResumeAdmissionRuntime) seedPaused(id string, managed bool, working []byte) string {
	rt.t.Helper()
	dir := rt.recordDir(id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		rt.t.Fatalf("create resume admission record dir for %s: %v", id, err)
	}
	target := rt.targetPath(id)
	filename := id + ".bin"
	if err := os.WriteFile(rt.workingPath(id), working, 0o600); err != nil {
		rt.t.Fatalf("seed resume admission working file for %s: %v", id, err)
	}
	url := rt.origin.URL + "/" + id
	record := types.DownloadRecord{
		ID: id, URL: url, URLHash: store.URLHash(url), Filename: filename,
		OutputPath: dir, DestPath: target, Status: "paused", AdmissionManaged: managed,
	}
	if err := store.AddToMasterList(record); err != nil {
		rt.t.Fatalf("seed resume admission master record for %s: %v", id, err)
	}
	detail := record
	if err := store.SaveStateWithOptions(url, target, &detail, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		rt.t.Fatalf("seed resume admission detail for %s: %v", id, err)
	}
	stored, err := store.GetDownloadStrict(id)
	if err != nil || stored == nil || stored.AdmissionManaged != managed {
		rt.t.Fatalf("persisted %s AdmissionManaged = %v (record=%#v err=%v), want %t", id, stored != nil && stored.AdmissionManaged, stored, err, managed)
	}
	return target
}

func (rt *surguiResumeAdmissionRuntime) eventsUntilBarrier() []types.DownloadEvent {
	rt.t.Helper()
	const barrier = "surgui-resume-admission-event-barrier"
	if err := rt.bus.Publish(types.DownloadEvent{Type: types.EventSystem, Message: barrier}); err != nil {
		rt.t.Fatalf("publish resume admission event barrier: %v", err)
	}
	var events []types.DownloadEvent
	deadline := time.NewTimer(10 * time.Second)
	defer deadline.Stop()
	for {
		select {
		case event, ok := <-rt.observer:
			if !ok {
				rt.t.Fatal("resume admission observer closed before event barrier")
			}
			if event.Type == types.EventSystem && event.Message == barrier {
				return events
			}
			events = append(events, event)
		case <-deadline.C:
			rt.t.Fatal("timed out waiting for resume admission event barrier")
		}
	}
}

func surguiResumeAdmissionEventsFor(events []types.DownloadEvent, id string) []types.EventType {
	var typesForID []types.EventType
	for _, event := range events {
		if event.DownloadID == id {
			typesForID = append(typesForID, event.Type)
		}
	}
	return typesForID
}

func surguiResumeAdmissionHasEvent(events []types.DownloadEvent, id string, typ types.EventType) bool {
	for _, event := range events {
		if event.DownloadID == id && event.Type == typ {
			return true
		}
	}
	return false
}

func readSurguiResumeAdmissionBytes(t *testing.T, path string) []byte {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read resume admission bytes %s: %v", path, err)
	}
	return data
}

func assertSurguiResumeAdmissionBytes(t *testing.T, path string, want []byte) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(data, want) {
		t.Fatalf("resume admission bytes changed at %s: got %q (err=%v), want %q", path, data, err, want)
	}
}

func assertSurguiResumeAdmissionSanitizedError(t *testing.T, err error, sensitive ...string) {
	t.Helper()
	if err == nil {
		t.Fatal("Resume unexpectedly succeeded")
	}
	var sanitized *sanitizedAdmissionError
	if !errors.As(err, &sanitized) {
		t.Fatalf("Resume admission error type = %T, want *sanitizedAdmissionError", err)
	}
	if got := err.Error(); got != resumeAdmissionGuardMessage {
		t.Fatalf("Resume admission error = %q, want %q", got, resumeAdmissionGuardMessage)
	}
	for _, value := range sensitive {
		if value != "" && strings.Contains(err.Error(), value) {
			t.Fatalf("Resume admission error leaked sensitive value %q in %q", value, err.Error())
		}
	}
}

func surguiResumeAdmissionBegin(t *testing.T, id string) {
	t.Helper()
	if err := store.BeginAdmission(id); err != nil {
		t.Fatalf("begin admission for %s: %v", id, err)
	}
}

func surguiResumeAdmissionCommit(t *testing.T, id string) {
	t.Helper()
	if err := store.CommitAdmission(id); err != nil {
		t.Fatalf("commit admission for %s: %v", id, err)
	}
}

func waitSurguiResumeAdmissionCompleted(t *testing.T, id, target string, payload []byte) {
	t.Helper()
	waitSurguiAttemptCondition(t, "resume admission completion "+id, func() bool {
		record, err := store.GetDownloadStrict(id)
		if err != nil || record == nil || record.Status != "completed" {
			return false
		}
		data, err := os.ReadFile(target)
		return err == nil && bytes.Equal(data, payload)
	})
}

func runSurguiResumeAdmissionSuccessCase(t *testing.T, managed bool, seed func(rt *surguiResumeAdmissionRuntime, id string)) {
	t.Helper()
	payload := []byte("resume admission success payload")
	rt := newSurguiResumeAdmissionRuntime(t, payload)
	const id = "surgui-resume-admission-success"
	const controlID = "surgui-resume-admission-success-control"
	target := rt.seedPaused(id, managed, []byte{})
	controlTarget := rt.seedPaused(controlID, false, []byte{})
	if seed != nil {
		seed(rt, id)
	}
	controlDetailBefore := readSurguiResumeAdmissionBytes(t, rt.detailPath(controlID))
	controlWorkingBefore := readSurguiResumeAdmissionBytes(t, rt.workingPath(controlID))
	if err := rt.mgr.Resume(id); err != nil {
		t.Fatalf("Resume(%s) = %v, want nil", id, err)
	}
	if rt.resumedPublishes.Load() == 0 {
		t.Fatal("successful resume did not publish EventResumed")
	}
	events := rt.eventsUntilBarrier()
	if !surguiResumeAdmissionHasEvent(events, id, types.EventResumed) {
		t.Fatalf("successful resume events = %v, want EventResumed for %s", events, id)
	}
	waitSurguiResumeAdmissionCompleted(t, id, target, payload)
	if got := rt.workerGetsFor(id); got == 0 {
		t.Fatalf("successful resume started 0 worker GETs for %s", id)
	}
	controlRecord, err := store.GetDownloadStrict(controlID)
	if err != nil || controlRecord == nil || controlRecord.Status != "paused" {
		t.Fatalf("unrelated control record changed: %#v %v", controlRecord, err)
	}
	assertSurguiResumeAdmissionBytes(t, rt.detailPath(controlID), controlDetailBefore)
	assertSurguiResumeAdmissionBytes(t, rt.workingPath(controlID), controlWorkingBefore)
	if _, err := os.Lstat(controlTarget); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unrelated control created final destination: %v", err)
	}
}

type surguiResumeAdmissionRejectCase struct {
	name               string
	id                 string
	managed            bool
	seed               func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string)
	installSyncFailure bool
	corruptRegistry    bool
	absentRegistry     bool
	wantSyncFailure    bool
}

func runSurguiResumeAdmissionRejectCase(t *testing.T, tc surguiResumeAdmissionRejectCase) {
	t.Helper()
	payload := []byte("resume admission rejection control payload")
	rt := newSurguiResumeAdmissionRuntime(t, payload)
	targetID := tc.id
	controlID := targetID + "-control"
	target := rt.seedPaused(targetID, tc.managed, []byte("target working bytes must survive rejection"))
	controlTarget := rt.seedPaused(controlID, false, []byte{})
	if tc.seed != nil {
		tc.seed(t, rt, targetID, controlID)
	}

	targetMasterBefore := readSurguiResumeAdmissionBytes(t, rt.masterPath())
	targetDetailBefore := readSurguiResumeAdmissionBytes(t, rt.detailPath(targetID))
	targetWorkingBefore := readSurguiResumeAdmissionBytes(t, rt.workingPath(targetID))
	targetRecordBefore, err := store.GetDownloadStrict(targetID)
	if err != nil || targetRecordBefore == nil {
		t.Fatalf("read target record before rejection: %#v %v", targetRecordBefore, err)
	}
	controlDetailBefore := readSurguiResumeAdmissionBytes(t, rt.detailPath(controlID))
	controlWorkingBefore := readSurguiResumeAdmissionBytes(t, rt.workingPath(controlID))
	admissionBefore, admissionReadErr := os.ReadFile(rt.admissionPath)
	if tc.absentRegistry {
		if !errors.Is(admissionReadErr, os.ErrNotExist) {
			t.Fatalf("admission registry should be absent before rejection: %v", admissionReadErr)
		}
	} else if admissionReadErr != nil {
		t.Fatalf("read admission registry before rejection: %v", admissionReadErr)
	}

	const sentinel = "SURGUI_RESUME_ADMISSION_SYNC_SENTINEL_8d2f"
	sensitivePath := filepath.Join(rt.root, "private-state-dir", sentinel+".gob")
	var syncCalls *atomic.Int32
	if tc.installSyncFailure {
		calls := &atomic.Int32{}
		syncCalls = calls
		rt.restoreSyncHook = store.SetParentDirSyncHookForTest(func(syncPath string, real func(string) error) error {
			if syncPath != rt.admissionPath {
				return real(syncPath)
			}
			if calls.Add(1) == 1 {
				return fmt.Errorf("%w: %s at %s: injected resume admission parent sync failure", store.ErrParentSyncUncertain, sentinel, sensitivePath)
			}
			return real(syncPath)
		})
	}

	err = rt.mgr.Resume(targetID)
	assertSurguiResumeAdmissionSanitizedError(t, err, rt.root, rt.stateDir, rt.fixtureRoot, target, rt.workingPath(targetID), rt.detailPath(targetID), rt.admissionPath, sentinel, sensitivePath, "injected resume admission")
	if tc.wantSyncFailure {
		if syncCalls == nil || syncCalls.Load() != 1 {
			t.Fatalf("resume admission sync calls = %v, want exactly 1", syncCalls)
		}
		if !errors.Is(err, store.ErrAdmissionOutcomeUnknown) ||
			!errors.Is(err, store.ErrParentSyncUncertain) ||
			!store.IsAdmissionOutcomeUnknown(err) {
			t.Fatalf("resume admission sync failure = %v, want admission-outcome-unknown + parent-sync-uncertain", err)
		}
	}

	if rt.resumedPublishes.Load() != 0 {
		t.Fatalf("rejected resume published %d resumed event(s), want 0", rt.resumedPublishes.Load())
	}
	if got := rt.workerGetsFor(targetID); got != 0 {
		t.Fatalf("rejected resume started %d worker GETs for %s, want 0", got, targetID)
	}
	if status := rt.pool.GetStatus(targetID); status != nil {
		t.Fatalf("rejected resume admitted scheduler status: %#v", status)
	}
	for _, cfg := range rt.pool.GetAll() {
		if cfg.ID == targetID {
			t.Fatalf("rejected resume admitted scheduler task: %#v", cfg)
		}
	}
	if count := rt.pool.ActiveCount(); count != 0 {
		t.Fatalf("rejected resume left %d active scheduler workers", count)
	}
	if rt.mgr.attemptPublicationPending(targetID) {
		t.Fatal("rejected resume left publication authority registered")
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected resume created final destination: %v", err)
	}
	events := rt.eventsUntilBarrier()
	if got := surguiResumeAdmissionEventsFor(events, targetID); len(got) != 0 {
		t.Fatalf("rejected resume events for %s = %v, want none", targetID, got)
	}
	assertSurguiResumeAdmissionBytes(t, rt.masterPath(), targetMasterBefore)
	assertSurguiResumeAdmissionBytes(t, rt.detailPath(targetID), targetDetailBefore)
	assertSurguiResumeAdmissionBytes(t, rt.workingPath(targetID), targetWorkingBefore)
	assertSurguiResumeAdmissionBytes(t, rt.detailPath(controlID), controlDetailBefore)
	assertSurguiResumeAdmissionBytes(t, rt.workingPath(controlID), controlWorkingBefore)
	if _, err := os.Lstat(controlTarget); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rejected resume created unrelated control destination: %v", err)
	}
	admissionAfter, admissionAfterErr := os.ReadFile(rt.admissionPath)
	if tc.absentRegistry {
		if !errors.Is(admissionAfterErr, os.ErrNotExist) {
			t.Fatalf("rejected resume created admission registry: %v", admissionAfterErr)
		}
	} else if admissionAfterErr != nil || !bytes.Equal(admissionAfter, admissionBefore) {
		t.Fatalf("rejected resume changed admission registry bytes: got %q (err=%v), want %q", admissionAfter, admissionAfterErr, admissionBefore)
	}
	targetRecordAfter, err := store.GetDownloadStrict(targetID)
	if err != nil || !reflect.DeepEqual(targetRecordAfter, targetRecordBefore) {
		t.Fatalf("rejected resume changed target record: got %#v (err=%v), want %#v", targetRecordAfter, err, targetRecordBefore)
	}

	if tc.corruptRegistry {
		if err := os.Remove(rt.admissionPath); err != nil {
			t.Fatalf("remove corrupt admission registry before unrelated control: %v", err)
		}
	}
	if err := rt.mgr.Resume(controlID); err != nil {
		t.Fatalf("unrelated control Resume(%s) after rejection = %v, want nil", controlID, err)
	}
	events = rt.eventsUntilBarrier()
	if !surguiResumeAdmissionHasEvent(events, controlID, types.EventResumed) {
		t.Fatalf("unrelated control events = %v, want EventResumed for %s", events, controlID)
	}
	if got := surguiResumeAdmissionEventsFor(events, targetID); len(got) != 0 {
		t.Fatalf("unrelated control observed rejected target events %v for %s", got, targetID)
	}
	waitSurguiResumeAdmissionCompleted(t, controlID, controlTarget, payload)
	if got := rt.workerGetsFor(controlID); got == 0 {
		t.Fatalf("unrelated control started 0 worker GETs")
	}
	if got := rt.workerGetsFor(targetID); got != 0 {
		t.Fatalf("rejected target started %d worker GETs after unrelated control", got)
	}
	if status := rt.pool.GetStatus(targetID); status != nil {
		t.Fatalf("unrelated control admitted rejected scheduler status: %#v", status)
	}
	if _, err := os.Lstat(target); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unrelated control created rejected final destination: %v", err)
	}
	assertSurguiResumeAdmissionBytes(t, rt.detailPath(targetID), targetDetailBefore)
	assertSurguiResumeAdmissionBytes(t, rt.workingPath(targetID), targetWorkingBefore)
	targetRecordFinal, err := store.GetDownloadStrict(targetID)
	if err != nil || !reflect.DeepEqual(targetRecordFinal, targetRecordBefore) {
		t.Fatalf("unrelated control changed rejected target record: got %#v (err=%v), want %#v", targetRecordFinal, err, targetRecordBefore)
	}
	if tc.absentRegistry {
		if _, err := os.Lstat(rt.admissionPath); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("unrelated control unexpectedly created admission registry: %v", err)
		}
	}
	if tc.installSyncFailure && (syncCalls == nil || syncCalls.Load() != 1) {
		t.Fatalf("resume admission sync hook calls after control = %v, want exactly 1", syncCalls)
	}
}

func TestSurguiAttemptResumeAdmissionGuardMarked(t *testing.T) {
	t.Run("committed_success", func(t *testing.T) {
		runSurguiResumeAdmissionSuccessCase(t, true, func(rt *surguiResumeAdmissionRuntime, id string) {
			surguiResumeAdmissionBegin(t, id)
			surguiResumeAdmissionCommit(t, id)
		})
	})

	cases := []surguiResumeAdmissionRejectCase{
		{
			name:    "intent_rejected",
			id:      "surgui-resume-admission-marked-intent",
			managed: true,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				surguiResumeAdmissionBegin(t, targetID)
			},
		},
		{
			name:           "missing_whole_registry_rejected",
			id:             "surgui-resume-admission-marked-missing-registry",
			managed:        true,
			absentRegistry: true,
		},
		{
			name:    "missing_entry_rejected",
			id:      "surgui-resume-admission-marked-missing-entry",
			managed: true,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				surguiResumeAdmissionBegin(t, controlID)
				surguiResumeAdmissionCommit(t, controlID)
			},
		},
		{
			name:            "corrupt_registry_rejected",
			id:              "surgui-resume-admission-marked-corrupt-registry",
			managed:         true,
			corruptRegistry: true,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				if err := os.WriteFile(rt.admissionPath, []byte("corrupt-resume-admission-registry"), 0o600); err != nil {
					t.Fatalf("write corrupt admission registry: %v", err)
				}
			},
		},
		{
			name:               "sync_failure_rejected",
			id:                 "surgui-resume-admission-marked-sync-failure",
			managed:            true,
			installSyncFailure: true,
			wantSyncFailure:    true,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				surguiResumeAdmissionBegin(t, targetID)
				surguiResumeAdmissionCommit(t, targetID)
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runSurguiResumeAdmissionRejectCase(t, tc)
		})
	}
}

func TestSurguiAttemptResumeAdmissionGuardUnmarked(t *testing.T) {
	t.Run("missing_legacy_success", func(t *testing.T) {
		runSurguiResumeAdmissionSuccessCase(t, false, nil)
	})
	t.Run("committed_legacy_success", func(t *testing.T) {
		runSurguiResumeAdmissionSuccessCase(t, false, func(rt *surguiResumeAdmissionRuntime, id string) {
			surguiResumeAdmissionBegin(t, id)
			surguiResumeAdmissionCommit(t, id)
		})
	})

	cases := []surguiResumeAdmissionRejectCase{
		{
			name:    "intent_rejected",
			id:      "surgui-resume-admission-unmarked-intent",
			managed: false,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				surguiResumeAdmissionBegin(t, targetID)
			},
		},
		{
			name:            "corrupt_registry_rejected",
			id:              "surgui-resume-admission-unmarked-corrupt-registry",
			managed:         false,
			corruptRegistry: true,
			seed: func(t *testing.T, rt *surguiResumeAdmissionRuntime, targetID, controlID string) {
				if err := os.WriteFile(rt.admissionPath, []byte("corrupt-unmarked-resume-admission-registry"), 0o600); err != nil {
					t.Fatalf("write corrupt unmarked admission registry: %v", err)
				}
			},
		},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			runSurguiResumeAdmissionRejectCase(t, tc)
		})
	}
}

func TestSurguiAttemptResumeBatchAdmissionGuard(t *testing.T) {
	t.Run("rejected_batch_retains_bytes", func(t *testing.T) {
		payload := []byte("resume batch admission rejection control payload")
		rt := newSurguiResumeAdmissionRuntime(t, payload)
		const (
			markedIntent  = "surgui-resume-batch-marked-intent"
			markedMissing = "surgui-resume-batch-marked-missing-entry"
			legacyIntent  = "surgui-resume-batch-legacy-intent"
			controlMarked = "surgui-resume-batch-control-marked-committed"
		)
		ids := []string{markedIntent, markedMissing, legacyIntent}
		targets := make(map[string]string, len(ids))
		details := make(map[string][]byte, len(ids))
		workings := make(map[string][]byte, len(ids))
		records := make(map[string]*types.DownloadRecord, len(ids))
		targets[markedIntent] = rt.seedPaused(markedIntent, true, []byte("batch marked intent working bytes"))
		targets[markedMissing] = rt.seedPaused(markedMissing, true, []byte("batch marked missing working bytes"))
		targets[legacyIntent] = rt.seedPaused(legacyIntent, false, []byte("batch legacy intent working bytes"))
		controlTarget := rt.seedPaused(controlMarked, true, []byte{})

		surguiResumeAdmissionBegin(t, markedIntent)
		surguiResumeAdmissionBegin(t, legacyIntent)
		surguiResumeAdmissionBegin(t, controlMarked)
		surguiResumeAdmissionCommit(t, controlMarked)

		masterBefore := readSurguiResumeAdmissionBytes(t, rt.masterPath())
		for _, id := range ids {
			details[id] = readSurguiResumeAdmissionBytes(t, rt.detailPath(id))
			workings[id] = readSurguiResumeAdmissionBytes(t, rt.workingPath(id))
			record, err := store.GetDownloadStrict(id)
			if err != nil || record == nil {
				t.Fatalf("read rejected batch record %s before: %#v %v", id, record, err)
			}
			records[id] = record
		}

		errs := rt.mgr.ResumeBatch(ids)
		if len(errs) != len(ids) {
			t.Fatalf("ResumeBatch errors len = %d, want %d", len(errs), len(ids))
		}
		for i, err := range errs {
			assertSurguiResumeAdmissionSanitizedError(t, err, rt.root, rt.stateDir, rt.fixtureRoot, targets[ids[i]], rt.workingPath(ids[i]), rt.detailPath(ids[i]), rt.admissionPath)
		}
		if rt.resumedPublishes.Load() != 0 {
			t.Fatalf("rejected batch published %d resumed event(s), want 0", rt.resumedPublishes.Load())
		}
		events := rt.eventsUntilBarrier()
		for _, id := range ids {
			if got := surguiResumeAdmissionEventsFor(events, id); len(got) != 0 {
				t.Fatalf("rejected batch events for %s = %v, want none", id, got)
			}
			if got := rt.workerGetsFor(id); got != 0 {
				t.Fatalf("rejected batch started %d worker GETs for %s, want 0", got, id)
			}
			if status := rt.pool.GetStatus(id); status != nil {
				t.Fatalf("rejected batch admitted scheduler status for %s: %#v", id, status)
			}
			for _, cfg := range rt.pool.GetAll() {
				if cfg.ID == id {
					t.Fatalf("rejected batch admitted scheduler task for %s: %#v", id, cfg)
				}
			}
			if _, err := os.Lstat(targets[id]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected batch created final destination for %s: %v", id, err)
			}
			assertSurguiResumeAdmissionBytes(t, rt.detailPath(id), details[id])
			assertSurguiResumeAdmissionBytes(t, rt.workingPath(id), workings[id])
			record, err := store.GetDownloadStrict(id)
			if err != nil || !reflect.DeepEqual(record, records[id]) {
				t.Fatalf("rejected batch changed record %s: got %#v (err=%v), want %#v", id, record, err, records[id])
			}
		}
		if count := rt.pool.ActiveCount(); count != 0 {
			t.Fatalf("rejected batch left %d active scheduler workers", count)
		}
		assertSurguiResumeAdmissionBytes(t, rt.masterPath(), masterBefore)

		if err := rt.mgr.Resume(controlMarked); err != nil {
			t.Fatalf("unrelated marked control Resume after rejected batch = %v, want nil", err)
		}
		events = rt.eventsUntilBarrier()
		if !surguiResumeAdmissionHasEvent(events, controlMarked, types.EventResumed) {
			t.Fatalf("unrelated marked control events = %v, want EventResumed for %s", events, controlMarked)
		}
		for _, id := range ids {
			if got := surguiResumeAdmissionEventsFor(events, id); len(got) != 0 {
				t.Fatalf("unrelated marked control observed rejected events %v for %s", got, id)
			}
		}
		waitSurguiResumeAdmissionCompleted(t, controlMarked, controlTarget, payload)
		if got := rt.workerGetsFor(controlMarked); got == 0 {
			t.Fatal("unrelated marked control started 0 worker GETs")
		}
		for _, id := range ids {
			if got := rt.workerGetsFor(id); got != 0 {
				t.Fatalf("rejected batch target %s started %d worker GETs after control", id, got)
			}
			if _, err := os.Lstat(targets[id]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("rejected batch target %s created final destination after control: %v", id, err)
			}
			assertSurguiResumeAdmissionBytes(t, rt.detailPath(id), details[id])
			assertSurguiResumeAdmissionBytes(t, rt.workingPath(id), workings[id])
			record, err := store.GetDownloadStrict(id)
			if err != nil || !reflect.DeepEqual(record, records[id]) {
				t.Fatalf("unrelated control changed rejected batch record %s: got %#v (err=%v), want %#v", id, record, err, records[id])
			}
		}
	})

	t.Run("mixed_batch_admits_only_committed_and_legacy", func(t *testing.T) {
		payload := []byte("resume mixed batch admission payload")
		rt := newSurguiResumeAdmissionRuntime(t, payload)
		const (
			markedCommitted = "surgui-resume-batch-marked-committed"
			markedIntent    = "surgui-resume-batch-mixed-marked-intent"
			legacyMissing   = "surgui-resume-batch-legacy-missing"
			legacyIntent    = "surgui-resume-batch-mixed-legacy-intent"
		)
		ids := []string{markedCommitted, markedIntent, legacyMissing, legacyIntent}
		targets := map[string]string{
			markedCommitted: rt.seedPaused(markedCommitted, true, []byte{}),
			markedIntent:    rt.seedPaused(markedIntent, true, []byte("mixed batch marked intent working bytes")),
			legacyMissing:   rt.seedPaused(legacyMissing, false, []byte{}),
			legacyIntent:    rt.seedPaused(legacyIntent, false, []byte("mixed batch legacy intent working bytes")),
		}
		surguiResumeAdmissionBegin(t, markedCommitted)
		surguiResumeAdmissionCommit(t, markedCommitted)
		surguiResumeAdmissionBegin(t, markedIntent)
		surguiResumeAdmissionBegin(t, legacyIntent)

		rejected := []string{markedIntent, legacyIntent}
		details := make(map[string][]byte, len(rejected))
		workings := make(map[string][]byte, len(rejected))
		records := make(map[string]*types.DownloadRecord, len(rejected))
		for _, id := range rejected {
			details[id] = readSurguiResumeAdmissionBytes(t, rt.detailPath(id))
			workings[id] = readSurguiResumeAdmissionBytes(t, rt.workingPath(id))
			record, err := store.GetDownloadStrict(id)
			if err != nil || record == nil {
				t.Fatalf("read mixed rejected record %s before batch: %#v %v", id, record, err)
			}
			records[id] = record
		}

		errs := rt.mgr.ResumeBatch(ids)
		if len(errs) != len(ids) {
			t.Fatalf("mixed ResumeBatch errors len = %d, want %d", len(errs), len(ids))
		}
		if errs[0] != nil || errs[2] != nil {
			t.Fatalf("mixed ResumeBatch valid errors = %v, %v; want nil", errs[0], errs[2])
		}
		assertSurguiResumeAdmissionSanitizedError(t, errs[1], rt.root, rt.stateDir, rt.fixtureRoot, targets[markedIntent], rt.workingPath(markedIntent), rt.detailPath(markedIntent), rt.admissionPath)
		assertSurguiResumeAdmissionSanitizedError(t, errs[3], rt.root, rt.stateDir, rt.fixtureRoot, targets[legacyIntent], rt.workingPath(legacyIntent), rt.detailPath(legacyIntent), rt.admissionPath)

		if rt.resumedPublishes.Load() < 2 {
			t.Fatalf("mixed ResumeBatch resumed publish count = %d, want at least 2", rt.resumedPublishes.Load())
		}
		events := rt.eventsUntilBarrier()
		for _, id := range []string{markedCommitted, legacyMissing} {
			if !surguiResumeAdmissionHasEvent(events, id, types.EventResumed) {
				t.Fatalf("mixed ResumeBatch events = %v, want EventResumed for %s", events, id)
			}
		}
		for _, id := range rejected {
			if got := surguiResumeAdmissionEventsFor(events, id); len(got) != 0 {
				t.Fatalf("mixed ResumeBatch rejected events for %s = %v, want none", id, got)
			}
		}
		for _, id := range []string{markedCommitted, legacyMissing} {
			waitSurguiResumeAdmissionCompleted(t, id, targets[id], payload)
			if got := rt.workerGetsFor(id); got == 0 {
				t.Fatalf("mixed ResumeBatch success target %s started 0 worker GETs", id)
			}
		}
		for _, id := range rejected {
			if got := rt.workerGetsFor(id); got != 0 {
				t.Fatalf("mixed ResumeBatch rejected target %s started %d worker GETs, want 0", id, got)
			}
			if _, err := os.Lstat(targets[id]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("mixed ResumeBatch rejected target %s created final destination: %v", id, err)
			}
			assertSurguiResumeAdmissionBytes(t, rt.detailPath(id), details[id])
			assertSurguiResumeAdmissionBytes(t, rt.workingPath(id), workings[id])
			record, err := store.GetDownloadStrict(id)
			if err != nil || !reflect.DeepEqual(record, records[id]) {
				t.Fatalf("mixed ResumeBatch changed rejected record %s: got %#v (err=%v), want %#v", id, record, err, records[id])
			}
			if status := rt.pool.GetStatus(id); status != nil {
				t.Fatalf("mixed ResumeBatch rejected target %s admitted scheduler status: %#v", id, status)
			}
		}
	})
}

func seedSurguiConditionalRetirementFiles(t *testing.T, root, id, filename string) (string, []byte, []byte, []byte) {
	t.Helper()
	target := filepath.Join(root, filename)
	finalBytes := []byte("conditional retirement final bytes " + id)
	partialBytes := []byte("conditional retirement partial bytes " + id)
	backupBytes := []byte("conditional retirement backup bytes " + id)
	for path, data := range map[string][]byte{
		target:                          finalBytes,
		target + types.IncompleteSuffix: partialBytes,
		target + ".backup":              backupBytes,
	} {
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatalf("seed conditional retirement file %s: %v", path, err)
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
		t.Fatalf("seed conditional retirement master record: %v", err)
	}
	if err := store.SaveStateWithOptions(url, target, &record, store.SaveStateOptions{SkipFileHash: true}); err != nil {
		t.Fatalf("seed conditional retirement detail record: %v", err)
	}
	return target, finalBytes, partialBytes, backupBytes
}

func assertSurguiConditionalRetirementFiles(t *testing.T, target string, finalBytes, partialBytes, backupBytes []byte) {
	t.Helper()
	for path, want := range map[string][]byte{
		target:                          finalBytes,
		target + types.IncompleteSuffix: partialBytes,
		target + ".backup":              backupBytes,
	} {
		got, err := os.ReadFile(path)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("conditional retirement changed file %s: got %q err=%v want %q", path, got, err, want)
		}
	}
}

func TestSurguiAttemptConditionalRetirementTOCTOURetainsReplacement(t *testing.T) {
	root := setupEventStateDB(t)
	mgr, pool, _ := setupSurguiAttemptRuntime(t)

	const id = "surgui-conditional-retirement-toctou"
	const filename = "surgui-conditional-toctou.bin"
	oldTarget, oldFinal, oldPartial, oldBackup := seedSurguiConditionalRetirementFiles(t, root, id, filename)
	token, err := mgr.LookupRecordIncarnation(id)
	if err != nil || token == "" {
		t.Fatalf("lookup conditional incarnation = %q, %v", token, err)
	}

	reached := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseBarrier := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseBarrier)
	var hookOnce sync.Once
	previousHook := attemptBeforeConditionalDeleteHook
	t.Cleanup(func() { attemptBeforeConditionalDeleteHook = previousHook })
	attemptBeforeConditionalDeleteHook = func(candidate string) {
		if candidate != id {
			return
		}
		hookOnce.Do(func() {
			close(reached)
			<-release
		})
	}

	result := make(chan error, 1)
	go func() {
		result <- mgr.RetireRecordConditional(id, token)
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("conditional retirement did not reach the mutation barrier")
	}

	if unavailable, err := store.AttemptIDUnavailable(id); err != nil || !unavailable {
		t.Fatalf("pending conditional retirement did not fence ID reuse: unavailable=%v err=%v", unavailable, err)
	}
	if phase := mgr.attemptSnapshot(id).phase; phase != attemptPhaseRemovalPending {
		t.Fatalf("conditional retirement phase = %v, want removal pending", phase)
	}

	// Simulate an older binary or direct writer replacing the same ID after the
	// pending decision; the conditional mutation must recheck the record under
	// the same authority and preserve the replacement.
	if err := store.DeleteState(id); err != nil {
		t.Fatalf("simulate replacement removing original record: %v", err)
	}
	const replacementFilename = "surgui-conditional-toctou-replacement.bin"
	newTarget, newFinal, newPartial, newBackup := seedSurguiConditionalRetirementFiles(t, root, id, replacementFilename)
	replacement, err := store.GetDownloadStrict(id)
	if err != nil || replacement == nil || replacement.Incarnation == "" || replacement.Incarnation == token {
		t.Fatalf("replacement record identity = %#v, %v; want distinct from %q", replacement, err, token)
	}
	releaseBarrier()

	select {
	case err := <-result:
		if !errors.Is(err, types.ErrRemovalUnconfirmed) {
			t.Fatalf("conditional retirement after replacement = %v, want ErrRemovalUnconfirmed", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("conditional retirement did not settle after mutation barrier release")
	}
	current, err := store.GetDownloadStrict(id)
	if err != nil || current == nil || current.Incarnation != replacement.Incarnation || current.DestPath != newTarget {
		t.Fatalf("failed conditional retirement changed replacement record: %#v %v", current, err)
	}
	if detail, err := store.AttemptDetailExists(id); err != nil || !detail {
		t.Fatalf("failed conditional retirement changed replacement detail: %v %v", detail, err)
	}
	assertSurguiConditionalRetirementFiles(t, oldTarget, oldFinal, oldPartial, oldBackup)
	assertSurguiConditionalRetirementFiles(t, newTarget, newFinal, newPartial, newBackup)
	if state, err := store.AttemptIdentityState(id); err != nil || state != store.AttemptRetirementPending {
		t.Fatalf("failed conditional retirement state = %q, %v; want pending", state, err)
	}
	if !pool.RemovalSettled(id) {
		t.Fatal("conditional retirement left scheduler authority unsettled")
	}
}
