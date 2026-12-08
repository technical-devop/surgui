package orchestrator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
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

	entries, readErr := os.ReadDir(dir)
	if readErr != nil {
		t.Fatalf("enumerate temp directory: %v", readErr)
	}
	if len(entries) != 2 {
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Fatalf("rejected replacement must not create a backup; directory entries: %v", names)
	}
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
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate temp directory: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("unsupported primitive must not create a backup or copy: %v", entries)
	}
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

	if _, err := moveArtifactToUniqueBackup(target, expected); err == nil {
		t.Fatal("changed destination must fail the pre-move recheck")
	}
	if data, err := os.ReadFile(target); err != nil || string(data) != changedContents {
		t.Fatalf("changed target bytes must be retained: %q %v", data, err)
	}
	if _, err := os.Lstat(artifactBackupPath(target, 1)); !os.IsNotExist(err) {
		t.Fatalf("changed destination must not be moved to a backup: %v", err)
	}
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
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("enumerate directory: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("unauthorized replay created extra files: %v", entries)
	}
}

func TestCollisionReplaceIntegrityFailureBeforeBackup(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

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
	if _, err := os.Lstat(artifactBackupPath(target, 1)); !os.IsNotExist(err) {
		t.Fatalf("digest failure must not create a backup: %v", err)
	}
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
	if _, err := os.Lstat(artifactBackupPath(target, 1)); !os.IsNotExist(err) {
		t.Fatalf("symlink rejection must not create a backup: %v", err)
	}
}

func TestCollisionReplaceDuplicateCompletionClaimsAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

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
	backup := artifactBackupPath(target, 1)
	if data, err := os.ReadFile(backup); err != nil || string(data) != string(oldContents) {
		t.Fatalf("backup bytes = %q (%v), want %q", data, err, oldContents)
	}
	if _, err := os.Lstat(artifactBackupPath(target, 2)); !os.IsNotExist(err) {
		t.Fatalf("duplicate completion created a second backup: %v", err)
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
		if from == target && to == artifactBackupPath(target, 1) {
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
	backupPath := artifactBackupPath(target, 1)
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

func TestCollisionReplaceRemovalEventRevokesAuthorizationOnce(t *testing.T) {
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
}

func TestCollisionReplaceIntegrityFailureRevokesAuthorizationOnce(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)

	dir := t.TempDir()
	target := filepath.Join(dir, "artifact.bin")
	working := target + types.IncompleteSuffix
	oldContents := []byte("old target bytes")
	newContents := []byte("new working bytes")
	if err := os.WriteFile(target, oldContents, 0o600); err != nil {
		t.Fatalf("seed target: %v", err)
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
	if _, err := os.Lstat(artifactBackupPath(target, 1)); !os.IsNotExist(err) {
		t.Fatalf("integrity failure must not create a backup: %v", err)
	}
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

func TestCollisionReplaceErrorEventStaysGeneric(t *testing.T) {
	resetReplacementAuthorizationsForTest()
	t.Cleanup(resetReplacementAuthorizationsForTest)
	_ = setupEventStateDB(t)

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
		Artifact:   types.ArtifactPolicy{OnExists: "replace", ReplacementID: "generic-error-marker"},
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
}
