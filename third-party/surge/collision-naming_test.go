package orchestrator

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
