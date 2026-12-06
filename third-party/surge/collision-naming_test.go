package orchestrator

import (
	"os"
	"path/filepath"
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

	if err := finalizeArtifact(target, types.ArtifactPolicy{OnExists: "replace"}); err != nil {
		t.Fatalf("finalizeArtifact with OnExists=replace must publish the completed artifact over an existing destination: %v", err)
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
