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
