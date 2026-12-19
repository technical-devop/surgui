package tui

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	tea "charm.land/bubbletea/v2"
	"github.com/SurgeDM/Surge/internal/config"
	downloadservice "github.com/SurgeDM/Surge/internal/service"
	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

const (
	ciVisualPort    = 1700
	ciVisualVersion = "ci-tui-visual-proof"
	ciVisualWidth   = 140
	ciVisualHeight  = 36
	ciVisualMaxView = 4 * 1024 * 1024
)

var (
	ciVisualANSIRegexp = regexp.MustCompile(`\x1b\[[0-?]*[ -/]*[@-~]|\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)`)
	ciVisualSGRRegexp  = regexp.MustCompile(`\x1b\[[0-9;:]*m`)
)

type ciVisualService struct {
	downloadservice.DownloadService
	mu            sync.Mutex
	paused        []string
	resumed       []string
	resumeBatches [][]string
}

func (s *ciVisualService) Pause(id string) error {
	s.mu.Lock()
	s.paused = append(s.paused, id)
	s.mu.Unlock()
	return nil
}

func (s *ciVisualService) Resume(id string) error {
	s.mu.Lock()
	s.resumed = append(s.resumed, id)
	s.mu.Unlock()
	return nil
}

func (s *ciVisualService) ResumeBatch(ids []string) []error {
	s.mu.Lock()
	s.resumeBatches = append(s.resumeBatches, append([]string(nil), ids...))
	s.mu.Unlock()
	return make([]error, len(ids))
}

func (s *ciVisualService) counts() (int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.paused), len(s.resumed), len(s.resumeBatches)
}

type ciVisualViewEvidence struct {
	Foreground             string `json:"foreground"`
	Background             string `json:"background"`
	Bytes                  int    `json:"bytes"`
	SHA256                 string `json:"sha256"`
	StrippedSHA256         string `json:"stripped_sha256"`
	SGRSequences           int    `json:"sgr_sequences"`
	ANSIHasSGR             bool   `json:"ansi_has_sgr"`
	ContainsSyntheticTitle bool   `json:"contains_synthetic_title"`
	ContainsExpectedWarn   bool   `json:"contains_expected_warning"`
}

type ciVisualState struct {
	ID                 string                 `json:"id"`
	PNG                string                 `json:"png"`
	SyntheticTitles    []string               `json:"synthetic_titles"`
	SyntheticURLs      []string               `json:"synthetic_urls"`
	ActualGoAssertions map[string]any         `json:"actual_go_assertions"`
	ViewEvidence       ciVisualViewEvidence   `json:"view_evidence"`
}

type ciVisualTerminal struct {
	Columns       int    `json:"columns"`
	Rows          int    `json:"rows"`
	MonospaceFont string `json:"monospace_font"`
}

type ciVisualManifest struct {
	Schema             string           `json:"schema"`
	CIOnly             bool             `json:"ci_only"`
	SurgeVersion       string           `json:"surge_version"`
	SurgeArchiveSHA256 string           `json:"surge_archive_sha256"`
	HarnessPackage     string           `json:"harness_package"`
	Terminal           ciVisualTerminal `json:"terminal"`
	States             []ciVisualState  `json:"states"`
}

func ciBoolPtr(v bool) *bool {
	return &v
}

func ciRequire(t *testing.T, cond bool, reason string) {
	t.Helper()
	if !cond {
		t.Fatalf("assertion failed: %s", reason)
	}
}

func ciSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func ciStripANSI(s string) string {
	s = ciVisualANSIRegexp.ReplaceAllString(s, "")
	return strings.ReplaceAll(s, "\r", "")
}

func ciPrepareModel(t *testing.T, model RootModel) RootModel {
	t.Helper()
	model.keys = config.DefaultKeyMap()
	updated, _ := model.Update(tea.WindowSizeMsg{Width: ciVisualWidth, Height: ciVisualHeight})
	next, ok := updated.(RootModel)
	ciRequire(t, ok, "window-size update must return RootModel")
	next.lastResizeTime = time.Time{} // Capture the settled frame, like upstream visual fixtures.
	next.UpdateListItems()
	return next
}

func ciCaptureView(t *testing.T, outDir, base string, model RootModel, wantTitles, wantTexts []string) (ciVisualViewEvidence, string) {
	t.Helper()
	view := model.View()
	ciRequire(t, view.Cursor == nil, "visible terminal cursor is unsupported by this renderer")
	ciRequire(t, view.ForegroundColor != nil && view.BackgroundColor != nil, "view must specify terminal colors")
	fr, fg, fb, _ := view.ForegroundColor.RGBA()
	br, bg, bb, _ := view.BackgroundColor.RGBA()
	raw := view.Content
	ciRequire(t, len(raw) > 0, "actual Bubble Tea View must be non-empty")
	ciRequire(t, len(raw) <= ciVisualMaxView, "actual Bubble Tea View exceeds size bound")
	stripped := ciStripANSI(raw)
	ciRequire(t, len(stripped) > 0, "actual Bubble Tea View has no visible text")
	for _, private := range []string{os.Getenv("HOME"), os.Getenv("GITHUB_WORKSPACE"), os.Getenv("RUNNER_TEMP")} {
		ciRequire(t, private == "" || !strings.Contains(stripped, private), "view contains a local path")
	}

	allTitles := true
	for _, title := range wantTitles {
		if !strings.Contains(stripped, title) {
			allTitles = false
		}
	}
	ciRequire(t, allTitles, "actual Bubble Tea View is missing a synthetic title")
	for _, text := range wantTexts {
		ciRequire(t, strings.Contains(stripped, text), "actual Bubble Tea View is missing expected warning text")
	}

	rawBytes := []byte(raw)
	sgrCount := len(ciVisualSGRRegexp.FindAllStringIndex(raw, -1))
	evidence := ciVisualViewEvidence{
		Foreground:             fmt.Sprintf("%02x%02x%02x", fr>>8, fg>>8, fb>>8),
		Background:             fmt.Sprintf("%02x%02x%02x", br>>8, bg>>8, bb>>8),
		Bytes:                  len(rawBytes),
		SHA256:                 ciSHA256Hex(rawBytes),
		StrippedSHA256:         ciSHA256Hex([]byte(stripped)),
		SGRSequences:           sgrCount,
		ANSIHasSGR:             sgrCount > 0,
		ContainsSyntheticTitle: allTitles,
		ContainsExpectedWarn:   len(wantTexts) > 0 && strings.Contains(stripped, wantTexts[0]),
	}

	path := filepath.Join(outDir, base+".ansi")
	if err := os.WriteFile(path, rawBytes, 0600); err != nil {
		t.Fatalf("write captured terminal output: %v", err)
	}
	return evidence, stripped
}

func ciRunStartupHeldState(t *testing.T, outDir string) ciVisualState {
	t.Helper()
	const (
		id    = "ci-startup-held-unknown"
		title = "synthetic-held-queue.iso"
		url   = "https://fixture.invalid/synthetic-held-queue.iso"
	)
	settings := config.DefaultSettings()
	settings.General.AutoResume.Value = true
	settings.General.SkipUpdateCheck.Value = true
	statuses := []types.DownloadStatus{{
		ID:               id,
		URL:              url,
		Filename:         title,
		Status:           "queued",
		AdmissionManaged: ciBoolPtr(true),
		SchedulerMember:  nil,
	}}
	svc := &ciVisualService{}
	model := InitialRootModelWithStatuses(ciVisualPort, ciVisualVersion, svc, nil, settings, false, statuses)
	defer model.cancelEnqueue()
	model = ciPrepareModel(t, model)

	download := model.FindDownloadByID(id)
	ciRequire(t, download != nil, "startup held row must exist")
	ciRequire(t, download.schedulerMembershipUnknown, "unknown scheduler membership must be marked")
	ciRequire(t, download.paused, "unknown-membership startup row must be held paused")
	ciRequire(t, !download.resuming, "unknown-membership startup row must not resume")
	ciRequire(t, !download.startupResume, "unknown-membership startup row must not be auto-selected")
	ciRequire(t, !download.pausing, "unknown-membership startup row must not be pausing")
	ciRequire(t, !download.started, "unknown-membership startup row must not be started")
	ciRequire(t, !download.done, "unknown-membership startup row must not be done")
	ciRequire(t, download.err == nil, "unknown-membership startup row must have no error")
	ids := model.startupResumeIDs()
	ciRequire(t, len(ids) == 0, "unknown-membership startup must not auto-resume")
	ciRequire(t, model.startupResumeCmd() == nil, "unknown-membership startup must not create a resume command")
	pauseCalls, resumeCalls, batchCalls := svc.counts()
	ciRequire(t, pauseCalls == 0 && resumeCalls == 0 && batchCalls == 0, "startup must issue no controls")

	evidence, _ := ciCaptureView(t, outDir, "01-startup-held-unknown-queue", model, []string{title}, nil)
	return ciVisualState{
		ID:              "startup_held_unknown_queue",
		PNG:             "01-startup-held-unknown-queue.png",
		SyntheticTitles: []string{title},
		SyntheticURLs:   []string{url},
		ActualGoAssertions: map[string]any{
			"row_found":                       true,
			"scheduler_membership_unknown":    download.schedulerMembershipUnknown,
			"row_paused":                      download.paused,
			"row_resuming":                    download.resuming,
			"startup_resume_flag":             download.startupResume,
			"row_started":                     download.started,
			"startup_resume_ids_count":        len(ids),
			"startup_resume_cmd_nil":          true,
			"service_pause_calls":             pauseCalls,
			"service_resume_calls":            resumeCalls,
			"service_resume_batch_calls":      batchCalls,
			"view_contains_synthetic_title":   evidence.ContainsSyntheticTitle,
		},
		ViewEvidence: evidence,
	}
}

func ciRunUnknownToggleState(t *testing.T, outDir string) ciVisualState {
	t.Helper()
	const (
		id    = "ci-unknown-toggle"
		title = "synthetic-unknown-toggle.iso"
		url   = "https://fixture.invalid/synthetic-unknown-toggle.iso"
	)
	settings := config.DefaultSettings()
	settings.General.AutoResume.Value = true
	settings.General.SkipUpdateCheck.Value = true
	statuses := []types.DownloadStatus{{
		ID:               id,
		URL:              url,
		Filename:         title,
		Status:           "queued",
		AdmissionManaged: ciBoolPtr(true),
		SchedulerMember:  nil,
	}}
	svc := &ciVisualService{}
	model := InitialRootModelWithStatuses(ciVisualPort, ciVisualVersion, svc, nil, settings, false, statuses)
	defer model.cancelEnqueue()
	model = ciPrepareModel(t, model)

	download := model.FindDownloadByID(id)
	ciRequire(t, download != nil, "unknown-membership row must exist")
	model.SelectedDownloadID = id
	model.UpdateListItems()
	selected := model.GetSelectedDownload()
	ciRequire(t, selected != nil && selected.ID == id, "unknown-membership row must be selected")

	beforeLogs := len(model.logEntries)
	updated, cmd := model.Update(tea.KeyPressMsg{Code: 'p', Text: "p"})
	next, ok := updated.(RootModel)
	ciRequire(t, ok, "toggle update must return RootModel")
	model = next
	ciRequire(t, cmd == nil, "unknown-membership toggle must not issue a command")
	pauseCalls, resumeCalls, batchCalls := svc.counts()
	ciRequire(t, pauseCalls == 0 && resumeCalls == 0 && batchCalls == 0, "unknown-membership toggle must not call service controls")

	ciRequire(t, beforeLogs <= len(model.logEntries), "activity log must not shrink")
	joined := strings.Join(model.logEntries[beforeLogs:], "\n")
	ciRequire(t, strings.Contains(joined, QueuedSchedulerUnconfirmedMessage), "unknown-membership toggle must log the required warning")
	download = model.FindDownloadByID(id)
	ciRequire(t, download != nil, "blocked toggle must retain the row")
	ciRequire(t, download.schedulerMembershipUnknown, "blocked toggle must keep unknown membership")
	ciRequire(t, download.paused, "blocked toggle must keep the row held")
	ciRequire(t, !download.resuming && !download.pausing && !download.done && download.err == nil, "blocked toggle must not mutate row state")

	// The activity pane wraps/truncates long entries; verify the visible prefix,
	// while the full warning is independently asserted in logEntries above.
	const warningPrefix = "Cannot change queued"
	evidence, stripped := ciCaptureView(t, outDir, "02-unknown-membership-toggle-warning", model, []string{title}, []string{warningPrefix})
	ciRequire(t, strings.Contains(stripped, warningPrefix), "warning prefix must be visible in the actual View")
	return ciVisualState{
		ID:              "unknown_membership_toggle_warning",
		PNG:             "02-unknown-membership-toggle-warning.png",
		SyntheticTitles: []string{title},
		SyntheticURLs:   []string{url},
		ActualGoAssertions: map[string]any{
			"toggle_cmd_nil":                 true,
			"warning_logged":                 true,
			"warning_prefix_visible_in_view": strings.Contains(stripped, warningPrefix),
			"state_unchanged":                download.schedulerMembershipUnknown && download.paused && !download.resuming && !download.pausing && !download.done && download.err == nil,
			"service_pause_calls":            pauseCalls,
			"service_resume_calls":           resumeCalls,
			"service_resume_batch_calls":     batchCalls,
			"view_contains_synthetic_title":  evidence.ContainsSyntheticTitle,
		},
		ViewEvidence: evidence,
	}
}

func ciRunStoreFailureResyncState(t *testing.T, outDir string) ciVisualState {
	t.Helper()
	tmpDir := t.TempDir()
	setupTestEnv(t, tmpDir)
	root := store.StateDirectory()
	ciRequire(t, root != "", "state directory must be configured")
	masterPath := filepath.Join(root, "master.gob")
	if err := os.Mkdir(masterPath, 0755); err != nil {
		t.Fatalf("create synthetic failing master path: %v", err)
	}

	realService := downloadservice.NewLocalDownloadService(nil)
	svc := &ciVisualService{DownloadService: realService}
	listed, err := svc.List()
	ciRequire(t, err != nil, "synthetic broken master path must fail List")
	ciRequire(t, len(listed) == 0, "broken master path must not return partial List rows")
	ciRequire(t, errors.Is(err, downloadservice.ErrDownloadListUnavailable), "List failure must preserve unavailable classification")
	ciRequire(t, !strings.Contains(err.Error(), root) && !strings.Contains(err.Error(), "master.gob"), "List failure must not leak a path")

	const (
		queueID    = "ci-retained-queue"
		queueTitle = "synthetic-retained-queue.iso"
		queueURL   = "https://fixture.invalid/synthetic-retained-queue.iso"
		pausedID   = "ci-retained-paused"
		pausedTitle = "synthetic-retained-paused.iso"
		pausedURL  = "https://fixture.invalid/synthetic-retained-paused.iso"
	)
	statuses := []types.DownloadStatus{
		{
			ID:               queueID,
			URL:              queueURL,
			Filename:         queueTitle,
			Status:           "queued",
			AdmissionManaged: ciBoolPtr(true),
			SchedulerMember:  ciBoolPtr(false),
		},
		{
			ID:               pausedID,
			URL:              pausedURL,
			Filename:         pausedTitle,
			Status:           "paused",
			AdmissionManaged: ciBoolPtr(true),
			SchedulerMember:  ciBoolPtr(false),
		},
	}
	settings := config.DefaultSettings()
	settings.General.AutoResume.Value = false
	settings.General.SkipUpdateCheck.Value = true
	model := InitialRootModelWithStatuses(ciVisualPort, ciVisualVersion, svc, nil, settings, false, statuses)
	defer model.cancelEnqueue()
	model = ciPrepareModel(t, model)
	ciRequire(t, model.FindDownloadByID(queueID) != nil && model.FindDownloadByID(pausedID) != nil, "startup must load both retained rows")

	updatedEvent, resyncCmd := model.updateEvents(types.DownloadEvent{Type: types.EventSystem, ResyncRequired: true})
	nextEvent, ok := updatedEvent.(RootModel)
	ciRequire(t, ok, "resync event update must return RootModel")
	model = nextEvent
	ciRequire(t, resyncCmd != nil, "resync request must produce a list command")
	msg, ok := resyncCmd().(resyncDownloadsMsg)
	ciRequire(t, ok, "resync command must return resyncDownloadsMsg")
	ciRequire(t, msg.err != nil, "resync must surface the list failure")
	ciRequire(t, len(msg.statuses) == 0, "resync failure must not include partial statuses")
	ciRequire(t, errors.Is(msg.err, downloadservice.ErrDownloadListUnavailable), "resync failure must preserve unavailable classification")
	ciRequire(t, !strings.Contains(msg.err.Error(), root) && !strings.Contains(msg.err.Error(), "master.gob"), "resync failure must not leak a path")

	beforeLogs := len(model.logEntries)
	updated, nextCmd := model.Update(msg)
	nextModel, ok := updated.(RootModel)
	ciRequire(t, ok, "resync failure update must return RootModel")
	model = nextModel
	ciRequire(t, nextCmd == nil, "resync failure must not schedule another operation")
	ciRequire(t, beforeLogs <= len(model.logEntries), "activity log must not shrink")
	joined := strings.Join(model.logEntries[beforeLogs:], "\n")
	warningText := "Could not refresh download state"
	ciRequire(t, strings.Contains(joined, warningText), "resync failure must log the warning")
	ciRequire(t, strings.Contains(joined, downloadservice.ErrDownloadListUnavailable.Error()), "resync failure must log the sanitized error")
	ciRequire(t, !strings.Contains(joined, root) && !strings.Contains(joined, "master.gob"), "resync warning must not leak a path")

	queueRow := model.FindDownloadByID(queueID)
	pausedRow := model.FindDownloadByID(pausedID)
	ciRequire(t, queueRow != nil && pausedRow != nil, "resync failure must retain existing rows")
	ciRequire(t, len(model.downloads) == 2, "resync failure must retain both rows")
	ciRequire(t, queueRow.paused && !queueRow.resuming && !queueRow.startupResume, "retained queued row must keep held state")
	ciRequire(t, pausedRow.paused && !pausedRow.resuming && !pausedRow.startupResume, "retained paused row must stay paused")
	pauseCalls, resumeCalls, batchCalls := svc.counts()
	ciRequire(t, pauseCalls == 0 && resumeCalls == 0 && batchCalls == 0, "resync failure must issue no controls")

	evidence, stripped := ciCaptureView(
		t,
		outDir,
		"03-persisted-list-failure-resync",
		model,
		[]string{queueTitle, pausedTitle},
		[]string{"Could not refresh"},
	)
	return ciVisualState{
		ID:              "persisted_list_failure_resync",
		PNG:             "03-persisted-list-failure-resync.png",
		SyntheticTitles: []string{queueTitle, pausedTitle},
		SyntheticURLs:   []string{queueURL, pausedURL},
		ActualGoAssertions: map[string]any{
			"list_error_unavailable":         true,
			"resync_failure_has_no_partial":  len(msg.statuses) == 0,
			"resync_cmd_nil":                 nextCmd == nil,
			"warning_logged":                 true,
			"warning_prefix_visible_in_view": strings.Contains(stripped, "Could not refresh"),
			"sanitized_no_path_leak":         !strings.Contains(joined, root) && !strings.Contains(joined, "master.gob"),
			"retained_row_count":             len(model.downloads),
			"service_pause_calls":            pauseCalls,
			"service_resume_calls":           resumeCalls,
			"service_resume_batch_calls":     batchCalls,
			"view_contains_synthetic_titles": evidence.ContainsSyntheticTitle,
		},
		ViewEvidence: evidence,
	}
}

func TestCITUIVisualProof(t *testing.T) {
	InitializeTUI()
	previous := IsTestMode
	IsTestMode = true
	t.Cleanup(func() { IsTestMode = previous })

	outDir := os.Getenv("SURGUI_TUI_VISUAL_OUT")
	ciRequire(t, outDir != "" && filepath.IsAbs(outDir), "SURGUI_TUI_VISUAL_OUT must be an absolute path")
	if err := os.MkdirAll(outDir, 0700); err != nil {
		t.Fatalf("create output dir: %v", err)
	}
	version := os.Getenv("SURGUI_TUI_VISUAL_SURGE_VERSION")
	archiveSHA := os.Getenv("SURGUI_TUI_VISUAL_SURGE_SHA256")
	ciRequire(t, version != "", "SURGUI_TUI_VISUAL_SURGE_VERSION must be set")
	ciRequire(t, archiveSHA != "", "SURGUI_TUI_VISUAL_SURGE_SHA256 must be set")
	ciRequire(t, len(archiveSHA) == 64, "surge archive SHA-256 must have 64 hex characters")

	states := []ciVisualState{
		ciRunStartupHeldState(t, outDir),
		ciRunUnknownToggleState(t, outDir),
		ciRunStoreFailureResyncState(t, outDir),
	}
	manifest := ciVisualManifest{
		Schema:             "surgui-tui-visual-proof/v1",
		CIOnly:             true,
		SurgeVersion:       version,
		SurgeArchiveSHA256: archiveSHA,
		HarnessPackage:     "internal/tui",
		Terminal: ciVisualTerminal{
			Columns:       ciVisualWidth,
			Rows:          ciVisualHeight,
			MonospaceFont: "DejaVu Sans Mono",
		},
		States: states,
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	data = append(data, '\n')
	if err := os.WriteFile(filepath.Join(outDir, "manifest.json"), data, 0600); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
}
