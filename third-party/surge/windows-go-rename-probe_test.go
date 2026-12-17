//go:build windows

package orchestrator

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/SurgeDM/Surge/internal/store"
	"github.com/SurgeDM/Surge/internal/types"
)

const (
	surguiGoRenameProbeMode   = "SURGUI_GO_RENAME_PROBE_MODE"
	surguiGoRenameProbeTarget = "SURGUI_GO_RENAME_PROBE_TARGET"
	surguiGoRenameProbeResult = "SURGUI_GO_RENAME_PROBE_RESULT"
	surguiGoRenameProbeState  = "SURGUI_GO_RENAME_PROBE_STATE"
	surguiGoRenameProbeJob    = "SURGUI_GO_RENAME_PROBE_JOB"
	surguiGoRenameProbeMarker = "SURGUI_GO_RENAME_PROBE_MARKER"
)

func surguiGoRenameProbeWriteResult(resultPath, token string) {
	if resultPath == "" {
		return
	}
	_ = os.WriteFile(resultPath, []byte(token), 0o600)
}

func surguiGoRenameProbeReplacementClass(err error) string {
	switch {
	case err == nil:
		return "ok"
	case errors.Is(err, errReplacementRecoveryRequired):
		return "recovery_required"
	case errors.Is(err, errReplacementUnsupported):
		return "unsupported"
	case errors.Is(err, errReplacementCandidateExists):
		return "candidate_exists"
	case errors.Is(err, errReplacementManifestExists):
		return "manifest_exists"
	case errors.Is(err, types.ErrDestinationExists):
		return "target_changed"
	default:
		return "failed"
	}
}

func TestSurguiWindowsGoRenameProbeHelper(t *testing.T) {
	mode := os.Getenv(surguiGoRenameProbeMode)
	if mode == "" {
		return
	}
	target := os.Getenv(surguiGoRenameProbeTarget)
	resultPath := os.Getenv(surguiGoRenameProbeResult)
	stateDir := os.Getenv(surguiGoRenameProbeState)
	if target == "" || resultPath == "" || stateDir == "" {
		surguiGoRenameProbeWriteResult(resultPath, "failed")
		return
	}
	switch mode {
	case "normal":
		if err := finalizeCompletedFile(target); err != nil {
			surguiGoRenameProbeWriteResult(resultPath, "failed")
			return
		}
		surguiGoRenameProbeWriteResult(resultPath, "ok")
	case "replacement":
		jobID := os.Getenv(surguiGoRenameProbeJob)
		marker := os.Getenv(surguiGoRenameProbeMarker)
		if jobID == "" || marker == "" {
			surguiGoRenameProbeWriteResult(resultPath, "failed")
			return
		}
		store.Configure(filepath.Join(stateDir, "probe.db"))
		info, err := os.Lstat(target)
		if err != nil {
			surguiGoRenameProbeWriteResult(resultPath, "failed")
			return
		}
		err = finalizeArtifactReplaceWithRecovery(jobID, marker, target, info)
		surguiGoRenameProbeWriteResult(resultPath, surguiGoRenameProbeReplacementClass(err))
	default:
		surguiGoRenameProbeWriteResult(resultPath, "invalid_mode")
	}
}
