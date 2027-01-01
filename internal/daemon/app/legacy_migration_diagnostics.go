package app

import (
	"log/slog"

	inferenceservice "github.com/myceldb/mycel/internal/inference/service"
)

func logLegacyInferenceMigrationBlockers(logger *slog.Logger, report inferenceservice.LegacyInferenceMigrationReport) {
	if logger == nil || len(report.Blockers) == 0 {
		return
	}
	logger.Warn(
		"authoritative inference bootstrap blocked by legacy migration",
		"blocker_count", len(report.Blockers),
		"blocker_categories", report.SanitizedBlockerSummary(),
	)
}
