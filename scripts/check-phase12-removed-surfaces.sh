#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

fail=0
for path in \
  internal/daemon/api/admin/semantic_service.go \
  internal/daemon/api/admin/semantic_maintenance_service.go \
  internal/daemon/api/admin/semantic_migration_service.go \
  internal/daemon/api/admin/lexical_maintenance_service.go \
  internal/daemon/api/client/semantic_service.go \
  internal/daemon/api/client/search_service.go \
  internal/cli/cmd/semantic.go \
  internal/cli/cmd/search.go \
  scripts/write-gen-compat.sh; do
  if [[ -e "$path" ]]; then
    echo "phase 12 removal check failed: obsolete compatibility file remains: $path" >&2
    fail=1
  fi
done

forbidden='(AdminIntelligenceAccess(Profile|Credential|Grant|Policy|Usage)Service|AdminSemantic(Service|MaintenanceService|MigrationService)|AdminLexicalMaintenanceService|mycel\.client\.v1\.(SemanticService|SearchService)|Unimplemented(SemanticService|SearchService)Server|Register(SemanticService|SearchService)Server)'
hits="$(rg -n "$forbidden" internal cmd scripts --glob '*.go' --glob '*.sh' --glob '!**/*_test.go' --glob '!scripts/check-phase12-removed-surfaces.sh' || true)"
if [[ -n "$hits" ]]; then
  echo "phase 12 removal check failed: removed generated service symbols remain" >&2
  printf '%s\n' "$hits" | sed 's/^/  /' >&2
  fail=1
fi

semantic_mode_hits="$(rg -n '(SemanticMode|GetSemanticMode)' internal/gen/mycel/client/v1 --glob '*.go' 2>/dev/null || true)"
if [[ -n "$semantic_mode_hits" ]]; then
  echo "phase 12 removal check failed: generated client bindings still expose a semantic mode field or accessor" >&2
  printf '%s\n' "$semantic_mode_hits" | sed 's/^/  /' >&2
  fail=1
fi

if [[ "$fail" -ne 0 ]]; then
  exit 1
fi

echo "phase 12 removed-surface checks passed"
