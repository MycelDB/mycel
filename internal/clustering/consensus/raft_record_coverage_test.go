package consensus

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

type raftRecordCoverage struct {
	Subsystem string
	Scope     string
	Status    string
	Tranche   string
}

var phaseDRaftRecordCoverage = map[string]raftRecordCoverage{
	"identity.principal.put.v1":                {Subsystem: "identity", Scope: "system raft", Status: "covered", Tranche: "unified principal identity"},
	"identity.role_binding.put.v1":             {Subsystem: "identity", Scope: "system raft", Status: "covered", Tranche: "unified principal identity"},
	"identity.capability_grant.put.v1":         {Subsystem: "identity", Scope: "system raft", Status: "covered", Tranche: "unified principal identity"},
	"identity.principal.session.put.v1":        {Subsystem: "identity", Scope: "system raft", Status: "covered", Tranche: "unified principal identity"},
	"catalog.embedding-type.v1":                {Subsystem: "embedding type catalog", Scope: "system raft", Status: "covered", Tranche: "semantic refactoring phase 3"},
	"space.create_with_default_domain.v1":      {Subsystem: "space", Scope: "partition raft", Status: "covered", Tranche: "D1 verify"},
	"space.domain.create.v1":                   {Subsystem: "space/domain", Scope: "partition raft", Status: "covered", Tranche: "D1 verify"},
	"space.domain.update.v1":                   {Subsystem: "space/domain", Scope: "partition raft", Status: "covered", Tranche: "D1 verify"},
	"space.domain.delete.v1":                   {Subsystem: "space/domain", Scope: "partition raft", Status: "covered", Tranche: "D1 verify"},
	"space.delete.v1":                          {Subsystem: "space", Scope: "partition raft", Status: "covered", Tranche: "D1 verify"},
	"graph.commit.v1":                          {Subsystem: "graph", Scope: "partition raft", Status: "covered", Tranche: "D0 verify"},
	"graph.change_journal_cursor.v1":           {Subsystem: "graph derived handoff", Scope: "partition raft", Status: "covered", Tranche: "graph-change outbox phase 3"},
	"blob.meta.put.v1":                         {Subsystem: "blob", Scope: "partition raft", Status: "covered", Tranche: "D3 verify"},
	"blob.meta.delete.v1":                      {Subsystem: "blob", Scope: "partition raft", Status: "covered", Tranche: "D3 verify"},
	"schema.put.v1":                            {Subsystem: "schema", Scope: "partition raft", Status: "covered", Tranche: "D2 verify"},
	"schema.delete.v1":                         {Subsystem: "schema", Scope: "partition raft", Status: "covered", Tranche: "D2 verify"},
	"semantic.global.mutation.v1":              {Subsystem: "semantic", Scope: "system raft", Status: "covered", Tranche: "D4 verify"},
	"semantic.space.mutation.v1":               {Subsystem: "semantic", Scope: "partition raft", Status: "covered", Tranche: "D4 verify"},
	"semantic.space.conditional-mutation.v2":   {Subsystem: "semantic", Scope: "partition raft", Status: "covered", Tranche: "semantic rule conditional state"},
	"semantic.maintenance.mutation.v1":         {Subsystem: "semantic maintenance", Scope: "partition raft", Status: "covered", Tranche: "D4 verify"},
	"inference.global.mutation.v1":             {Subsystem: "inference", Scope: "system WAL; raft gated until inference raft executor", Status: "covered", Tranche: "INF10"},
	"inference.global.authorization-assert.v1": {Subsystem: "inference authorization", Scope: "system raft", Status: "covered", Tranche: "procedure inference control"},
	"inference.control-plane.v1":               {Subsystem: "inference control plane", Scope: "system raft", Status: "covered", Tranche: "semantic refactoring phase 3"},
	"inference.space.mutation.v1":              {Subsystem: "inference", Scope: "space WAL; raft gated until inference raft executor", Status: "covered", Tranche: "INF10"},
	"inference.usage.mutation.v1":              {Subsystem: "inference usage", Scope: "system WAL; raft gated until inference raft executor", Status: "covered", Tranche: "INF10"},
	"inference.budget.mutation.v1":             {Subsystem: "inference budget", Scope: "system WAL; raft gated until inference raft executor", Status: "covered", Tranche: "atomic provider budgets"},
	"automation.mutation.v1":                   {Subsystem: "automation", Scope: "partition raft by domain UUID", Status: "covered", Tranche: "automation raft provisioning"},
	"projection.definition.upsert.v1":          {Subsystem: "projection registry", Scope: "partition raft", Status: "covered", Tranche: "projection materialization phase 1"},
	"projection.frontier.advance.v1":           {Subsystem: "projection registry", Scope: "partition raft", Status: "covered", Tranche: "projection materialization phase 1"},
	"projection.checkpoint.publish.v1":         {Subsystem: "projection registry", Scope: "partition raft", Status: "covered", Tranche: "projection materialization phase 1"},
	"projection.replica.status.v1":             {Subsystem: "projection registry", Scope: "partition raft", Status: "covered", Tranche: "projection materialization phase 1"},
	"daemon.backup.policy.update.v1":           {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "D5 verify"},
	"daemon.backup.delete.v1":                  {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "D5 verify"},
	"daemon.backup.repository.upsert.v1":       {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "backup repository foundation"},
	"daemon.backup.repository.delete.v1":       {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "backup repository foundation"},
	"daemon.backup.repository.validate.v1":     {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "backup repository validation"},
	"daemon.backup.cluster.request.v1":         {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.phase.v1":           {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.barrier.v1":         {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.capture.v1":         {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "snapshot backup providers"},
	"daemon.backup.cluster.node_result.v1":     {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.complete.v1":        {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.fail.v1":            {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.abort.v1":           {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup plan phase 2"},
	"daemon.backup.cluster.blockers.v1":        {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster backup async operation"},
	"daemon.backup.cluster_restore.request.v1": {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster restore async operation"},
	"daemon.backup.cluster_restore.update.v1":  {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster restore async operation"},
	"daemon.backup.cluster_restore.prune.v1":   {Subsystem: "backup", Scope: "system raft", Status: "covered", Tranche: "cluster restore async operation"},
}

func TestPhaseDRaftRecordCoverageClassifiesAllRecordTypes(t *testing.T) {
	records, err := discoverWALRecordTypes()
	if err != nil {
		t.Fatalf("discover WAL record types: %v", err)
	}
	for recordType, decl := range records {
		coverage, ok := phaseDRaftRecordCoverage[recordType]
		if !ok {
			t.Errorf("record type %q declared at %s is missing Phase D raft coverage classification", recordType, decl)
			continue
		}
		if strings.TrimSpace(coverage.Subsystem) == "" || strings.TrimSpace(coverage.Scope) == "" || strings.TrimSpace(coverage.Status) == "" || strings.TrimSpace(coverage.Tranche) == "" {
			t.Errorf("record type %q has incomplete Phase D coverage classification: %#v", recordType, coverage)
		}
	}
	for recordType := range phaseDRaftRecordCoverage {
		if _, ok := records[recordType]; !ok {
			t.Errorf("Phase D coverage classification contains stale record type %q", recordType)
		}
	}
}

func discoverWALRecordTypes() (map[string]string, error) {
	repoRoot := filepath.Clean(filepath.Join("..", "..", ".."))
	internalDir := filepath.Join(repoRoot, "internal")
	re := regexp.MustCompile(`\b(recordType[A-Za-z0-9_]+)\s+wal\.RecordType\s*=\s*"([^"]+)"`)
	out := map[string]string{}
	err := filepath.WalkDir(internalDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		for _, match := range re.FindAllStringSubmatch(string(data), -1) {
			recordType := match[2]
			decl := strings.TrimPrefix(filepath.ToSlash(path), filepath.ToSlash(repoRoot)+"/") + ":" + match[1]
			out[recordType] = decl
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, os.ErrNotExist
	}
	return out, nil
}

func TestPhaseDRaftRecordCoverageSummary(t *testing.T) {
	covered, gaps := []string{}, []string{}
	for recordType, coverage := range phaseDRaftRecordCoverage {
		if coverage.Status == "covered" {
			covered = append(covered, recordType)
		} else {
			gaps = append(gaps, recordType)
		}
	}
	sort.Strings(covered)
	sort.Strings(gaps)
	if len(covered) == 0 {
		t.Fatalf("expected Phase D inventory to include covered records; covered=%v gaps=%v", covered, gaps)
	}
}
