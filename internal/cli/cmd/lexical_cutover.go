package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/myceldb/mycel/internal/cli/app"
	lexicalcutover "github.com/myceldb/mycel/internal/search/lexical/cutover"
	"github.com/spf13/cobra"
)

const maximumLexicalCutoverReportBytes = 1 << 20

func NewAdminLexicalCutoverCommand(a *app.App) *cobra.Command {
	command := &cobra.Command{Use: "lexical-cutover", Short: "Manage local native lexical serving authority"}
	command.AddCommand(newLexicalCutoverStatusCommand(a), newLexicalCutoverPromoteCommand(a), newLexicalCutoverRollbackCommand(a))
	return command
}

func newLexicalCutoverStatusCommand(a *app.App) *cobra.Command {
	var controlDir string
	command := &cobra.Command{Use: "status", Short: "Show persistent local lexical serving authority", RunE: func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(controlDir) == "" {
			return errors.New("--control-dir is required")
		}
		store, err := lexicalcutover.NewFileStore(filepath.Join(controlDir, "lexical-cutover.json"))
		if err != nil {
			return err
		}
		state, err := store.Load()
		if err != nil {
			return fmt.Errorf("read lexical cutover state: %w", err)
		}
		return a.Print(state, fmt.Sprintf("lexical authority: %s revision=%d legacy_writes=%v\n", state.Authority, state.Revision, state.LegacyWritesEnabled))
	}}
	command.Flags().StringVar(&controlDir, "control-dir", "", "local myceld control directory")
	return command
}

func newLexicalCutoverPromoteCommand(a *app.App) *cobra.Command {
	var controlDir, reportPath string
	var expectedRevision uint64
	var timeout time.Duration
	command := &cobra.Command{Use: "promote", Short: "Promote qualified local native lexical serving authority", RunE: func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(controlDir) == "" || strings.TrimSpace(reportPath) == "" || expectedRevision == 0 {
			return errors.New("--control-dir, --equivalence-report, and --expected-revision are required")
		}
		report, err := readLexicalEquivalenceReport(reportPath)
		if err != nil {
			return err
		}
		request := lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionPromote, ExpectedRevision: expectedRevision, Equivalence: &report}
		return submitLexicalCutoverRequest(cmd.Context(), a, controlDir, timeout, request)
	}}
	command.Flags().StringVar(&controlDir, "control-dir", "", "local myceld control directory")
	command.Flags().StringVar(&reportPath, "equivalence-report", "", "qualified native lexical equivalence report JSON")
	command.Flags().Uint64Var(&expectedRevision, "expected-revision", 0, "exact current lexical authority revision")
	command.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "maximum time to wait for daemon completion")
	return command
}

func newLexicalCutoverRollbackCommand(a *app.App) *cobra.Command {
	var controlDir string
	var expectedRevision uint64
	var timeout time.Duration
	command := &cobra.Command{Use: "rollback", Short: "Rebuild legacy lexical state and roll back local serving authority", RunE: func(cmd *cobra.Command, _ []string) error {
		if strings.TrimSpace(controlDir) == "" || expectedRevision == 0 {
			return errors.New("--control-dir and --expected-revision are required")
		}
		request := lexicalcutover.OperatorRequest{Version: lexicalcutover.OperatorProtocolVersion, RequestID: uuid.NewString(), Action: lexicalcutover.OperatorActionRollback, ExpectedRevision: expectedRevision}
		return submitLexicalCutoverRequest(cmd.Context(), a, controlDir, timeout, request)
	}}
	command.Flags().StringVar(&controlDir, "control-dir", "", "local myceld control directory")
	command.Flags().Uint64Var(&expectedRevision, "expected-revision", 0, "exact current lexical authority revision")
	command.Flags().DurationVar(&timeout, "timeout", 5*time.Minute, "maximum time to wait for daemon completion")
	return command
}

func submitLexicalCutoverRequest(parent context.Context, a *app.App, controlDir string, timeout time.Duration, request lexicalcutover.OperatorRequest) error {
	if timeout <= 0 {
		return errors.New("--timeout must be positive")
	}
	mailbox, err := lexicalcutover.NewOperatorMailboxFromControlDir(controlDir)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	response, err := mailbox.Submit(ctx, request)
	if err != nil {
		return fmt.Errorf("submit lexical cutover request: %w", err)
	}
	if !response.Succeeded {
		return fmt.Errorf("%s: %s", response.ErrorCode, response.Message)
	}
	return a.Print(response, fmt.Sprintf("lexical authority: %s revision=%d\n", response.State.Authority, response.State.Revision))
}

func readLexicalEquivalenceReport(path string) (lexicalcutover.EquivalenceReport, error) {
	file, err := os.Open(path)
	if err != nil {
		return lexicalcutover.EquivalenceReport{}, err
	}
	defer file.Close()
	payload, err := io.ReadAll(io.LimitReader(file, maximumLexicalCutoverReportBytes+1))
	if err != nil {
		return lexicalcutover.EquivalenceReport{}, err
	}
	if len(payload) > maximumLexicalCutoverReportBytes {
		return lexicalcutover.EquivalenceReport{}, errors.New("equivalence report exceeds 1 MiB")
	}
	var report lexicalcutover.EquivalenceReport
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&report); err != nil {
		return lexicalcutover.EquivalenceReport{}, fmt.Errorf("decode equivalence report: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return lexicalcutover.EquivalenceReport{}, errors.New("equivalence report contains trailing data")
	}
	report, _, err = lexicalcutover.NormalizeEquivalenceReport(report)
	if err != nil {
		return lexicalcutover.EquivalenceReport{}, fmt.Errorf("validate equivalence report: %w", err)
	}
	return report, nil
}
