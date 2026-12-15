package cutover

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	OperatorProtocolVersion      = "native-lexical-cutover-operator.v1"
	EquivalenceReportVersion     = "native-lexical-equivalence.v1"
	maximumOperatorDocumentBytes = 1 << 20
)

type OperatorAction string

const (
	OperatorActionPromote  OperatorAction = "PROMOTE"
	OperatorActionRollback OperatorAction = "ROLLBACK"
)

type EquivalenceScope struct {
	IndexVersionID string `json:"index_version_id"`
	SpaceID        string `json:"space_id"`
	DomainID       string `json:"domain_id"`
	Revision       uint64 `json:"revision"`
}

type EquivalenceReport struct {
	Version                 string             `json:"version"`
	Qualified               bool               `json:"qualified"`
	ComparedQueries         uint64             `json:"compared_queries"`
	MismatchCount           uint64             `json:"mismatch_count"`
	CompleteIndexVersionIDs []string           `json:"complete_index_version_ids"`
	Scopes                  []EquivalenceScope `json:"scopes"`
	CompletedAt             string             `json:"completed_at"`
}

type OperatorRequest struct {
	Version          string             `json:"version"`
	RequestID        string             `json:"request_id"`
	Action           OperatorAction     `json:"action"`
	ExpectedRevision uint64             `json:"expected_revision"`
	Equivalence      *EquivalenceReport `json:"equivalence,omitempty"`
}

type OperatorResponse struct {
	Version             string `json:"version"`
	RequestID           string `json:"request_id"`
	Succeeded           bool   `json:"succeeded"`
	ErrorCode           string `json:"error_code,omitempty"`
	Message             string `json:"message,omitempty"`
	State               State  `json:"state"`
	QualificationDigest string `json:"qualification_digest,omitempty"`
	CatchupDigest       string `json:"catchup_digest,omitempty"`
}

type OperatorMailbox struct {
	directory    string
	requestPath  string
	responseRoot string
}

func NewOperatorMailbox(dataDir string) (*OperatorMailbox, error) {
	dataDir = strings.TrimSpace(dataDir)
	if dataDir == "" {
		return nil, ErrInvalid
	}
	return NewOperatorMailboxFromControlDir(filepath.Join(dataDir, "control"))
}

func NewOperatorMailboxFromControlDir(controlDir string) (*OperatorMailbox, error) {
	controlDir = strings.TrimSpace(controlDir)
	if controlDir == "" {
		return nil, ErrInvalid
	}
	directory := filepath.Join(controlDir, "lexical-cutover", "operator")
	return &OperatorMailbox{directory: directory, requestPath: filepath.Join(directory, "request.json"), responseRoot: directory}, nil
}

func (m *OperatorMailbox) Submit(ctx context.Context, request OperatorRequest) (OperatorResponse, error) {
	if m == nil {
		return OperatorResponse{}, ErrInvalid
	}
	request, err := normalizeOperatorRequest(request)
	if err != nil {
		return OperatorResponse{}, err
	}
	payload, err := json.MarshalIndent(request, "", "  ")
	if err != nil {
		return OperatorResponse{}, err
	}
	if len(payload) > maximumOperatorDocumentBytes {
		return OperatorResponse{}, ErrInvalid
	}
	if err := os.MkdirAll(m.directory, 0o700); err != nil {
		return OperatorResponse{}, err
	}
	if err := writeExclusiveDocument(m.requestPath, payload); err != nil {
		return OperatorResponse{}, err
	}
	responsePath := m.responsePath(request.RequestID)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		response, err := readOperatorResponse(responsePath)
		if err == nil {
			_ = os.Remove(responsePath)
			if response.RequestID != request.RequestID {
				return OperatorResponse{}, ErrInvalid
			}
			return response, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return OperatorResponse{}, err
		}
		select {
		case <-ctx.Done():
			return OperatorResponse{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func (m *OperatorMailbox) Pending() (OperatorRequest, bool, error) {
	if m == nil {
		return OperatorRequest{}, false, ErrInvalid
	}
	payload, err := readBoundedDocument(m.requestPath)
	if errors.Is(err, os.ErrNotExist) {
		return OperatorRequest{}, false, nil
	}
	if err != nil {
		return OperatorRequest{}, false, err
	}
	var request OperatorRequest
	if err := decodeStrictJSON(payload, &request); err != nil {
		return OperatorRequest{}, false, err
	}
	request, err = normalizeOperatorRequest(request)
	if err != nil {
		return OperatorRequest{}, false, err
	}
	return request, true, nil
}

func (m *OperatorMailbox) RejectPending() error {
	if m == nil {
		return ErrInvalid
	}
	if err := os.MkdirAll(m.directory, 0o700); err != nil {
		return err
	}
	destination := filepath.Join(m.directory, "rejected-"+uuid.NewString()+".json")
	if err := os.Rename(m.requestPath, destination); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDirectory(m.directory)
}

func (m *OperatorMailbox) Respond(response OperatorResponse) error {
	if m == nil {
		return ErrInvalid
	}
	response.Version = OperatorProtocolVersion
	response.RequestID = canonicalUUID(response.RequestID)
	if response.RequestID == "" || response.State.Revision == 0 {
		return ErrInvalid
	}
	payload, err := json.MarshalIndent(response, "", "  ")
	if err != nil {
		return err
	}
	if len(payload) > maximumOperatorDocumentBytes {
		return ErrInvalid
	}
	if err := writeReplaceDocument(m.responsePath(response.RequestID), payload); err != nil {
		return err
	}
	if err := os.Remove(m.requestPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func (m *OperatorMailbox) responsePath(requestID string) string {
	return filepath.Join(m.responseRoot, "response-"+canonicalUUID(requestID)+".json")
}

func NormalizeEquivalenceReport(report EquivalenceReport) (EquivalenceReport, string, error) {
	report.Version = strings.TrimSpace(report.Version)
	if report.Version != EquivalenceReportVersion || !report.Qualified || report.ComparedQueries == 0 || report.MismatchCount != 0 {
		return EquivalenceReport{}, "", ErrPrecondition
	}
	completedAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(report.CompletedAt))
	if err != nil || completedAt.IsZero() || completedAt.After(time.Now().UTC().Add(time.Minute)) {
		return EquivalenceReport{}, "", ErrInvalid
	}
	report.CompletedAt = completedAt.UTC().Format(time.RFC3339Nano)
	for index, value := range report.CompleteIndexVersionIDs {
		report.CompleteIndexVersionIDs[index] = canonicalUUID(value)
		if report.CompleteIndexVersionIDs[index] == "" {
			return EquivalenceReport{}, "", ErrInvalid
		}
	}
	ids, err := normalizeIDs(report.CompleteIndexVersionIDs)
	if err != nil {
		return EquivalenceReport{}, "", err
	}
	report.CompleteIndexVersionIDs = ids
	if len(report.Scopes) != len(ids) {
		return EquivalenceReport{}, "", ErrInvalid
	}
	seen := make(map[string]struct{}, len(report.Scopes))
	for index := range report.Scopes {
		scope := &report.Scopes[index]
		scope.IndexVersionID = canonicalUUID(scope.IndexVersionID)
		scope.SpaceID = strings.TrimSpace(scope.SpaceID)
		scope.DomainID = canonicalUUID(scope.DomainID)
		if scope.IndexVersionID == "" || scope.SpaceID == "" || scope.DomainID == "" || scope.Revision == 0 {
			return EquivalenceReport{}, "", ErrInvalid
		}
		if _, duplicate := seen[scope.IndexVersionID]; duplicate {
			return EquivalenceReport{}, "", ErrInvalid
		}
		seen[scope.IndexVersionID] = struct{}{}
	}
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			return EquivalenceReport{}, "", ErrInvalid
		}
	}
	sort.Slice(report.Scopes, func(i, j int) bool { return report.Scopes[i].IndexVersionID < report.Scopes[j].IndexVersionID })
	payload, err := json.Marshal(report)
	if err != nil {
		return EquivalenceReport{}, "", err
	}
	digest := sha256.Sum256(payload)
	return report, hex.EncodeToString(digest[:]), nil
}

func normalizeOperatorRequest(request OperatorRequest) (OperatorRequest, error) {
	request.Version = strings.TrimSpace(request.Version)
	request.RequestID = canonicalUUID(request.RequestID)
	request.Action = OperatorAction(strings.ToUpper(strings.TrimSpace(string(request.Action))))
	if request.Version != OperatorProtocolVersion || request.RequestID == "" || request.ExpectedRevision == 0 {
		return OperatorRequest{}, ErrInvalid
	}
	switch request.Action {
	case OperatorActionPromote:
		if request.Equivalence == nil {
			return OperatorRequest{}, ErrInvalid
		}
		report, _, err := NormalizeEquivalenceReport(*request.Equivalence)
		if err != nil {
			return OperatorRequest{}, err
		}
		request.Equivalence = &report
	case OperatorActionRollback:
		if request.Equivalence != nil {
			return OperatorRequest{}, ErrInvalid
		}
	default:
		return OperatorRequest{}, ErrInvalid
	}
	return request, nil
}

func readOperatorResponse(path string) (OperatorResponse, error) {
	payload, err := readBoundedDocument(path)
	if err != nil {
		return OperatorResponse{}, err
	}
	var response OperatorResponse
	if err := decodeStrictJSON(payload, &response); err != nil || strings.TrimSpace(response.Version) != OperatorProtocolVersion {
		return OperatorResponse{}, ErrInvalid
	}
	return response, nil
}

func readBoundedDocument(path string) ([]byte, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	payload, err := io.ReadAll(io.LimitReader(file, maximumOperatorDocumentBytes+1))
	if err != nil {
		return nil, err
	}
	if len(payload) > maximumOperatorDocumentBytes {
		return nil, ErrInvalid
	}
	return payload, nil
}

func decodeStrictJSON(payload []byte, value any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value); err != nil {
		return ErrInvalid
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return ErrInvalid
	}
	return nil
}

func writeExclusiveDocument(path string, payload []byte) error {
	temporary := path + ".tmp-" + uuid.NewString()
	if err := writeSyncedFile(temporary, payload); err != nil {
		return err
	}
	if err := os.Link(temporary, path); err != nil {
		_ = os.Remove(temporary)
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: another lexical cutover request is pending", ErrConflict)
		}
		return err
	}
	_ = os.Remove(temporary)
	return syncDirectory(filepath.Dir(path))
}

func writeReplaceDocument(path string, payload []byte) error {
	temporary := path + ".tmp-" + uuid.NewString()
	if err := writeSyncedFile(temporary, payload); err != nil {
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func writeSyncedFile(path string, payload []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(payload)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

func canonicalUUID(value string) string {
	id, err := uuid.Parse(strings.TrimSpace(value))
	if err != nil || id == uuid.Nil {
		return ""
	}
	return id.String()
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}
