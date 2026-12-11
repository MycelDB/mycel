package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	embeddingmodel "github.com/myceldb/mycel/internal/embedding/model"
)

const (
	mappingTableVersion  = 1
	mappingTableFilename = "locations.json"
)

type MappingEntry struct {
	EmbeddingID  embeddingmodel.EmbeddingID `json:"embedding_id"`
	Location     Location                   `json:"location"`
	VectorSHA256 string                     `json:"vector_sha256"`
}

type MappingTable struct {
	Version    int            `json:"version"`
	Generation uint64         `json:"generation"`
	Revision   uint64         `json:"revision"`
	Entries    []MappingEntry `json:"entries"`
	SHA256     string         `json:"sha256"`
}

type mappingTableDigest struct {
	Version    int            `json:"version"`
	Generation uint64         `json:"generation"`
	Revision   uint64         `json:"revision"`
	Entries    []MappingEntry `json:"entries"`
}

func (s *Store) LoadMappingTable() (MappingTable, bool, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return MappingTable{}, false, errors.New("authoritative vector store is closed")
	}
	return readMappingTable(filepath.Join(s.directory, mappingTableFilename))
}

func (s *Store) PublishMappingTable(revision uint64, mappings map[embeddingmodel.EmbeddingID]Location) (MappingTable, error) {
	if revision == 0 {
		return MappingTable{}, errors.New("vector mapping table revision is required")
	}
	s.mu.RLock()
	if s.closed {
		s.mu.RUnlock()
		return MappingTable{}, errors.New("authoritative vector store is closed")
	}
	entries := make([]MappingEntry, 0, len(mappings))
	for id, location := range mappings {
		segment, ok := s.segments[location.SegmentID]
		if !ok {
			s.mu.RUnlock()
			return MappingTable{}, fmt.Errorf("authoritative vector segment %s not found", location.SegmentID)
		}
		vector, err := segment.Read(location.Slot)
		if err != nil {
			s.mu.RUnlock()
			return MappingTable{}, err
		}
		digest := sha256.Sum256(vector)
		entries = append(entries, MappingEntry{EmbeddingID: id, Location: location, VectorSHA256: hex.EncodeToString(digest[:])})
	}
	s.mu.RUnlock()
	sort.Slice(entries, func(i, j int) bool { return entries[i].EmbeddingID < entries[j].EmbeddingID })
	current, present, err := readMappingTable(filepath.Join(s.directory, mappingTableFilename))
	if err != nil {
		return MappingTable{}, err
	}
	generation := uint64(1)
	if present {
		if revision < current.Revision {
			return MappingTable{}, errors.New("vector mapping table revision cannot move backward")
		}
		generation = current.Generation + 1
	}
	table := MappingTable{Version: mappingTableVersion, Generation: generation, Revision: revision, Entries: entries}
	table.SHA256, err = mappingTableSHA256(table)
	if err != nil {
		return MappingTable{}, err
	}
	if err := writeMappingTable(filepath.Join(s.directory, mappingTableFilename), table); err != nil {
		return MappingTable{}, err
	}
	return cloneMappingTable(table), nil
}

func ValidateMappingTable(table MappingTable) error {
	if table.Version != mappingTableVersion || table.Generation == 0 || table.Revision == 0 || len(table.SHA256) != sha256.Size*2 {
		return errors.New("authoritative vector mapping table header is invalid")
	}
	previous := embeddingmodel.EmbeddingID("")
	for _, entry := range table.Entries {
		if strings.TrimSpace(string(entry.EmbeddingID)) == "" || entry.EmbeddingID <= previous || strings.TrimSpace(string(entry.Location.SegmentID)) == "" || len(entry.VectorSHA256) != sha256.Size*2 {
			return errors.New("authoritative vector mapping table entry is invalid")
		}
		previous = entry.EmbeddingID
	}
	digest, err := mappingTableSHA256(table)
	if err != nil || digest != table.SHA256 {
		return errors.New("authoritative vector mapping table checksum mismatch")
	}
	return nil
}

func mappingTableSHA256(table MappingTable) (string, error) {
	payload, err := json.Marshal(mappingTableDigest{Version: table.Version, Generation: table.Generation, Revision: table.Revision, Entries: table.Entries})
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(payload)
	return hex.EncodeToString(digest[:]), nil
}

func readMappingTable(path string) (MappingTable, bool, error) {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return MappingTable{}, false, nil
	}
	if err != nil {
		return MappingTable{}, false, err
	}
	if len(raw) == 0 || len(raw) > 256*1024*1024 {
		return MappingTable{}, true, errors.New("authoritative vector mapping table size is invalid")
	}
	var table MappingTable
	if err := json.Unmarshal(raw, &table); err != nil {
		return MappingTable{}, true, fmt.Errorf("decode authoritative vector mapping table: %w", err)
	}
	if err := ValidateMappingTable(table); err != nil {
		return MappingTable{}, true, err
	}
	return table, true, nil
}

func writeMappingTable(path string, table MappingTable) error {
	if err := ValidateMappingTable(table); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(table, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	temporary := path + ".tmp"
	file, err := os.OpenFile(temporary, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(temporary)
		return err
	}
	if err := file.Close(); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func cloneMappingTable(value MappingTable) MappingTable {
	value.Entries = append([]MappingEntry(nil), value.Entries...)
	return value
}
