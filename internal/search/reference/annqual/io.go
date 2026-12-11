package annqual

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
)

func MarshalGroundTruth(truth GroundTruth) ([]byte, error) {
	raw, err := json.MarshalIndent(truth, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func WriteGroundTruth(path string, truth GroundTruth) (string, error) {
	raw, err := MarshalGroundTruth(truth)
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}

func FileSHA256(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	digest := sha256.Sum256(raw)
	return hex.EncodeToString(digest[:]), nil
}
