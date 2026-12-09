//go:build !darwin && !linux

package hnsw

import "os"

func mapReadOnly(_ *os.File, _ int64, _ int) ([]byte, func() error, error) {
	return nil, nil, nil
}
