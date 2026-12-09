//go:build darwin || linux

package hnsw

import (
	"os"

	"golang.org/x/sys/unix"
)

func mapReadOnly(file *os.File, offset int64, length int) ([]byte, func() error, error) {
	if file == nil || length <= 0 {
		return nil, nil, nil
	}
	pageSize := int64(os.Getpagesize())
	alignedOffset := offset - offset%pageSize
	delta64 := offset - alignedOffset
	maximumInt := int64(^uint(0) >> 1)
	if delta64 < 0 || delta64 > maximumInt || int64(length) > maximumInt-delta64 {
		return nil, nil, unix.EOVERFLOW
	}
	delta := int(delta64)
	mapped, err := unix.Mmap(int(file.Fd()), alignedOffset, delta+length, unix.PROT_READ, unix.MAP_SHARED)
	if err != nil {
		return nil, nil, err
	}
	view := mapped[delta : delta+length]
	return view, func() error { return unix.Munmap(mapped) }, nil
}
