package target

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/google/uuid"
	lexicalsegment "github.com/myceldb/mycel/internal/search/lexical/segment"
)

type PublishedFile struct {
	Path     string
	Metadata Metadata
}

func Publish(ctx context.Context, dataRoot string, input BuildInput) (PublishedFile, error) {
	if err := ctx.Err(); err != nil {
		return PublishedFile{}, err
	}
	segmentID, err := parseRequiredUUID(input.SegmentID)
	if err != nil {
		return PublishedFile{}, fmt.Errorf("%w: segment identity", ErrIncompatible)
	}
	indexVersionID, err := parseRequiredUUID(input.IndexVersionID)
	if err != nil {
		return PublishedFile{}, fmt.Errorf("%w: index version identity", ErrIncompatible)
	}
	searchRoot := filepath.Join(dataRoot, filepath.Dir(filepath.FromSlash(lexicalsegment.TargetRoot)))
	targetRoot := filepath.Join(dataRoot, filepath.FromSlash(lexicalsegment.TargetRoot))
	indexDirectory := filepath.Join(targetRoot, indexVersionID.String())
	if err := ensureDirectory(searchRoot, false); err != nil {
		return PublishedFile{}, err
	}
	for _, directory := range []string{targetRoot, indexDirectory} {
		if err := ensureDirectory(directory, true); err != nil {
			return PublishedFile{}, err
		}
	}
	finalPath := filepath.Join(indexDirectory, segmentID.String()+".mycllex")
	if _, err := os.Lstat(finalPath); err == nil {
		return PublishedFile{}, os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return PublishedFile{}, err
	}
	temporaryPath := filepath.Join(indexDirectory, "."+segmentID.String()+".tmp-"+uuid.NewString())
	metadata, err := WriteFile(ctx, temporaryPath, input)
	if err != nil {
		return PublishedFile{}, err
	}
	published := false
	defer func() {
		if !published {
			_ = os.Remove(temporaryPath)
		}
	}()
	reader, err := Open(ctx, temporaryPath, OpenOptions{ExpectedSegmentID: segmentID.String(), ExpectedIndexVersionID: indexVersionID.String(), ExpectedSHA256: metadata.SHA256, ExpectedBinding: &input.Binding})
	if err != nil {
		return PublishedFile{}, err
	}
	if err := reader.Close(); err != nil {
		return PublishedFile{}, err
	}
	if err := ctx.Err(); err != nil {
		return PublishedFile{}, err
	}
	if err := renameNoReplace(temporaryPath, finalPath); err != nil {
		return PublishedFile{}, err
	}
	if err := ctx.Err(); err != nil {
		_ = os.Remove(finalPath)
		_ = syncDirectory(indexDirectory)
		return PublishedFile{}, err
	}
	if err := syncDirectory(indexDirectory); err != nil {
		_ = os.Remove(finalPath)
		_ = syncDirectory(indexDirectory)
		return PublishedFile{}, err
	}
	published = true
	return PublishedFile{Path: finalPath, Metadata: metadata}, nil
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	return errors.Join(directory.Sync(), directory.Close())
}

func ensureDirectory(path string, private bool) error {
	if err := os.MkdirAll(path, os.FileMode(lexicalsegment.RequiredPrivateDirectoryMode)); err != nil {
		return err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("%w: target directory is not a real directory", ErrCorrupt)
	}
	if private {
		if err := os.Chmod(path, os.FileMode(lexicalsegment.RequiredPrivateDirectoryMode)); err != nil {
			return err
		}
	}
	return nil
}
