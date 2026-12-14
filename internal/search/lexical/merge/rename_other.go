//go:build !darwin && !linux

package merge

import "errors"

func renameManifestNoReplace(_, _ string) error {
	return errors.New("lexical merge: atomic no-replace rename is unsupported on this platform")
}
