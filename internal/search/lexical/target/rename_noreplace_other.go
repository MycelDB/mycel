//go:build !darwin && !linux

package target

import "errors"

func renameNoReplace(_, _ string) error {
	return errors.New("lexical target: atomic no-replace rename is unsupported on this platform")
}
