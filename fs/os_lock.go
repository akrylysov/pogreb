//go:build !plan9

package fs

import (
	"os"
)

func (f *osLockFile) Unlock() error {
	if err := os.Remove(f.path); err != nil {
		return err
	}
	return f.Close()
}
