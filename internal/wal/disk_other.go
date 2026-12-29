//go:build !linux

package wal

import (
	"errors"
	"os"
)

// On other systems, the log works the same, but without these two shortcuts.

func reserve(*os.File, int64, int64) error { return errors.ErrUnsupported }

func flush(file *os.File) error { return file.Sync() }
