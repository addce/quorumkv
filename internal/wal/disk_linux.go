package wal

import (
	"os"
	"syscall"
)

// reserve makes the file longer, from the given position on. The new space reads as zeros.
func reserve(file *os.File, from, length int64) error {
	return syscall.Fallocate(int(file.Fd()), 0, from, length)
}

// flush waits until the data is on the disk. Unlike Sync, it does not wait for things that nobody
// needs after a crash, like the time of the last change.
func flush(file *os.File) error { return syscall.Fdatasync(int(file.Fd())) }
