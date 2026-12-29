// Package wal is a write-ahead log: an append-only file of records that survives a crash.
//
// Each record is
//
//	length (4 bytes) | CRC-32 checksum (4 bytes) | payload (length bytes)
//
// If the machine stops in the middle of a write, the last record is incomplete or damaged.
// Open notices that by the length and the checksum, and cuts it off.
package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

const headerSize = 8

type Log struct {
	file   *os.File
	size   int64
	fsync  bool
	failed error // set after the first failed write; the log accepts nothing after that
}

// Open reads the log at path, calls each for every complete record in order, and returns the log
// ready for new records. dropped is the number of damaged bytes it removed from the end.
// With fsync false, Append is faster, but a power failure can lose the latest records.
func Open(path string, fsync bool, each func(payload []byte) error) (log *Log, dropped int64, err error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, 0, err
	}
	defer func() {
		if err != nil {
			file.Close()
		}
	}()
	// Two servers writing to one file would destroy it. The lock ends with the process, even after a crash.
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, 0, fmt.Errorf("%s is in use by another server", path)
	}

	data, err := io.ReadAll(file)
	if err != nil {
		return nil, 0, err
	}
	rest := data
	for {
		payload, after, ok := next(rest)
		if !ok {
			break
		}
		if err := each(payload); err != nil {
			return nil, 0, err
		}
		rest = after
	}

	size := int64(len(data) - len(rest))
	if len(rest) > 0 {
		if err := file.Truncate(size); err != nil {
			return nil, 0, err
		}
		if err := file.Sync(); err != nil {
			return nil, 0, err
		}
	}
	if _, err := file.Seek(size, io.SeekStart); err != nil {
		return nil, 0, err
	}
	return &Log{file: file, size: size, fsync: fsync}, int64(len(rest)), nil
}

// next splits the first record off data. ok is false if data does not start with a complete, undamaged record.
func next(data []byte) (payload, rest []byte, ok bool) {
	if len(data) < headerSize {
		return nil, data, false
	}
	length := uint64(binary.LittleEndian.Uint32(data[0:4]))
	checksum := binary.LittleEndian.Uint32(data[4:8])
	body := data[headerSize:]
	// After a crash a file can end in zeros. That would look like valid empty records, because the
	// checksum of nothing is 0, so empty records are not allowed.
	if length == 0 || length > uint64(len(body)) {
		return nil, data, false
	}
	payload = body[:length]
	if crc32.ChecksumIEEE(payload) != checksum {
		return nil, data, false
	}
	return payload, body[length:], true
}

// AppendRecord adds one record to buf, in the format of the file.
func AppendRecord(buf, payload []byte) []byte {
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(payload)))
	buf = binary.LittleEndian.AppendUint32(buf, crc32.ChecksumIEEE(payload))
	return append(buf, payload...)
}

// Append writes all payloads with one disk flush. When it returns nil, they survive a crash.
func (l *Log) Append(payloads ...[]byte) error {
	if l.failed != nil {
		return l.failed
	}
	var buf []byte
	for _, p := range payloads {
		if len(p) == 0 {
			return errors.New("wal: empty record")
		}
		buf = AppendRecord(buf, p)
	}
	_, err := l.file.Write(buf)
	if err == nil && l.fsync {
		// Write only hands the data to the operating system. Sync waits until it is on the disk.
		err = l.file.Sync()
	}
	if err != nil {
		// Nobody knows how much reached the disk, and a second Sync could wrongly report success.
		l.failed = fmt.Errorf("wal: write failed, restart the server: %w", err)
		return l.failed
	}
	l.size += int64(len(buf))
	return nil
}

// Create makes a new log with these records, which takes the place of the one at path. A crash at any
// point leaves either the old log or the new one, never half of one. The caller closes the old one.
func Create(path string, fsync bool, payloads ...[]byte) (*Log, error) {
	temp := path + ".tmp"
	if err := os.Remove(temp); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	log, _, err := Open(temp, true, nil)
	if err != nil {
		return nil, err
	}
	if err = log.Append(payloads...); err == nil {
		err = Rename(temp, path)
	}
	if err != nil {
		log.Close()
		return nil, err
	}
	log.fsync = fsync
	return log, nil
}

// Rename gives a finished file its real name, and returns when the new name is on the disk.
func Rename(from, to string) error {
	if err := os.Rename(from, to); err != nil {
		return err
	}
	// The name is part of the directory, which needs its own flush.
	dir, err := os.Open(filepath.Dir(to))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// Reset empties the log. Call it only after its records are safe somewhere else.
func (l *Log) Reset() error {
	if l.failed != nil {
		return l.failed
	}
	err := l.file.Truncate(0)
	if err == nil {
		_, err = l.file.Seek(0, io.SeekStart)
	}
	if err == nil {
		err = l.file.Sync()
	}
	if err != nil {
		l.failed = fmt.Errorf("wal: reset failed, restart the server: %w", err)
		return l.failed
	}
	l.size = 0
	return nil
}

// Size is the number of bytes in the log.
func (l *Log) Size() int64 { return l.size }

func (l *Log) Close() error { return l.file.Close() }

// ReadRecord reads one record from r. Unlike Open, it treats any damage as an error.
func ReadRecord(r io.Reader) ([]byte, error) {
	header := make([]byte, headerSize)
	if _, err := io.ReadFull(r, header); err != nil {
		return nil, err
	}
	// LimitReader: a damaged length must not make us reserve gigabytes of memory.
	length := int64(binary.LittleEndian.Uint32(header[0:4]))
	payload, err := io.ReadAll(io.LimitReader(r, length))
	if err != nil {
		return nil, err
	}
	if int64(len(payload)) != length || crc32.ChecksumIEEE(payload) != binary.LittleEndian.Uint32(header[4:8]) {
		return nil, errors.New("wal: damaged record")
	}
	return payload, nil
}
