package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/addce/quorumkv/internal/wal"
)

// A snapshot is a file with all keys and values. It uses the record format of the log:
// first the last sequence number and the number of keys, then one OpPut command per key.

func (s *Store) snapshotPath() string { return filepath.Join(s.dir, "snapshot") }

// saveSnapshot writes all data to a file and empties the log, so that a restart stays fast.
// A crash at any point leaves either the old snapshot or the new one, never half of one:
// the file gets its real name only when it is complete and on the disk.
func (s *Store) saveSnapshot() error {
	temp := s.snapshotPath() + ".tmp"
	if err := s.writeSnapshot(temp); err != nil {
		os.Remove(temp)
		return err
	}
	if err := os.Rename(temp, s.snapshotPath()); err != nil {
		return err
	}
	// The new name is part of the directory, which needs its own flush.
	dir, err := os.Open(s.dir)
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	return s.log.Reset()
}

func (s *Store) writeSnapshot(path string) error {
	file, err := os.Create(path)
	if err != nil {
		return err
	}
	defer file.Close()
	w := bufio.NewWriterSize(file, 1<<20)

	// Only the run goroutine changes the data, and it is busy here. So this needs no lock,
	// and readers continue. Writers wait until the snapshot is done.
	header := binary.LittleEndian.AppendUint64(nil, s.seq)
	header = binary.LittleEndian.AppendUint64(header, uint64(len(s.data)))
	w.Write(wal.AppendRecord(nil, header))
	var buf []byte
	for key, value := range s.data {
		buf = wal.AppendRecord(buf[:0], Command{Op: OpPut, Key: key, Value: value}.Encode())
		w.Write(buf) // Flush reports any error of the earlier writes
	}
	if err := w.Flush(); err != nil {
		return err
	}
	return file.Sync()
}

func (s *Store) loadSnapshot() error {
	file, err := os.Open(s.snapshotPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	defer file.Close()
	r := bufio.NewReaderSize(file, 1<<20)

	header, err := wal.ReadRecord(r)
	if err != nil || len(header) != 16 {
		return fmt.Errorf("store: the snapshot is damaged: %v", err)
	}
	s.seq = binary.LittleEndian.Uint64(header)
	keys := binary.LittleEndian.Uint64(header[8:])
	for i := uint64(0); i < keys; i++ {
		payload, err := wal.ReadRecord(r)
		if err != nil {
			return fmt.Errorf("store: the snapshot is damaged at key %d of %d: %w", i+1, keys, err)
		}
		c, err := DecodeCommand(payload)
		if err != nil {
			return err
		}
		s.apply(c)
	}
	if _, err := r.ReadByte(); err != io.EOF {
		return errors.New("store: the snapshot has extra data at the end")
	}
	return nil
}
