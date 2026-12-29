package replica

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/addce/quorumkv/internal/raft"
	"github.com/addce/quorumkv/internal/wal"
)

// disk keeps the Raft state in two kinds of files.
//
// raft-log is a write-ahead log with three kinds of records:
//
//	'B' index term          the first record: the log starts after this entry
//	'S' term votedFor       replaces the state before it
//	'E' index term data     replaces the entry with this index and all entries after it
//
// snapshot-N has all data after entry N, in two records: index term, and data.
type disk struct {
	dir   string
	fsync bool
	log   *wal.Log
}

func openDisk(dir string, fsync bool) (*disk, raft.Disk, error) {
	d := &disk{dir: dir, fsync: fsync}
	unfinished, _ := filepath.Glob(d.path("snapshot-*.tmp"))
	for _, file := range unfinished {
		os.Remove(file)
	}
	var found raft.Disk
	bad := errors.New("replica: unreadable record in the log")
	var err error
	d.log, _, err = wal.Open(d.path("raft-log"), fsync, func(b []byte) error {
		if len(b) < 17 {
			return bad
		}
		first, second := binary.LittleEndian.Uint64(b[1:]), binary.LittleEndian.Uint64(b[9:])
		switch b[0] {
		case 'B':
			found.Start = raft.Entry{Index: first, Term: second}
		case 'S':
			found.State = raft.HardState{Term: first, VotedFor: int(second)}
		case 'E':
			before := first - found.Start.Index - 1
			if first <= found.Start.Index || before > uint64(len(found.Entries)) {
				return bad
			}
			found.Entries = append(found.Entries[:before], raft.Entry{Index: first, Term: second, Data: b[17:]})
		default:
			return bad
		}
		return nil
	})
	if err != nil {
		return nil, found, err
	}
	if found.Snapshot, err = d.loadSnapshot(); err == nil && found.Snapshot.Index < found.Start.Index {
		err = fmt.Errorf("replica: the log starts after entry %d, but the snapshot for it is missing", found.Start.Index)
	}
	if err != nil {
		d.log.Close()
		return nil, found, err
	}
	return d, found, nil
}

func (d *disk) path(name string) string { return filepath.Join(d.dir, name) }

// save does all writes in order, with as few disk flushes as possible.
func (d *disk) save(writes []raft.Ready) error {
	var records [][]byte
	rewrite := false
	keep := uint64(0) // the oldest snapshot that is still needed
	for _, r := range writes {
		if r.Snapshot != nil {
			if err := d.saveSnapshot(*r.Snapshot); err != nil {
				return err
			}
		}
		if r.Rewrite {
			// The new file has everything, so what came before does not matter any more.
			rewrite, keep = true, r.Start.Index
			records = [][]byte{record('B', r.Start.Index, r.Start.Term, nil)}
		}
		if r.Save || r.Rewrite {
			records = append(records, record('S', r.State.Term, uint64(r.State.VotedFor), nil))
		}
		for _, e := range r.Entries {
			records = append(records, record('E', e.Index, e.Term, e.Data))
		}
	}
	if rewrite {
		return d.replaceLog(keep, records)
	}
	if len(records) == 0 {
		return nil
	}
	return d.log.Append(records...)
}

// replaceLog starts a new log file, and then deletes the snapshots that only the old one needed.
func (d *disk) replaceLog(keep uint64, records [][]byte) error {
	log, err := wal.Create(d.path("raft-log"), d.fsync, records...)
	if err != nil {
		return err
	}
	d.log.Close()
	d.log = log
	for _, index := range d.snapshots() {
		if index < keep {
			os.Remove(d.path(snapshotName(index)))
		}
	}
	return nil
}

func snapshotName(index uint64) string { return fmt.Sprintf("snapshot-%d", index) }

// snapshots returns the indexes of all complete snapshots.
func (d *disk) snapshots() []uint64 {
	files, _ := filepath.Glob(d.path("snapshot-*"))
	var indexes []uint64
	for _, file := range files {
		var index uint64
		if fmt.Sscanf(filepath.Base(file), "snapshot-%d", &index); filepath.Base(file) == snapshotName(index) {
			indexes = append(indexes, index)
		}
	}
	return indexes
}

// saveSnapshot can run at the same time as save, because each snapshot has its own file.
func (d *disk) saveSnapshot(s raft.Snapshot) error {
	header := binary.LittleEndian.AppendUint64(nil, s.Index)
	header = binary.LittleEndian.AppendUint64(header, s.Term)
	file, err := wal.Create(d.path(snapshotName(s.Index)), true, header, s.Data)
	if err != nil {
		return err
	}
	return file.Close()
}

// loadSnapshot reads the newest snapshot. There can be a second one after a crash.
func (d *disk) loadSnapshot() (raft.Snapshot, error) {
	var s raft.Snapshot
	for _, index := range d.snapshots() {
		s.Index = max(s.Index, index)
	}
	if s.Index == 0 {
		return s, nil
	}
	file, err := os.Open(d.path(snapshotName(s.Index)))
	if err != nil {
		return s, err
	}
	defer file.Close()
	header, err := wal.ReadRecord(file)
	if err == nil {
		s.Data, err = wal.ReadRecord(file)
	}
	if err != nil || len(header) != 16 || binary.LittleEndian.Uint64(header) != s.Index {
		return s, fmt.Errorf("replica: %s is damaged: %v", file.Name(), err)
	}
	s.Term = binary.LittleEndian.Uint64(header[8:])
	return s, nil
}

// entryBytes is the size of an entry in the log file without its Data.
const entryBytes = 8 + 17

func record(kind byte, first, second uint64, data []byte) []byte {
	b := make([]byte, 0, 17+len(data))
	b = append(b, kind)
	b = binary.LittleEndian.AppendUint64(b, first)
	b = binary.LittleEndian.AppendUint64(b, second)
	return append(b, data...)
}

// encodeData and decodeData turn all keys and values into the Data of a snapshot and back.
func encodeData(data map[string]string) []byte {
	var b bytes.Buffer
	if err := gob.NewEncoder(&b).Encode(data); err != nil {
		panic(err) // the type is fixed, so this is a bug
	}
	return b.Bytes()
}

func decodeData(b []byte) (map[string]string, error) {
	data := map[string]string{}
	if len(b) == 0 {
		return data, nil // no snapshot yet
	}
	err := gob.NewDecoder(bytes.NewReader(b)).Decode(&data)
	return data, err
}
