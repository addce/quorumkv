package replica

import (
	"encoding/binary"
	"errors"
	"path/filepath"

	"github.com/addce/quorumkv/internal/raft"
	"github.com/addce/quorumkv/internal/wal"
)

// disk keeps the Raft state in a write-ahead log with two kinds of records:
//
//	'S' term votedFor       replaces the state before it
//	'E' index term data     replaces the entry with this index and all entries after it
type disk struct {
	log *wal.Log
}

func openDisk(dir string, fsync bool) (*disk, raft.HardState, []raft.Entry, error) {
	var state raft.HardState
	var entries []raft.Entry
	bad := errors.New("replica: unreadable record in the log")
	log, _, err := wal.Open(filepath.Join(dir, "raft-log"), fsync, func(b []byte) error {
		if len(b) < 17 {
			return bad
		}
		first, second := binary.LittleEndian.Uint64(b[1:]), binary.LittleEndian.Uint64(b[9:])
		switch b[0] {
		case 'S':
			state = raft.HardState{Term: first, VotedFor: int(second)}
		case 'E':
			if first < 1 || first > uint64(len(entries))+1 {
				return bad
			}
			entries = append(entries[:first-1], raft.Entry{Index: first, Term: second, Data: b[17:]})
		default:
			return bad
		}
		return nil
	})
	return &disk{log}, state, entries, err
}

// save writes the states and the entries of all writes, in order, with one disk flush.
func (d *disk) save(writes []raft.Ready) error {
	var records [][]byte
	for _, r := range writes {
		if r.Save {
			records = append(records, record('S', r.State.Term, uint64(r.State.VotedFor), nil))
		}
		for _, e := range r.Entries {
			records = append(records, record('E', e.Index, e.Term, e.Data))
		}
	}
	if len(records) == 0 {
		return nil
	}
	return d.log.Append(records...)
}

func record(kind byte, first, second uint64, data []byte) []byte {
	b := make([]byte, 0, 17+len(data))
	b = append(b, kind)
	b = binary.LittleEndian.AppendUint64(b, first)
	b = binary.LittleEndian.AppendUint64(b, second)
	return append(b, data...)
}
