package store

import (
	"encoding/binary"
	"errors"
)

type Op byte

const (
	OpPut    Op = 1
	OpDelete Op = 2
)

// Command is one change to the data. The log is a list of commands: running them again, in the
// same order, on an empty store always gives the same data.
type Command struct {
	Seq   uint64 // 1, 2, 3, ... in log order
	Op    Op
	Key   string
	Value string
}

// Encode turns the command into bytes for the log.
func (c Command) Encode() []byte {
	buf := make([]byte, 0, 8+1+binary.MaxVarintLen64+len(c.Key)+len(c.Value))
	buf = binary.LittleEndian.AppendUint64(buf, c.Seq)
	buf = append(buf, byte(c.Op))
	buf = binary.AppendUvarint(buf, uint64(len(c.Key)))
	buf = append(buf, c.Key...)
	return append(buf, c.Value...)
}

// DecodeCommand is the opposite of Encode.
func DecodeCommand(b []byte) (Command, error) {
	bad := errors.New("store: unreadable command")
	if len(b) < 9 {
		return Command{}, bad
	}
	c := Command{Seq: binary.LittleEndian.Uint64(b), Op: Op(b[8])}
	b = b[9:]
	keyLen, n := binary.Uvarint(b)
	if n <= 0 || keyLen > uint64(len(b)-n) || (c.Op != OpPut && c.Op != OpDelete) {
		return Command{}, bad
	}
	b = b[n:]
	c.Key, c.Value = string(b[:keyLen]), string(b[keyLen:])
	return c, nil
}
