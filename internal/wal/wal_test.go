package wal

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

func open(t *testing.T, path string) (*Log, []string, int64) {
	t.Helper()
	var got []string
	log, dropped, err := Open(path, true, func(p []byte) error {
		got = append(got, string(p))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return log, got, dropped
}

func TestRecordsSurviveReopen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	log, _, _ := open(t, path)
	for _, batch := range [][]string{{"a"}, {"bb", "ccc"}} {
		var payloads [][]byte
		for _, s := range batch {
			payloads = append(payloads, []byte(s))
		}
		if err := log.Append(payloads...); err != nil {
			t.Fatal(err)
		}
	}
	log.Close()
	if _, got, dropped := open(t, path); !slices.Equal(got, []string{"a", "bb", "ccc"}) || dropped != 0 {
		t.Fatalf("got %q, dropped %d bytes", got, dropped)
	}
}

// A crash can stop a write after any byte. Whatever the length of the file,
// Open must return the complete records before the cut, and new records must work.
func TestFileCutAtEveryByte(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "log")
	log, _, _ := open(t, path)
	words := []string{"first", "second", "third"}
	ends := []int64{0}
	for _, w := range words {
		if err := log.Append([]byte(w)); err != nil {
			t.Fatal(err)
		}
		ends = append(ends, log.Size())
	}
	log.Close()
	whole, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	for cut := range len(whole) + 1 {
		complete := 0
		for complete < len(words) && ends[complete+1] <= int64(cut) {
			complete++
		}
		path := filepath.Join(dir, fmt.Sprint("cut", cut))
		if err := os.WriteFile(path, whole[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		log, got, dropped := open(t, path)
		damaged := bytes.TrimRight(whole[ends[complete]:cut], "\x00") // zeros at the end count as reserved space
		if !slices.Equal(got, words[:complete]) || dropped != int64(len(damaged)) {
			t.Fatalf("cut at %d: got %q, dropped %d", cut, got, dropped)
		}
		if err := log.Append([]byte("new")); err != nil {
			t.Fatal(err)
		}
		log.Close()
		if _, got, _ := open(t, path); !slices.Equal(got, append(slices.Clone(words[:complete]), "new")) {
			t.Fatalf("cut at %d, after a new record: got %q", cut, got)
		}
	}
}

func TestDamagedAndZeroEndings(t *testing.T) {
	good := AppendRecord(nil, []byte("good"))
	bad := AppendRecord(nil, []byte("bad"))
	bad[len(bad)-1] ^= 1 // one flipped bit
	for name, ending := range map[string][]byte{"flipped bit": bad, "zeros": nil} {
		path := filepath.Join(t.TempDir(), "log")
		if err := os.WriteFile(path, slices.Concat(good, ending, make([]byte, 64)), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, got, dropped := open(t, path); !slices.Equal(got, []string{"good"}) || dropped != int64(len(ending)) {
			t.Errorf("%s: got %q, dropped %d", name, got, dropped)
		}
	}
}

func TestOnlyOneServerPerFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "log")
	log, _, _ := open(t, path)
	defer log.Close()
	if _, _, err := Open(path, true, nil); err == nil || !strings.Contains(err.Error(), "in use") {
		t.Fatalf("second Open: %v", err)
	}
}

// While the log is open, its file has space for more records. After kill -9 that space is still
// there, and Open must find the end of the records in front of it.
func TestReservedSpace(t *testing.T) {
	dir := t.TempDir()
	path, crashed := filepath.Join(dir, "log"), filepath.Join(dir, "crashed")
	log, _, _ := open(t, path)
	if err := log.Append([]byte("one"), []byte("two")); err != nil {
		t.Fatal(err)
	}
	file, err := os.ReadFile(path) // what a crash would leave
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "linux" && int64(len(file)) < log.Size()+reserveBytes {
		t.Errorf("the file has %d bytes; want at least %d more than the %d of its records", len(file), reserveBytes, log.Size())
	}
	if err := os.WriteFile(crashed, file, 0o644); err != nil {
		t.Fatal(err)
	}
	again, got, dropped := open(t, crashed)
	if !slices.Equal(got, []string{"one", "two"}) || dropped != 0 {
		t.Fatalf("after a crash: got %q, dropped %d", got, dropped)
	}
	big := strings.Repeat("x", reserveBytes) // needs more space than there is
	for _, text := range []string{"three", big, "four"} {
		if err := again.Append([]byte(text)); err != nil {
			t.Fatal(err)
		}
	}
	size := again.Size()
	again.Close()
	if info, err := os.Stat(crashed); err != nil || info.Size() != size {
		t.Errorf("after Close the file has %d bytes; want %d, only the records", info.Size(), size)
	}
	if _, got, _ := open(t, crashed); !slices.Equal(got, []string{"one", "two", "three", big, "four"}) {
		t.Errorf("after a normal end: got %d records; want 5", len(got))
	}
}
