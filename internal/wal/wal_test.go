package wal

import (
	"fmt"
	"os"
	"path/filepath"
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
		if !slices.Equal(got, words[:complete]) || dropped != int64(cut)-ends[complete] {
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
	for name, ending := range map[string][]byte{"flipped bit": bad, "zeros": make([]byte, 64)} {
		path := filepath.Join(t.TempDir(), "log")
		if err := os.WriteFile(path, append(slices.Clone(good), ending...), 0o644); err != nil {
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
