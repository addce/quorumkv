package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func open(t *testing.T, dir string, options Options) *Store {
	t.Helper()
	s, err := Open(dir, options)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func put(t *testing.T, s *Store, key, value string) {
	t.Helper()
	if err := s.Put(key, value); err != nil {
		t.Fatalf("Put(%q): %v", key, err)
	}
}

func wantValue(t *testing.T, s *Store, key, want string) {
	t.Helper()
	if value, ok := s.Get(key); !ok || value != want {
		t.Fatalf("Get(%q) = %q, %v; want %q, true", key, value, ok, want)
	}
}

func wantMissing(t *testing.T, s *Store, key string) {
	t.Helper()
	if value, ok := s.Get(key); ok {
		t.Fatalf("Get(%q) = %q; want no such key", key, value)
	}
}

func TestPutGetDelete(t *testing.T) {
	s := open(t, t.TempDir(), Options{})
	wantMissing(t, s, "city")
	put(t, s, "city", "Madison")
	wantValue(t, s, "city", "Madison")
	put(t, s, "city", "Seattle")
	wantValue(t, s, "city", "Seattle")
	put(t, s, "empty", "")
	wantValue(t, s, "empty", "")

	for _, want := range []bool{true, false} {
		if existed, err := s.Delete("city"); err != nil || existed != want {
			t.Fatalf("Delete = %v, %v; want %v, nil", existed, err, want)
		}
	}
	wantMissing(t, s, "city")
}

func TestDataSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, Options{})
	put(t, s, "a", "1")
	put(t, s, "b", "2")
	put(t, s, "a", "3")
	s.Delete("b")
	s.Close()

	s = open(t, dir, Options{})
	wantValue(t, s, "a", "3")
	wantMissing(t, s, "b")
}

// The order in commit matters: a change that is not on the disk must not be visible.
// Otherwise a client could read a value that is gone after a crash.
func TestFailedWriteChangesNothing(t *testing.T) {
	s := open(t, t.TempDir(), Options{})
	put(t, s, "a", "old")
	s.log.Close() // from now on, every write to the disk fails
	if err := s.Put("a", "new"); err == nil {
		t.Fatal("Put returned nil, but the log could not be written")
	}
	wantValue(t, s, "a", "old")
}

func TestSnapshotReplacesLog(t *testing.T) {
	dir := t.TempDir()
	small := Options{SnapshotBytes: 2000}
	s := open(t, dir, small)
	for i := range 500 {
		put(t, s, fmt.Sprint("key", i%50), fmt.Sprint(i))
	}
	s.Delete("key0")
	s.Close()
	if info, err := os.Stat(filepath.Join(dir, "log")); err != nil || info.Size() > 3000 {
		t.Fatalf("log size %v, error %v; want a small log after the snapshots", info.Size(), err)
	}
	s = open(t, dir, small)
	wantMissing(t, s, "key0")
	for i := 1; i < 50; i++ {
		wantValue(t, s, fmt.Sprint("key", i), fmt.Sprint(450+i))
	}
}

// A crash can hit after the snapshot got its name but before the log was emptied.
// The old commands in the log must not run a second time.
func TestCrashBetweenSnapshotAndReset(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, Options{})
	put(t, s, "a", "1")
	s.Delete("a")
	put(t, s, "b", "2")
	oldLog, err := os.ReadFile(filepath.Join(dir, "log"))
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	l := open(t, dir, Options{})
	if err := l.saveSnapshot(); err != nil {
		t.Fatal(err)
	}
	l.Close()
	if err := os.WriteFile(filepath.Join(dir, "log"), oldLog, 0o644); err != nil {
		t.Fatal(err)
	}

	s = open(t, dir, Options{})
	wantMissing(t, s, "a")
	wantValue(t, s, "b", "2")
	if s.seq != 3 {
		t.Fatalf("seq = %d; want 3", s.seq)
	}
}

func TestDamagedSnapshotIsAnError(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, Options{SnapshotBytes: 1})
	put(t, s, "a", "1")
	s.Close()
	path := filepath.Join(dir, "snapshot")
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)-1] ^= 1
	os.WriteFile(path, b, 0o644)
	if _, err := Open(dir, Options{}); err == nil {
		t.Fatal("Open accepted a damaged snapshot")
	}
}

func TestManyGoroutines(t *testing.T) {
	dir := t.TempDir()
	s := open(t, dir, Options{SnapshotBytes: 20_000})
	var wg sync.WaitGroup
	for g := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 40 {
				key := fmt.Sprintf("%d-%d", g, i)
				if err := s.Put(key, "x"); err != nil {
					t.Error(err)
				}
				s.Get(key)
				if i%2 == 0 {
					s.Delete(key)
				}
			}
		}()
	}
	wg.Wait()
	s.Close()
	if err := s.Put("late", "x"); !errors.Is(err, ErrClosed) {
		t.Errorf("Put after Close: %v; want ErrClosed", err)
	}
	if s = open(t, dir, Options{}); s.Len() != 50*20 {
		t.Fatalf("%d keys after restart; want %d", s.Len(), 50*20)
	}
}
