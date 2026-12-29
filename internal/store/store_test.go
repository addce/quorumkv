package store

import (
	"fmt"
	"sync"
	"testing"
)

func TestGetMissingKey(t *testing.T) {
	if value, ok := New().Get("nobody"); ok || value != "" {
		t.Fatalf(`Get("nobody") = %q, %v; want "", false`, value, ok)
	}
}

func TestPutThenGet(t *testing.T) {
	s := New()
	s.Put("city", "Madison")
	if value, ok := s.Get("city"); !ok || value != "Madison" {
		t.Fatalf(`after Put("city", "Madison"), Get("city") = %q, %v; want "Madison", true`, value, ok)
	}
}

func TestPutReplacesOldValue(t *testing.T) {
	s := New()
	s.Put("city", "Madison")
	s.Put("city", "Seattle")
	if value, _ := s.Get("city"); value != "Seattle" {
		t.Fatalf(`after a second Put, Get("city") = %q; want "Seattle"`, value)
	}
}

// An empty value is not the same as a missing key.
func TestEmptyValueExists(t *testing.T) {
	s := New()
	s.Put("empty", "")
	if _, ok := s.Get("empty"); !ok {
		t.Fatal(`Get("empty") says the key does not exist, but it was stored with an empty value`)
	}
}

func TestDelete(t *testing.T) {
	s := New()
	s.Put("city", "Madison")
	if !s.Delete("city") {
		t.Fatal("Delete of an existing key returned false; want true")
	}
	if _, ok := s.Get("city"); ok {
		t.Fatal("the key is still there after Delete")
	}
	if s.Delete("city") {
		t.Fatal("Delete of a missing key returned true; want false")
	}
}

// 50 goroutines use the store at once. Without locks, Go stops the program with
// "concurrent map writes", and "go test -race" shows which two lines collide.
func TestManyGoroutines(t *testing.T) {
	s := New()
	var wg sync.WaitGroup
	for g := 0; g < 50; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				key := fmt.Sprintf("%d-%d", g, i)
				s.Put(key, "x")
				s.Get(key)
				if i%2 == 0 {
					s.Delete(key)
				}
			}
		}()
	}
	wg.Wait()
	if s.Len() != 50*100 {
		t.Fatalf("%d keys left; want %d", s.Len(), 50*100)
	}
}
