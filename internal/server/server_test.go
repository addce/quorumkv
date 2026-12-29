package server

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/addce/quorumkv/internal/store"
)

func newServer(t *testing.T) http.Handler {
	t.Helper()
	s, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return New(s)
}

// brokenDisk is a store whose writes fail.
type brokenDisk struct{}

func (brokenDisk) Get(string) (string, bool)   { return "", false }
func (brokenDisk) Put(string, string) error    { return errors.New("disk full") }
func (brokenDisk) Delete(string) (bool, error) { return false, errors.New("disk full") }

func TestFailedWriteIsNotReportedAsSuccess(t *testing.T) {
	for _, method := range []string{"PUT", "DELETE"} {
		if w := call(New(brokenDisk{}), method, "/kv/city", "x"); w.Code != 500 {
			t.Errorf("%s: got %d; want 500", method, w.Code)
		}
	}
}

func call(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}

func TestPutGetDeleteOverHTTP(t *testing.T) {
	h := newServer(t)
	steps := []struct {
		method, body string
		status       int
		response     string
	}{
		{"GET", "", 404, "key not found\n"},
		{"PUT", "Madison", 204, ""},
		{"GET", "", 200, "Madison"},
		{"PUT", "Seattle", 204, ""},
		{"GET", "", 200, "Seattle"},
		{"DELETE", "", 204, ""},
		{"DELETE", "", 404, "key not found\n"},
		{"GET", "", 404, "key not found\n"},
	}
	for i, s := range steps {
		w := call(h, s.method, "/kv/city", s.body)
		if w.Code != s.status || w.Body.String() != s.response {
			t.Fatalf("step %d, %s: got %d %q; want %d %q", i+1, s.method, w.Code, w.Body, s.status, s.response)
		}
	}
}

func TestValueTooLarge(t *testing.T) {
	if w := call(newServer(t), "PUT", "/kv/big", strings.Repeat("x", maxValueBytes+1)); w.Code != 413 {
		t.Fatalf("got %d; want 413", w.Code)
	}
}

func TestUnknownMethod(t *testing.T) {
	if w := call(newServer(t), "POST", "/kv/city", "x"); w.Code != 405 {
		t.Fatalf("got %d; want 405", w.Code)
	}
}
