package server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/addce/quorumkv/internal/replica"
	"github.com/addce/quorumkv/internal/store"
)

func newServer(t *testing.T) http.Handler {
	t.Helper()
	s, err := store.Open(t.TempDir(), store.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return New(Single{s})
}

// broken is a store where everything fails with the same error.
type broken struct{ err error }

func (b broken) Get(context.Context, string) (string, bool, error) { return "", false, b.err }
func (b broken) Put(context.Context, string, string) error         { return b.err }
func (b broken) Delete(context.Context, string) (bool, error)      { return false, b.err }

func TestErrors(t *testing.T) {
	for _, test := range []struct {
		err    error
		status int
	}{
		{errors.New("disk full"), 500},
		{replica.ErrNoLeader, 503},
		{replica.ErrUnknown, 504},
		{replica.NotLeader{Addr: "other:1"}, 307},
	} {
		for _, method := range []string{"GET", "PUT", "DELETE"} {
			w := call(New(broken{test.err}), method, "/kv/a%2Fb", "x")
			if w.Code != test.status {
				t.Errorf("%s with %v: got %d; want %d", method, test.err, w.Code, test.status)
			}
			if location := w.Header().Get("Location"); test.status == 307 && location != "http://other:1/kv/a%2Fb" {
				t.Errorf("%s: redirect to %q", method, location)
			}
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
