package server

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/addce/quorumkv/internal/store"
)

func call(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}

func TestPutGetDeleteOverHTTP(t *testing.T) {
	h := New(store.New())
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
	if w := call(New(store.New()), "PUT", "/kv/big", strings.Repeat("x", maxValueBytes+1)); w.Code != 413 {
		t.Fatalf("got %d; want 413", w.Code)
	}
}

func TestUnknownMethod(t *testing.T) {
	if w := call(New(store.New()), "POST", "/kv/city", "x"); w.Code != 405 {
		t.Fatalf("got %d; want 405", w.Code)
	}
}
