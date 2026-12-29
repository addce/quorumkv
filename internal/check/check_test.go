package check

import (
	"math"
	"testing"

	"github.com/anishathalye/porcupine"
)

func TestStep(t *testing.T) {
	for _, test := range []struct {
		name, value string
		in          Input
		out         Output
		right       bool
		after       string
	}{
		{"get returns the value", "a", Input{Kind: Get}, Output{Value: "a"}, true, "a"},
		{"get returns an old value", "b", Input{Kind: Get}, Output{Value: "a"}, false, "b"},
		{"get finds nothing", "", Input{Kind: Get}, Output{}, true, ""},
		{"get misses the value", "a", Input{Kind: Get}, Output{}, false, "a"},
		{"put replaces the value", "a", Input{Kind: Put, Value: "b"}, Output{}, true, "b"},
		{"delete removes the value", "a", Input{Kind: Delete}, Output{Existed: true}, true, ""},
		{"delete finds nothing", "", Input{Kind: Delete}, Output{Existed: false}, true, ""},
		{"delete says that nothing was there", "a", Input{Kind: Delete}, Output{Existed: false}, false, ""},
		{"delete without an answer", "a", Input{Kind: Delete}, Output{Unknown: true}, true, ""},
	} {
		right, after := step(test.value, test.in, test.out)
		if right != test.right || (right && after != test.after) {
			t.Errorf("%s: step(%q) = %v, %q; want %v, %q", test.name, test.value, right, after, test.right, test.after)
		}
	}
}

const never = math.MaxInt64

func op(call, end int64, in Input, out Output) porcupine.Operation {
	in.Key = "k"
	return porcupine.Operation{Input: in, Call: call, Output: out, Return: end}
}

func TestHistories(t *testing.T) {
	putA, putB, get := Input{Kind: Put, Value: "a"}, Input{Kind: Put, Value: "b"}, Input{Kind: Get}
	a, b, none := Output{Value: "a"}, Output{Value: "b"}, Output{}
	for _, test := range []struct {
		name    string
		history []porcupine.Operation
		want    bool
	}{
		{"one after the other", []porcupine.Operation{op(0, 1, putA, none), op(2, 3, putB, none), op(4, 5, get, b)}, true},
		{"old value after a newer one was confirmed", []porcupine.Operation{op(0, 1, putA, none), op(2, 3, putB, none), op(4, 5, get, a)}, false},
		{"read during a write may see either value", []porcupine.Operation{op(0, 1, putA, none), op(2, 9, putB, none), op(3, 4, get, a), op(5, 6, get, b)}, true},
		{"but it must not go back", []porcupine.Operation{op(0, 1, putA, none), op(2, 9, putB, none), op(3, 4, get, b), op(5, 6, get, a)}, false},
		{"write without an answer did not happen", []porcupine.Operation{op(0, 1, putA, none), op(2, never, putB, Output{Unknown: true}), op(3, 4, get, a)}, true},
		{"write without an answer happens late", []porcupine.Operation{op(0, 1, putA, none), op(2, never, putB, Output{Unknown: true}), op(3, 4, get, a), op(7, 8, get, b)}, true},
		{"confirmed write is lost", []porcupine.Operation{op(0, 1, putA, none), op(2, 3, get, none)}, false},
	} {
		if got := porcupine.CheckOperations(Model, test.history); got != test.want {
			t.Errorf("%s: %v; want %v", test.name, got, test.want)
		}
	}
}
