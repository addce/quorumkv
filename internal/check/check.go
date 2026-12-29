// Package check decides whether a store behaved correctly while many clients used it at once.
//
// The rule is called linearizability: there must be one order of all operations that explains
// every answer, and an operation that ended before another one started must come first in it.
// To the clients, the store looks like a single map on a single machine that never fails.
//
// Finding such an order is the job of Porcupine (https://github.com/anishathalye/porcupine).
// This package tells it how a key-value store is supposed to behave.
package check

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

type Kind string

const (
	Get    Kind = "get"
	Put    Kind = "put"
	Delete Kind = "delete"
)

// Input is what a client asked for. Clients never put an empty value,
// so that "" can stand for "the key does not exist".
type Input struct {
	Kind  Kind
	Key   string
	Value string // for Put
}

// Output is what the client got back.
type Output struct {
	Value   string // for Get
	Existed bool   // for Delete
	// Unknown means that the client got no clear answer. The change may have happened or not,
	// and it may even happen later.
	Unknown bool
}

// step runs one operation on a single key that has the given value. It returns whether the
// client's answer was right, and the value of the key afterwards.
func step(value string, in Input, out Output) (right bool, after string) {
	switch in.Kind {
	case Get:
		return out.Value == value, value
	case Put:
		return true, in.Value
	case Delete:
		return out.Unknown || out.Existed == (value != ""), ""
	}
	panic("unknown kind " + in.Kind)
}

// Model describes the store for Porcupine. Keys do not affect each other, so each key is checked
// on its own, which is much faster.
var Model = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			key := op.Input.(Input).Key
			byKey[key] = append(byKey[key], op)
		}
		var parts [][]porcupine.Operation
		for _, part := range byKey {
			parts = append(parts, part)
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, in, out any) (bool, any) {
		return step(state.(string), in.(Input), out.(Output))
	},
	DescribeOperation: func(input, output any) string {
		in, out := input.(Input), output.(Output)
		answer := "ok"
		switch {
		case out.Unknown:
			answer = "?"
		case in.Kind == Get:
			answer = fmt.Sprintf("%q", out.Value)
		case in.Kind == Delete:
			answer = fmt.Sprint(out.Existed)
		}
		if in.Kind == Put {
			return fmt.Sprintf("put %q -> %s", in.Value, answer)
		}
		return fmt.Sprintf("%s -> %s", in.Kind, answer)
	},
}
