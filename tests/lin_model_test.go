//go:build linearizability

package tests

import (
	"fmt"
	"math"
	"testing"

	"github.com/anishathalye/porcupine"
)

// The register is the node /reg: its data and its version.
type regState struct {
	value   string
	version int32
}

type opKind int

const (
	opSet opKind = iota
	opCAS
	opGet // Sync, then Get
)

type regInput struct {
	kind    opKind
	value   string // for Set and CAS
	version int32  // for CAS: the version we expect
}

type regOutput struct {
	unknown bool   // the call failed in a way that hides whether it happened
	ok      bool   // CAS: true if it was applied, false for ErrBadVersion
	value   string // Get
	version int32  // the version the server returned
}

// forever is the return time of an op whose outcome we don't know. The
// checker may then place it anywhere after its call, including after
// everything else, which is the same as "maybe it never happened".
const forever = math.MaxInt64

var regModel = porcupine.Model{
	Init: func() interface{} { return regState{} },
	Step: func(st, in, out interface{}) (bool, interface{}) {
		s, i, o := st.(regState), in.(regInput), out.(regOutput)
		switch i.kind {
		case opSet:
			next := regState{i.value, s.version + 1}
			return o.unknown || o.version == next.version, next
		case opCAS:
			if s.version != i.version {
				return o.unknown || !o.ok, s
			}
			next := regState{i.value, s.version + 1}
			return o.unknown || (o.ok && o.version == next.version), next
		case opGet:
			return o.value == s.value && o.version == s.version, s
		}
		return false, s
	},
	DescribeOperation: func(in, out interface{}) string {
		i, o := in.(regInput), out.(regOutput)
		switch i.kind {
		case opSet:
			return fmt.Sprintf("set(%q) -> v%d unknown=%v", i.value, o.version, o.unknown)
		case opCAS:
			return fmt.Sprintf("cas(v%d, %q) -> ok=%v v%d unknown=%v", i.version, i.value, o.ok, o.version, o.unknown)
		}
		return fmt.Sprintf("get() -> %q v%d", o.value, o.version)
	},
}

func checkHistory(t *testing.T, h []porcupine.Operation) bool {
	t.Helper()
	return porcupine.CheckOperations(regModel, h)
}

func TestModelAcceptsLegalHistory(t *testing.T) {
	h := []porcupine.Operation{
		{ClientId: 0, Input: regInput{kind: opSet, value: "a"}, Call: 0, Output: regOutput{version: 1}, Return: 10},
		{ClientId: 1, Input: regInput{kind: opGet}, Call: 5, Output: regOutput{value: "", version: 0}, Return: 8}, // concurrent: may see the old value
		{ClientId: 1, Input: regInput{kind: opCAS, value: "b", version: 1}, Call: 20, Output: regOutput{ok: true, version: 2}, Return: 30},
		{ClientId: 0, Input: regInput{kind: opSet, value: "lost?"}, Call: 31, Output: regOutput{unknown: true}, Return: forever},
		{ClientId: 1, Input: regInput{kind: opGet}, Call: 40, Output: regOutput{value: "b", version: 2}, Return: 50},
	}
	if !checkHistory(t, h) {
		t.Fatal("the model rejected a legal history")
	}
}

func TestModelRejectsStaleRead(t *testing.T) {
	h := []porcupine.Operation{
		{ClientId: 0, Input: regInput{kind: opSet, value: "a"}, Call: 0, Output: regOutput{version: 1}, Return: 10},
		// starts after the set finished, so it must see it
		{ClientId: 1, Input: regInput{kind: opGet}, Call: 20, Output: regOutput{value: "", version: 0}, Return: 30},
	}
	if checkHistory(t, h) {
		t.Fatal("the model accepted a read that missed a finished write")
	}
}

func TestModelRejectsDoubleApply(t *testing.T) {
	// One set, but the version went up by two: it was applied twice.
	h := []porcupine.Operation{
		{ClientId: 0, Input: regInput{kind: opSet, value: "a"}, Call: 0, Output: regOutput{version: 1}, Return: 10},
		{ClientId: 1, Input: regInput{kind: opGet}, Call: 20, Output: regOutput{value: "a", version: 2}, Return: 30},
	}
	if checkHistory(t, h) {
		t.Fatal("the model accepted a write that was applied twice")
	}
}
