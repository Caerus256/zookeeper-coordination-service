// Package testutil holds the small assertion helpers every test in this repo uses.
package testutil

import (
	"reflect"
	"testing"
	"time"
)

// Eq fails the test unless got and want are deeply equal.
func Eq[T any](t testing.TB, got, want T) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

// NoErr fails the test if err is not nil.
func NoErr(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// Eventually polls cond every 10ms until it returns true, and fails the test
// with msg if that has not happened within timeout.
func Eventually(t testing.TB, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if cond() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("eventually: %s (not true after %v)", msg, timeout)
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}
