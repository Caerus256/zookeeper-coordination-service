package testutil

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// fakeTB records failures instead of stopping the test, so the helpers'
// failure paths can be checked. Methods not overridden here are never called.
type fakeTB struct {
	testing.TB
	failed bool
	msg    string
}

func (f *fakeTB) Helper() {}

func (f *fakeTB) Fatalf(format string, args ...any) {
	f.failed = true
	f.msg = fmt.Sprintf(format, args...)
}

func TestEqPassesOnDeepEqualValues(t *testing.T) {
	f := &fakeTB{}
	Eq(f, []byte("ab"), []byte("ab"))
	if f.failed {
		t.Fatalf("Eq failed on equal slices: %s", f.msg)
	}
}

func TestEqFailsAndShowsGotAndWant(t *testing.T) {
	f := &fakeTB{}
	Eq(f, 1, 2)
	if !f.failed {
		t.Fatal("Eq(1, 2) did not fail")
	}
	if !strings.Contains(f.msg, "got 1") || !strings.Contains(f.msg, "want 2") {
		t.Fatalf("failure message lacks got/want: %q", f.msg)
	}
}

func TestNoErr(t *testing.T) {
	f := &fakeTB{}
	NoErr(f, nil)
	if f.failed {
		t.Fatalf("NoErr(nil) failed: %s", f.msg)
	}
	NoErr(f, errors.New("boom"))
	if !f.failed || !strings.Contains(f.msg, "boom") {
		t.Fatalf("NoErr(boom) = failed %v, msg %q", f.failed, f.msg)
	}
}

func TestEventuallyReturnsOnceConditionHolds(t *testing.T) {
	f := &fakeTB{}
	calls := 0
	Eventually(f, time.Second, func() bool { calls++; return calls == 3 }, "third call")
	if f.failed {
		t.Fatalf("Eventually failed: %s", f.msg)
	}
	if calls != 3 {
		t.Fatalf("condition called %d times, want 3", calls)
	}
}

func TestEventuallyFailsAfterTimeout(t *testing.T) {
	f := &fakeTB{}
	start := time.Now()
	Eventually(f, 50*time.Millisecond, func() bool { return false }, "never true")
	if !f.failed || !strings.Contains(f.msg, "never true") {
		t.Fatalf("Eventually = failed %v, msg %q", f.failed, f.msg)
	}
	if waited := time.Since(start); waited < 50*time.Millisecond {
		t.Fatalf("gave up after %v, before the 50ms timeout", waited)
	}
}
