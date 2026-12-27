package leasequeue

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func appendRaw(t *testing.T, path, text string) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.WriteString(text); err != nil {
		t.Fatal(err)
	}
}

// A ledger line that is not valid JSON must be skipped, not stop recovery.
func TestReplay_SkipsMalformedLines(t *testing.T) {
	clock := newClock()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")
	r := reopen(t, path, clock)
	mustReserve(t, r, "t1", "agent-a")
	appendRaw(t, path, "{not json\n")
	appendRaw(t, path, "\n")
	b := mustReserve(t, r, "t2", "agent-b")
	// A line cut short by a crash has no closing brace and no newline.
	appendRaw(t, path, `{"tranche_id":"t3","agent_id":"x"`)

	type result struct {
		reg       *Registry
		recovered int
		err       error
	}
	done := make(chan result, 1)
	go func() {
		reg, n, err := NewRegistry(path, WithClock(clock.Now))
		done <- result{reg, n, err}
	}()
	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("NewRegistry: %v", res.err)
		}
		if res.recovered != 2 {
			t.Fatalf("recovered = %d, want 2", res.recovered)
		}
		if !res.reg.IsActive("t1") || !res.reg.IsActive("t2") {
			t.Fatalf("t1 and t2 must survive the bad lines")
		}
		if res.reg.IsActive("t3") {
			t.Fatalf("the cut-short t3 line must not become a reservation")
		}
		if next := mustReserve(t, res.reg, "t4", "agent-c"); next.Fence <= b.Fence {
			t.Fatalf("fence after recovery = %d, want more than %d", next.Fence, b.Fence)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("NewRegistry did not return: replay is stuck on a malformed line")
	}
}
