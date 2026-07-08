package jsonl

import (
	"bufio"
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

type coalRec struct {
	N int `json:"n"`
}

func readAllLines(t *testing.T, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer f.Close()
	var out []map[string]any
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		var m map[string]any
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			t.Fatalf("line not valid JSON %q: %v", sc.Text(), err)
		}
		out = append(out, m)
	}
	return out
}

func TestCoalescer_FlushesAllRecords(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "j.jsonl")
	c := NewCoalescer(path, CoalescerConfig{MaxBatch: 8, FlushEvery: 20 * time.Millisecond})

	const total = 200
	for i := 0; i < total; i++ {
		if err := c.Append(coalRec{N: i}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}
	c.Close()

	lines := readAllLines(t, path)
	if len(lines) != total {
		t.Fatalf("got %d lines, want %d", len(lines), total)
	}
}

func TestCoalescer_ConcurrentAppend(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "j.jsonl")
	c := NewCoalescer(path, CoalescerConfig{MaxBatch: 16, BufferSize: 32})

	const workers = 8
	const perWorker = 250
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				_ = c.Append(coalRec{N: w*perWorker + i})
			}
		}(w)
	}
	wg.Wait()
	c.Close()

	lines := readAllLines(t, path)
	if len(lines) != workers*perWorker {
		t.Fatalf("got %d lines, want %d", len(lines), workers*perWorker)
	}
	// Some appends should have hit the synchronous fallback under the small
	// buffer + high concurrency (not asserted as a hard count — just that the
	// counter is wired and no records were lost, verified above).
	_ = c.SyncFallbacks()
}

func TestCoalescer_ValidationErrorReturned(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "j.jsonl")
	c := NewCoalescer(path, CoalescerConfig{RequiredFields: []string{"n"}})
	defer c.Close()

	// A record missing the required field must error synchronously at Append.
	if err := c.Append(struct {
		X int `json:"x"`
	}{X: 1}); err == nil {
		t.Fatal("expected validation error for missing required field 'n'")
	}
}

func TestCoalescer_CloseIdempotent(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "j.jsonl")
	c := NewCoalescer(path, CoalescerConfig{})
	_ = c.Append(coalRec{N: 1})
	c.Close()
	c.Close() // must not panic / double-close
}
