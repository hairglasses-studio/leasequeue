package jsonl

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestAppendValidated_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	type rec struct {
		TS     string `json:"ts"`
		Action string `json:"action"`
	}

	for i := 0; i < 3; i++ {
		if err := AppendValidated(path, rec{TS: "2026-05-10", Action: "test"}); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
	}

	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(got), "\n"), "\n")
	if len(lines) != 3 {
		t.Fatalf("got %d lines, want 3: %q", len(lines), got)
	}
	for i, ln := range lines {
		var back map[string]any
		if err := json.Unmarshal([]byte(ln), &back); err != nil {
			t.Errorf("line %d not valid JSON: %q (%v)", i, ln, err)
		}
	}
}

func TestAppendValidatedBatch_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	records := []any{
		map[string]any{"ts": "2026-05-10", "action": "one"},
		map[string]any{"ts": "2026-05-10", "action": "two"},
		map[string]any{"ts": "2026-05-10", "action": "three"},
	}
	if err := AppendValidatedBatch(path, records, "ts", "action"); err != nil {
		t.Fatalf("AppendValidatedBatch: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(string(got), "\n"), "\n")
	if len(lines) != len(records) {
		t.Fatalf("got %d lines, want %d: %q", len(lines), len(records), got)
	}
}

func TestAppendValidated_RejectsNullRequired(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	type rec struct {
		Status *string `json:"status"`
	}

	err := AppendValidated(path, rec{Status: nil}, "status")
	if err == nil {
		t.Fatal("expected error for null required field")
	}
	if !errors.Is(err, ErrInvalidJSON) {
		t.Errorf("err = %v, want errors.Is(ErrInvalidJSON)", err)
	}
	if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
		t.Error("file should not have been created on validation failure")
	}
}

func TestAppendValidated_AcceptsMissingNonRequired(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	type rec struct {
		Status string `json:"status"`
	}

	if err := AppendValidated(path, rec{Status: "ok"}, "status"); err != nil {
		t.Fatalf("unexpected: %v", err)
	}
}

func TestAppendValidated_RejectsMissingRequired(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	err := AppendValidated(path, map[string]any{"other": 1}, "must_have")
	if err == nil || !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("got %v, want ErrInvalidJSON", err)
	}
}

func TestAppendLine_StripsEmbeddedNewlines(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	if err := AppendLine(path, []byte("{\"a\":1\n,\"b\":2}\n")); err != nil {
		t.Fatalf("append: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(got), `{"a":1,"b":2}`+"\n"; got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestAppendLine_RejectsExtraData(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	err := AppendLine(path, []byte(`{"a":1}{"b":2}`))
	if err == nil || !errors.Is(err, ErrInvalidJSON) {
		t.Fatalf("got %v, want ErrInvalidJSON", err)
	}
}

func TestAppendLine_RejectsNonObjectRecord(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	for _, line := range [][]byte{
		[]byte(`null`),
		[]byte(`false`),
		[]byte(`[{"a":1}]`),
	} {
		err := AppendLine(path, line)
		if err == nil || !errors.Is(err, ErrInvalidJSON) {
			t.Fatalf("line %q: got %v, want ErrInvalidJSON", line, err)
		}
	}
}

// TestConcurrent_NoInterleave seeds 50 goroutines each appending a long line
// (>PIPE_BUF) so the flock path is exercised. Every line must round-trip.
func TestConcurrent_NoInterleave(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "ledger.jsonl")

	const writers = 50
	const longFieldBytes = 5000 // forces line > PIPE_BUF
	long := strings.Repeat("x", longFieldBytes)

	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			rec := map[string]any{"id": i, "blob": long}
			if err := AppendValidated(path, rec); err != nil {
				t.Errorf("writer %d: %v", i, err)
			}
		}()
	}
	wg.Wait()

	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	count := 0
	seen := make(map[int]bool)
	for scan.Scan() {
		var rec map[string]any
		if err := json.Unmarshal(scan.Bytes(), &rec); err != nil {
			t.Errorf("line %d malformed: %v", count, err)
			continue
		}
		count++
		if id, ok := rec["id"].(float64); ok {
			seen[int(id)] = true
		}
	}
	if err := scan.Err(); err != nil {
		t.Fatal(err)
	}
	if count != writers {
		t.Errorf("got %d lines, want %d", count, writers)
	}
	if len(seen) != writers {
		t.Errorf("got %d distinct ids, want %d", len(seen), writers)
	}
}

func TestAppendValidated_EmptyPath(t *testing.T) {
	if err := AppendValidated("", map[string]any{"a": 1}); err == nil {
		t.Error("expected error on empty path")
	}
}

func TestAppendLine_EmptyBytes(t *testing.T) {
	dir := t.TempDir()
	if err := AppendLine(filepath.Join(dir, "x.jsonl"), nil); err == nil {
		t.Error("expected error on empty bytes")
	}
}
