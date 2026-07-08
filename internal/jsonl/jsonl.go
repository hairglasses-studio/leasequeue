// Package jsonl provides safe, validated, append-only writes to JSONL files
// shared between concurrent processes.
//
// Why this exists: the common pattern —
// `os.OpenFile(path, O_APPEND|O_CREATE|O_WRONLY, 0644)` plus
// `json.NewEncoder(f).Encode(rec)` — is correct on Linux for single-syscall
// writes up to PIPE_BUF (4096 bytes), but it has two latent failure modes:
//
//  1. **Malformed records** — encoders that emit `null` for nil pointers
//     produce JSON lines like `{"status":null,...}`. Such lines have been
//     observed in production ledgers and there is no built-in opt-in to
//     refuse those writes.
//  2. **>PIPE_BUF lines** — a JSON line with a long Output, Rationale, or
//     Error field can exceed 4096 bytes. Concurrent O_APPEND writes can
//     then interleave at the byte level on most filesystems, producing
//     half-records that break the JSONL line-per-record invariant.
//
// AppendValidated() validates the encoded bytes, then either uses a single
// atomic write (small lines) or takes a flock for serialization (large
// lines). Drop-in replacement for the OpenFile + Encode pattern.
package jsonl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// pipeBufBytes is the POSIX-guaranteed atomic-write limit on Linux. Writes
// at or below this size to a single file descriptor are not interleaved
// even when multiple processes hold their own O_APPEND descriptors.
const pipeBufBytes = 4096

// ErrInvalidJSON wraps any encoder/validator failure in a way callers can
// errors.Is() against.
var ErrInvalidJSON = errors.New("jsonl: invalid JSON record")

// AppendValidated encodes rec to JSON, validates the bytes are a single
// well-formed JSON value with no top-level null fields named in
// requiredFields, and appends the line atomically.
//
//   - For lines ≤ PIPE_BUF (4096 bytes incl. trailing newline): one O_APPEND
//     write syscall, atomic across concurrent writers on Linux.
//   - For lines > PIPE_BUF: takes an exclusive flock on the file before
//     writing so concurrent writers serialize.
//
// Parent directories are created if missing. The file is created with mode
// 0o644 if missing.
func AppendValidated(path string, rec any, requiredFields ...string) error {
	if path == "" {
		return errors.New("jsonl: AppendValidated requires non-empty path")
	}
	line, err := encodeAndValidate(rec, requiredFields)
	if err != nil {
		return err
	}
	return appendBytes(path, line)
}

// AppendValidatedBatch encodes, validates, and appends multiple JSONL records
// with one open/write cycle. The batch is serialized under the same atomicity
// rules as AppendValidated: one small O_APPEND write when possible, otherwise
// a flock-guarded write for larger batches.
func AppendValidatedBatch(path string, records []any, requiredFields ...string) error {
	if path == "" {
		return errors.New("jsonl: AppendValidatedBatch requires non-empty path")
	}
	if len(records) == 0 {
		return nil
	}
	var batch []byte
	for _, rec := range records {
		line, err := encodeAndValidate(rec, requiredFields)
		if err != nil {
			return err
		}
		batch = append(batch, line...)
	}
	return appendBytes(path, batch)
}

// AppendLine appends a pre-encoded JSON line atomically. The caller is
// responsible for the encoding shape; AppendLine still validates the bytes
// are a single well-formed JSON value (no extra trailing data) and that
// no `requiredFields` are explicitly null.
//
// Use this when the caller wants to control encoding (e.g. preserve key
// order via a custom encoder).
func AppendLine(path string, line []byte, requiredFields ...string) error {
	if path == "" {
		return errors.New("jsonl: AppendLine requires non-empty path")
	}
	out, err := validateExisting(line, requiredFields)
	if err != nil {
		return err
	}
	return appendBytes(path, out)
}

// encodeAndValidate runs json.Marshal + the same shape checks as
// validateExisting and returns the line with a trailing '\n'.
func encodeAndValidate(rec any, requiredFields []string) ([]byte, error) {
	b, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("%w: marshal: %v", ErrInvalidJSON, err)
	}
	return validateExisting(b, requiredFields)
}

// validateExisting checks the bytes are a single well-formed JSON value,
// no top-level null in any of requiredFields, and returns the canonicalised
// line (single value + trailing '\n').
func validateExisting(b []byte, requiredFields []string) ([]byte, error) {
	if len(b) == 0 {
		return nil, fmt.Errorf("%w: empty", ErrInvalidJSON)
	}
	var probe any
	dec := json.NewDecoder(bytes.NewReader(b))
	if err := dec.Decode(&probe); err != nil {
		return nil, fmt.Errorf("%w: decode: %v", ErrInvalidJSON, err)
	}
	// reject extra trailing tokens (keeps "one record per line" tight)
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("%w: extra data after JSON value", ErrInvalidJSON)
		}
		return nil, fmt.Errorf("%w: trailing data: %v", ErrInvalidJSON, err)
	}
	obj, ok := probe.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: top-level value must be object", ErrInvalidJSON)
	}
	// reject top-level null required fields
	if len(requiredFields) > 0 {
		for _, f := range requiredFields {
			v, present := obj[f]
			if !present {
				return nil, fmt.Errorf("%w: missing required field %q", ErrInvalidJSON, f)
			}
			if v == nil {
				return nil, fmt.Errorf("%w: required field %q is null", ErrInvalidJSON, f)
			}
		}
	}
	// strip any embedded newline (json.Marshal won't produce them but
	// hand-built bytes might) and append exactly one trailing '\n'
	out := stripNewlines(b)
	out = append(out, '\n')
	return out, nil
}

// appendBytes performs the atomic write decision: single-syscall O_APPEND
// for small lines, flock+write for large lines.
func appendBytes(path string, line []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("jsonl: mkdir parent: %w", err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("jsonl: open %s: %w", path, err)
	}
	defer f.Close()

	if len(line) > pipeBufBytes {
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
			return fmt.Errorf("jsonl: flock %s: %w", path, err)
		}
		defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	}

	n, err := f.Write(line)
	if err != nil {
		return fmt.Errorf("jsonl: write %s: %w", path, err)
	}
	if n != len(line) {
		return fmt.Errorf("jsonl: short write %s: %d of %d bytes", path, n, len(line))
	}
	return nil
}

// stripNewlines removes any '\n' bytes from the input. Used to canonicalise
// AppendLine input so a single record never spans multiple lines.
func stripNewlines(b []byte) []byte {
	out := b[:0]
	for _, c := range b {
		if c != '\n' {
			out = append(out, c)
		}
	}
	return out
}
