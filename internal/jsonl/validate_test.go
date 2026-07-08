package jsonl

import (
	"errors"
	"testing"
)

// TestValidateLine covers all branches of ValidateLine.
func TestValidateLine(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		line           []byte
		requiredFields []string
		wantErr        bool
		wantErrIs      error
	}{
		// ---- happy path ----
		{
			name:    "valid object no required fields",
			line:    []byte(`{"ts":"2026-06-01","action":"deploy"}`),
			wantErr: false,
		},
		{
			name:           "valid object all required fields present",
			line:           []byte(`{"ts":"2026-06-01","action":"deploy"}`),
			requiredFields: []string{"ts", "action"},
			wantErr:        false,
		},
		{
			name:           "extra fields beyond required are fine",
			line:           []byte(`{"ts":"2026-06-01","action":"deploy","extra":42}`),
			requiredFields: []string{"ts"},
			wantErr:        false,
		},
		{
			name:    "embedded newlines are stripped and accepted",
			line:    []byte("{\"a\":1\n,\"b\":2}"),
			wantErr: false,
		},
		{
			name:    "integer field value",
			line:    []byte(`{"count":7}`),
			wantErr: false,
		},
		{
			name:    "nested object value",
			line:    []byte(`{"meta":{"key":"val"}}`),
			wantErr: false,
		},

		// ---- empty / whitespace ----
		{
			name:      "nil bytes",
			line:      nil,
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "empty bytes",
			line:      []byte{},
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "whitespace only",
			line:      []byte("   \t  "),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},

		// ---- malformed JSON ----
		{
			name:      "truncated JSON object",
			line:      []byte(`{"a":1`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "bare string is not an object",
			line:      []byte(`"hello"`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "number literal is not an object",
			line:      []byte(`42`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "boolean literal is not an object",
			line:      []byte(`false`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "null literal is not an object",
			line:      []byte(`null`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "array is not an object",
			line:      []byte(`[{"a":1}]`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "extra data after valid JSON object",
			line:      []byte(`{"a":1}{"b":2}`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "completely invalid bytes",
			line:      []byte(`not json at all`),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},

		// ---- required-field validation ----
		{
			name:           "required field missing entirely",
			line:           []byte(`{"other":"x"}`),
			requiredFields: []string{"ts"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "required field is explicitly null",
			line:           []byte(`{"ts":null,"action":"ok"}`),
			requiredFields: []string{"ts"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "one of two required fields is null",
			line:           []byte(`{"ts":"2026","action":null}`),
			requiredFields: []string{"ts", "action"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "one of two required fields is missing",
			line:           []byte(`{"ts":"2026"}`),
			requiredFields: []string{"ts", "action"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "false boolean required field is non-null and accepted",
			line:           []byte(`{"ok":false}`),
			requiredFields: []string{"ok"},
			wantErr:        false,
		},
		{
			name:           "zero integer required field is non-null and accepted",
			line:           []byte(`{"count":0}`),
			requiredFields: []string{"count"},
			wantErr:        false,
		},
		{
			name:           "empty string required field is non-null and accepted",
			line:           []byte(`{"name":""}`),
			requiredFields: []string{"name"},
			wantErr:        false,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateLine(tc.line, tc.requiredFields...)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("err = %v; want errors.Is(%v)", err, tc.wantErrIs)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}

// TestValidateRecord covers all branches of ValidateRecord.
func TestValidateRecord(t *testing.T) {
	t.Parallel()

	type simpleRec struct {
		TS     string  `json:"ts"`
		Action string  `json:"action"`
		Score  float64 `json:"score"`
	}

	type nullableRec struct {
		Status *string `json:"status"`
		Note   *string `json:"note"`
	}

	strPtr := func(s string) *string { return &s }

	tests := []struct {
		name           string
		rec            any
		requiredFields []string
		wantErr        bool
		wantErrIs      error
	}{
		// ---- happy path ----
		{
			name:    "valid struct no required fields",
			rec:     simpleRec{TS: "2026-06-01", Action: "build", Score: 1.0},
			wantErr: false,
		},
		{
			name:           "valid struct all required fields present",
			rec:            simpleRec{TS: "2026-06-01", Action: "build", Score: 0},
			requiredFields: []string{"ts", "action"},
			wantErr:        false,
		},
		{
			name:    "map record no required fields",
			rec:     map[string]any{"ts": "2026-06-01", "action": "deploy"},
			wantErr: false,
		},
		{
			name:           "map record all required present and non-null",
			rec:            map[string]any{"ts": "2026-06-01", "action": "deploy"},
			requiredFields: []string{"ts", "action"},
			wantErr:        false,
		},
		{
			name:           "nullable record with non-nil pointer fields",
			rec:            nullableRec{Status: strPtr("ok"), Note: strPtr("done")},
			requiredFields: []string{"status", "note"},
			wantErr:        false,
		},
		{
			name:    "zero-value struct — omitempty absent fields not required",
			rec:     simpleRec{},
			wantErr: false,
		},
		{
			name:           "zero score (0.0) is non-null and accepted",
			rec:            map[string]any{"score": 0.0},
			requiredFields: []string{"score"},
			wantErr:        false,
		},
		{
			name:           "false boolean required field accepted",
			rec:            map[string]any{"flag": false},
			requiredFields: []string{"flag"},
			wantErr:        false,
		},

		// ---- required-field validation failures ----
		{
			name:           "required field missing from map",
			rec:            map[string]any{"other": "x"},
			requiredFields: []string{"ts"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "required field explicitly null via nil pointer",
			rec:            nullableRec{Status: nil, Note: strPtr("ok")},
			requiredFields: []string{"status"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "required field is JSON null via map",
			rec:            map[string]any{"ts": nil},
			requiredFields: []string{"ts"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "second of two required fields is missing",
			rec:            map[string]any{"ts": "2026"},
			requiredFields: []string{"ts", "action"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},
		{
			name:           "second of two required fields is null",
			rec:            map[string]any{"ts": "2026", "action": nil},
			requiredFields: []string{"ts", "action"},
			wantErr:        true,
			wantErrIs:      ErrInvalidJSON,
		},

		// ---- non-object top-level values ----
		{
			name:      "nil interface is non-object",
			rec:       nil,
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "slice is not an object",
			rec:       []string{"a", "b"},
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "plain string is not an object",
			rec:       "just a string",
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
		{
			name:      "integer is not an object",
			rec:       42,
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},

		// ---- unmarshalable value ----
		{
			name:      "channel cannot be marshalled",
			rec:       make(chan int),
			wantErr:   true,
			wantErrIs: ErrInvalidJSON,
		},
	}

	for _, tc := range tests {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateRecord(tc.rec, tc.requiredFields...)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got nil")
				}
				if tc.wantErrIs != nil && !errors.Is(err, tc.wantErrIs) {
					t.Errorf("err = %v; want errors.Is(%v)", err, tc.wantErrIs)
				}
			} else if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
		})
	}
}
