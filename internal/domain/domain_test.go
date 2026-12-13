package domain

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/bos-code/flowcore/internal/config"
)

func TestUUIDParsingFormattingAndJSON(t *testing.T) {
	upper := "0193A5B2-7C1E-7000-8000-123456789ABC"
	lower := "0193a5b2-7c1e-7000-8000-123456789abc"

	u, err := ParseUUID(upper)
	if err != nil {
		t.Fatalf("ParseUUID(%q) failed: %v", upper, err)
	}
	if u.String() != lower {
		t.Fatalf("u.String() = %q, want %q", u.String(), lower)
	}
	if u.IsZero() {
		t.Fatal("non-zero UUID reported IsZero() == true")
	}

	if !Zero.IsZero() {
		t.Fatal("Zero UUID reported IsZero() == false")
	}
	nilUUID, err := ParseUUID("00000000-0000-0000-0000-000000000000")
	if err != nil || !nilUUID.IsZero() {
		t.Fatalf("expected nil UUID to parse and report IsZero, got %v, %v", nilUUID, err)
	}

	text, err := u.MarshalText()
	if err != nil || string(text) != lower {
		t.Fatalf("MarshalText = %q, %v; want %q", string(text), err, lower)
	}
	var roundtrip UUID
	if err := roundtrip.UnmarshalText(text); err != nil {
		t.Fatalf("UnmarshalText failed: %v", err)
	}
	if roundtrip != u {
		t.Fatalf("roundtrip = %v, want %v", roundtrip, u)
	}

	type wrapper struct {
		ID  UUID  `json:"id"`
		Opt *UUID `json:"opt,omitempty"`
	}
	rawJSON, err := json.Marshal(wrapper{ID: u, Opt: &u})
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	var decoded wrapper
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal failed: %v", err)
	}
	if decoded.ID != u || decoded.Opt == nil || *decoded.Opt != u {
		t.Fatalf("JSON roundtrip mismatch: %+v", decoded)
	}

	var nilPtr *UUID
	if err := nilPtr.UnmarshalText(text); err == nil {
		t.Fatal("expected error unmarshaling into nil *UUID")
	}

	invalidUUIDs := []string{
		"",
		"0193a5b27c1e70008000123456789abc",
		"{0193a5b2-7c1e-7000-8000-123456789abc}",
		"urn:uuid:0193a5b2-7c1e-7000-8000-123456789abc",
		"0193a5b2-7c1e-7000-8000-123456789ab",
		"0193a5b2-7c1e-7000-8000-123456789abcd",
		"0193a5b2_7c1e-7000-8000-123456789abc",
		"0193a5b2-7c1e_7000-8000-123456789abc",
		"0193a5b2-7c1e-7000_8000-123456789abc",
		"0193a5b2-7c1e-7000-8000_123456789abc",
		"0193a5b2-7c1e-7000-8000-123456789abg",
		" 0193a5b2-7c1e-7000-8000-123456789abc",
	}
	for _, raw := range invalidUUIDs {
		if _, err := ParseUUID(raw); err == nil {
			t.Fatalf("expected ParseUUID(%q) to fail", raw)
		}
	}
}

func TestNewUUIDv4AndMonotonicUUIDv7(t *testing.T) {
	v4a, err := NewUUIDv4()
	if err != nil {
		t.Fatalf("NewUUIDv4 failed: %v", err)
	}
	v4b, err := NewUUIDv4()
	if err != nil {
		t.Fatalf("NewUUIDv4 failed: %v", err)
	}
	if v4a == v4b {
		t.Fatal("expected distinct UUIDv4 values")
	}
	if version := v4a[6] >> 4; version != 4 {
		t.Fatalf("UUIDv4 version nibble = %d, want 4", version)
	}
	if variant := v4a[8] >> 6; variant != 2 {
		t.Fatalf("UUIDv4 variant bits = %d, want 2 (10b)", variant)
	}

	if _, err := NewBatchUUIDv7(-1); err == nil {
		t.Fatal("expected error for negative NewBatchUUIDv7 count")
	}
	empty, err := NewBatchUUIDv7(0)
	if err != nil || len(empty) != 0 {
		t.Fatalf("NewBatchUUIDv7(0) = %v, %v; want empty slice", empty, err)
	}

	// 5,000 IDs guarantees crossing the 12-bit rand_a counter boundary (4,096).
	const batchSize = 5000
	ids, err := NewBatchUUIDv7(batchSize)
	if err != nil {
		t.Fatalf("NewBatchUUIDv7(%d) failed: %v", batchSize, err)
	}
	if len(ids) != batchSize {
		t.Fatalf("len(ids) = %d, want %d", len(ids), batchSize)
	}

	for i, id := range ids {
		if version := id[6] >> 4; version != 7 {
			t.Fatalf("ids[%d] version = %d, want 7", i, version)
		}
		if variant := id[8] >> 6; variant != 2 {
			t.Fatalf("ids[%d] variant = %d, want 2 (10b)", i, variant)
		}
		if _, err := ParseUUID(id.String()); err != nil {
			t.Fatalf("ids[%d] formatted string invalid: %v", i, err)
		}
		if i > 0 && bytes.Compare(ids[i-1][:], id[:]) >= 0 {
			t.Fatalf("UUIDv7 monotonicity violated at index %d: %s >= %s", i, ids[i-1], id)
		}
	}

	nextID, err := NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 failed: %v", err)
	}
	if bytes.Compare(ids[len(ids)-1][:], nextID[:]) >= 0 {
		t.Fatalf("cross-call UUIDv7 monotonicity violated: %s >= %s", ids[len(ids)-1], nextID)
	}
}

func TestCanonicalizeJSON(t *testing.T) {
	cases := []struct {
		name string
		raw  json.RawMessage
		want string
	}{
		{"nil", nil, "{}"},
		{"empty", json.RawMessage(""), "{}"},
		{"whitespace", json.RawMessage(" \t\r\n "), "{}"},
		{"key_order_and_ws", json.RawMessage("{\n  \"z\": 1,\n  \"a\": \"hello\"\n}"), `{"a":"hello","z":1}`},
		{"nested_and_array_order", json.RawMessage(`{"b":[3,1,{"d":4,"c":2}],"a":{"y":true,"x":null}}`), `{"a":{"x":null,"y":true},"b":[3,1,{"c":2,"d":4}]}`},
		{"html_not_escaped", json.RawMessage(`{"url":"https://example.test/?a=1&b=<tag>"}`), `{"url":"https://example.test/?a=1&b=<tag>"}`},
		{"numbers_preserved", json.RawMessage(`{"big":9007199254740993,"dec":1.2300,"sci":1e5}`), `{"big":9007199254740993,"dec":1.2300,"sci":1e5}`},
		{"escaped_literal_u0000_text", json.RawMessage(`{"s":"\\u0000"}`), `{"s":"\\u0000"}`},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := CanonicalizeJSON(tc.raw)
			if err != nil {
				t.Fatalf("CanonicalizeJSON failed: %v", err)
			}
			if string(got) != tc.want {
				t.Fatalf("got %s, want %s", string(got), tc.want)
			}
		})
	}

	const secretMarker = "SECRET_PAYLOAD_VALUE"
	invalidCases := []struct {
		name string
		raw  json.RawMessage
	}{
		{"invalid_utf8", json.RawMessage([]byte{'"', 0xff, '"'})},
		{"invalid_json", json.RawMessage(`{"` + secretMarker + `":}`)},
		{"vertical_tab_ws", json.RawMessage("\v")},
		{"trailing_object", json.RawMessage(`{"a":1}{"b":2}`)},
		{"trailing_number", json.RawMessage(`{} 42`)},
		{"raw_nul_byte", json.RawMessage("{\"a\":\"x\x00y\"}")},
		{"escaped_nul_value", json.RawMessage(`{"a":"` + secretMarker + `\u0000"}`)},
		{"escaped_nul_key", json.RawMessage(`{"a\u0000b":1}`)},
		{"escaped_nul_in_array", json.RawMessage(`["ok","\u0000"]`)},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := CanonicalizeJSON(tc.raw)
			if err == nil {
				t.Fatalf("expected error for %s", tc.name)
			}
			if strings.Contains(err.Error(), secretMarker) {
				t.Fatalf("error echoed raw payload content: %v", err)
			}
		})
	}
}

func TestEstimatePGJSONBTextBytes(t *testing.T) {
	cases := []struct {
		canonical string
		want      int
	}{
		{`{}`, 2},
		{`[]`, 2},
		{`{"a":1,"b":2}`, 16},
		{`[1,2,3]`, 9},
		{`{"a":"x:y,z"}`, 14},
		{`{"a":"\"x:y,z\""}`, 18},
	}
	for _, tc := range cases {
		if got := EstimatePGJSONBTextBytes([]byte(tc.canonical)); got != tc.want {
			t.Fatalf("EstimatePGJSONBTextBytes(%s) = %d, want %d", tc.canonical, got, tc.want)
		}
	}
}

func TestRequestFingerprintDeterminismAndSensitivity(t *testing.T) {
	limits := config.DefaultLimitsConfig()
	explicitThree := int32(3)

	subA, err := NormalizeAndValidateSubmission(RawJobSubmission{
		IdempotencyKey: "job-key-1",
		Tasks: []RawTaskInput{
			{Type: "email", Payload: json.RawMessage(`{ "b": 2, "a": 1 }`), MaxAttempts: nil},
			{Type: "webhook", Payload: nil, MaxAttempts: &explicitThree},
		},
	}, limits)
	if err != nil {
		t.Fatalf("subA failed: %v", err)
	}

	subB, err := NormalizeAndValidateSubmission(RawJobSubmission{
		HeaderKey: "  job-key-1  ",
		Tasks: []RawTaskInput{
			{Type: " email ", Payload: json.RawMessage(`{"a":1,"b":2}`), MaxAttempts: &explicitThree},
			{Type: "webhook", Payload: json.RawMessage("   "), MaxAttempts: nil},
		},
	}, limits)
	if err != nil {
		t.Fatalf("subB failed: %v", err)
	}

	if subA.ID == subB.ID {
		t.Fatal("expected distinct job IDs across submissions")
	}
	if subA.RequestHash != subB.RequestHash {
		t.Fatalf("expected identical RequestHash for semantically identical submissions")
	}

	// Reordering tasks must produce a different hash.
	subReordered, err := NormalizeAndValidateSubmission(RawJobSubmission{
		IdempotencyKey: "job-key-1",
		Tasks: []RawTaskInput{
			{Type: "webhook", Payload: json.RawMessage(`{}`)},
			{Type: "email", Payload: json.RawMessage(`{"a":1,"b":2}`)},
		},
	}, limits)
	if err != nil {
		t.Fatalf("subReordered failed: %v", err)
	}
	if subReordered.RequestHash == subA.RequestHash {
		t.Fatal("reordered tasks must produce distinct RequestHash")
	}

	// Changing max_attempts must produce a different hash.
	four := int32(4)
	subAttempts, err := NormalizeAndValidateSubmission(RawJobSubmission{
		IdempotencyKey: "job-key-1",
		Tasks: []RawTaskInput{
			{Type: "email", Payload: json.RawMessage(`{"a":1,"b":2}`), MaxAttempts: &four},
			{Type: "webhook", Payload: json.RawMessage(`{}`)},
		},
	}, limits)
	if err != nil {
		t.Fatalf("subAttempts failed: %v", err)
	}
	if subAttempts.RequestHash == subA.RequestHash {
		t.Fatal("different max_attempts must produce distinct RequestHash")
	}

	// Length-prefixing prevents concatenation ambiguity across boundaries.
	h1 := ComputeRequestFingerprint("ab", []TaskSpec{{Type: "c", MaxAttempts: 3, CanonicalPayload: []byte("{}")}})
	h2 := ComputeRequestFingerprint("a", []TaskSpec{{Type: "bc", MaxAttempts: 3, CanonicalPayload: []byte("{}")}})
	if h1 == h2 {
		t.Fatal("expected length-prefixed fingerprint to distinguish field boundaries")
	}
}

func TestDeriveJobStatusAndProgress(t *testing.T) {
	statusCases := []struct {
		name   string
		counts TaskCounts
		want   JobStatus
	}{
		{"zero_total", TaskCounts{}, JobStatusQueued},
		{"all_queued", TaskCounts{Total: 4, Queued: 4}, JobStatusQueued},
		{"queued_plus_running", TaskCounts{Total: 4, Queued: 3, Running: 1}, JobStatusRunning},
		{"queued_plus_retry_wait", TaskCounts{Total: 4, Queued: 3, RetryWait: 1}, JobStatusRunning},
		{"queued_plus_succeeded", TaskCounts{Total: 4, Queued: 2, Succeeded: 2}, JobStatusRunning},
		{"queued_plus_failed", TaskCounts{Total: 4, Queued: 2, Failed: 2}, JobStatusRunning},
		{"retry_wait_plus_succeeded", TaskCounts{Total: 4, RetryWait: 1, Succeeded: 3}, JobStatusRunning},
		{"all_succeeded", TaskCounts{Total: 4, Succeeded: 4}, JobStatusSucceeded},
		{"all_failed", TaskCounts{Total: 4, Failed: 4}, JobStatusFailed},
		{"mixed_terminal", TaskCounts{Total: 4, Succeeded: 3, Failed: 1}, JobStatusPartiallyFailed},
	}

	for _, tc := range statusCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateTaskCounts(tc.counts); err != nil {
				t.Fatalf("ValidateTaskCounts(%+v) failed: %v", tc.counts, err)
			}
			if got := DeriveJobStatus(tc.counts); got != tc.want {
				t.Fatalf("DeriveJobStatus(%+v) = %s, want %s", tc.counts, got, tc.want)
			}
		})
	}

	progressCases := []struct {
		counts TaskCounts
		want   float64
	}{
		{TaskCounts{}, 0},
		{TaskCounts{Total: 3, Queued: 3}, 0},
		{TaskCounts{Total: 3, Succeeded: 1, Queued: 2}, 33.33},
		{TaskCounts{Total: 3, Succeeded: 1, Failed: 1, Running: 1}, 66.67},
		{TaskCounts{Total: 4, Succeeded: 2, Failed: 2}, 100},
	}
	for _, tc := range progressCases {
		if got := ComputeProgressPercent(tc.counts); got != tc.want {
			t.Fatalf("ComputeProgressPercent(%+v) = %v, want %v", tc.counts, got, tc.want)
		}
	}

	invalidCounts := []TaskCounts{
		{Total: -1},
		{Total: 1, Queued: -1, Succeeded: 2},
		{Total: 5, Queued: 2, Running: 2},
		{Total: 5, Queued: 3, Running: 3},
		{Total: math.MaxInt64, Queued: math.MaxInt64, Running: 1},
		{Total: 10, Queued: 5, Running: 5, Failed: 1},
	}
	for _, c := range invalidCounts {
		if err := ValidateTaskCounts(c); !errors.Is(err, ErrValidation) {
			t.Fatalf("expected ErrValidation for %+v, got %v", c, err)
		}
	}
}

func TestNormalizeAndValidateSubmissionBoundaries(t *testing.T) {
	limits := config.DefaultLimitsConfig()

	// Exact upper boundaries for idempotency key (256 bytes), task type (128 bytes),
	// max_attempts (1 and 100), and payload PG jsonb::text size (65536 bytes).
	exactKey := strings.Repeat("k", limits.MaxIdempotencyKeyBytes)
	exactType := strings.Repeat("t", limits.MaxTaskTypeBytes)
	minAttempts := MinTaskMaxAttempts
	maxAttempts := MaxTaskMaxAttempts

	// Construct a canonical payload {"p":"..."} whose PG text representation {"p": "..."} is 65536 bytes.
	// '{"p": "' is 7 bytes, '"}' is 2 bytes -> 65536 - 9 = 65527 'a' bytes.
	exactPayload := json.RawMessage(`{"p":"` + strings.Repeat("a", 65527) + `"}`)
	if got := EstimatePGJSONBTextBytes(exactPayload); got != limits.MaxTaskPayloadBytes {
		t.Fatalf("test setup error: PG text bytes = %d, want %d", got, limits.MaxTaskPayloadBytes)
	}

	sub, err := NormalizeAndValidateSubmission(RawJobSubmission{
		IdempotencyKey: exactKey,
		HeaderKey:      exactKey,
		Tasks: []RawTaskInput{
			{Type: exactType, Payload: exactPayload, MaxAttempts: &minAttempts},
			{Type: "ok", Payload: json.RawMessage(`{"a":1}`), MaxAttempts: &maxAttempts},
		},
	}, limits)
	if err != nil {
		t.Fatalf("expected exact boundary submission to succeed, got: %v", err)
	}
	if len(sub.Tasks) != 2 || sub.Tasks[0].MaxAttempts != 1 || sub.Tasks[1].MaxAttempts != 100 {
		t.Fatalf("unexpected normalized tasks: %+v", sub.Tasks)
	}

	// Exact MaxTasksPerJob succeeds (5,000 tasks).
	manyTasks := make([]RawTaskInput, limits.MaxTasksPerJob)
	for i := range manyTasks {
		manyTasks[i] = RawTaskInput{Type: "noop"}
	}
	maxTaskSub, err := NormalizeAndValidateSubmission(RawJobSubmission{
		IdempotencyKey: "max-tasks-5000",
		Tasks:          manyTasks,
	}, limits)
	if err != nil {
		t.Fatalf("expected %d tasks to succeed, got: %v", limits.MaxTasksPerJob, err)
	}
	if len(maxTaskSub.Tasks) != limits.MaxTasksPerJob {
		t.Fatalf("len(Tasks) = %d, want %d", len(maxTaskSub.Tasks), limits.MaxTasksPerJob)
	}

	// Payload whose compact JSON is <= 65536 bytes, but PG jsonb::text is 65537 bytes due to spaces.
	// [123,1,...,1] with 21845 elements: compact len = 1 + 3 + 21844*2 + 1 = 43693 bytes,
	// PG jsonb::text len = 43693 + 21844 spaces = 65537 bytes (MaxTaskPayloadBytes + 1).
	var arrBuf strings.Builder
	arrBuf.WriteString("[123")
	for i := 0; i < 21844; i++ {
		arrBuf.WriteString(",1")
	}
	arrBuf.WriteByte(']')
	spacedOverflowPayload := json.RawMessage(arrBuf.String())
	if len(spacedOverflowPayload) > limits.MaxTaskPayloadBytes {
		t.Fatalf("expected compact payload len <= %d, got %d", limits.MaxTaskPayloadBytes, len(spacedOverflowPayload))
	}
	if got := EstimatePGJSONBTextBytes(spacedOverflowPayload); got != limits.MaxTaskPayloadBytes+1 {
		t.Fatalf("expected PG text len %d, got %d", limits.MaxTaskPayloadBytes+1, got)
	}

	zero := int32(0)
	overAttempts := int32(101)
	rejections := []struct {
		name     string
		raw      RawJobSubmission
		wantCode string
	}{
		{
			name:     "ambiguous_idempotency_key",
			raw:      RawJobSubmission{HeaderKey: "k1", IdempotencyKey: "k2", Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "ambiguous_idempotency_key",
		},
		{
			name:     "missing_idempotency_key",
			raw:      RawJobSubmission{IdempotencyKey: "   ", Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "missing_idempotency_key",
		},
		{
			name:     "idempotency_key_control_char",
			raw:      RawJobSubmission{IdempotencyKey: "k\n1", Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "control_characters",
		},
		{
			name:     "idempotency_key_del_char",
			raw:      RawJobSubmission{IdempotencyKey: "k\x7f1", Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "control_characters",
		},
		{
			name:     "idempotency_key_invalid_utf8",
			raw:      RawJobSubmission{IdempotencyKey: string([]byte{0xff}), Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "invalid_utf8",
		},
		{
			name:     "idempotency_key_too_long_bytes",
			raw:      RawJobSubmission{IdempotencyKey: strings.Repeat("k", limits.MaxIdempotencyKeyBytes+1), Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "idempotency_key_too_long",
		},
		{
			name:     "idempotency_key_multibyte_utf8_over_byte_limit",
			raw:      RawJobSubmission{IdempotencyKey: strings.Repeat("é", 129), Tasks: []RawTaskInput{{Type: "a"}}},
			wantCode: "idempotency_key_too_long",
		},
		{
			name:     "empty_tasks",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: nil},
			wantCode: "empty_tasks",
		},
		{
			name:     "too_many_tasks",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: make([]RawTaskInput, limits.MaxTasksPerJob+1)},
			wantCode: "too_many_tasks",
		},
		{
			name:     "empty_task_type",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "  "}}},
			wantCode: "missing_task_type",
		},
		{
			name:     "task_type_control_char",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "email\t"}}},
			wantCode: "control_characters",
		},
		{
			name:     "task_type_invalid_utf8",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: string([]byte{0xfe})}}},
			wantCode: "invalid_utf8",
		},
		{
			name:     "task_type_too_long",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: strings.Repeat("t", limits.MaxTaskTypeBytes+1)}}},
			wantCode: "task_type_too_long",
		},
		{
			name:     "max_attempts_zero",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "a", MaxAttempts: &zero}}},
			wantCode: "invalid_max_attempts",
		},
		{
			name:     "max_attempts_over_100",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "a", MaxAttempts: &overAttempts}}},
			wantCode: "invalid_max_attempts",
		},
		{
			name:     "invalid_payload_json",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "a", Payload: json.RawMessage(`{bad}`)}}},
			wantCode: "invalid_payload",
		},
		{
			name:     "payload_pg_text_over_limit",
			raw:      RawJobSubmission{IdempotencyKey: "k1", Tasks: []RawTaskInput{{Type: "a", Payload: spacedOverflowPayload}}},
			wantCode: "payload_too_large",
		},
	}

	for _, tc := range rejections {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NormalizeAndValidateSubmission(tc.raw, limits)
			if !errors.Is(err, ErrValidation) {
				t.Fatalf("expected ErrValidation, got %v", err)
			}
			var ve *ValidationError
			if !errors.As(err, &ve) {
				t.Fatalf("expected *ValidationError, got %T", err)
			}
			if ve.Code != tc.wantCode {
				t.Fatalf("ValidationError.Code = %q, want %q (err=%v)", ve.Code, tc.wantCode, err)
			}
		})
	}
}

func TestValidateTaskListQuery(t *testing.T) {
	limits := config.DefaultLimitsConfig()
	jobID, err := NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 failed: %v", err)
	}
	cursorID, err := NewUUIDv7()
	if err != nil {
		t.Fatalf("NewUUIDv7 failed: %v", err)
	}

	q, err := ValidateTaskListQuery(strings.ToUpper(jobID.String()), "", "", "", limits)
	if err != nil {
		t.Fatalf("ValidateTaskListQuery default failed: %v", err)
	}
	if q.JobID != jobID || q.Status != nil || q.Cursor != nil || q.Limit != limits.DefaultPageLimit {
		t.Fatalf("unexpected default query: %+v", q)
	}

	for _, state := range []TaskState{TaskStateQueued, TaskStateRunning, TaskStateRetryWait, TaskStateSucceeded, TaskStateFailed} {
		q, err := ValidateTaskListQuery(jobID.String(), string(state), cursorID.String(), "200", limits)
		if err != nil {
			t.Fatalf("ValidateTaskListQuery(%s) failed: %v", state, err)
		}
		if q.Status == nil || *q.Status != state || q.Cursor == nil || *q.Cursor != cursorID || q.Limit != 200 {
			t.Fatalf("unexpected query for state %s: %+v", state, q)
		}
	}

	badQueries := []struct {
		name      string
		jobID     string
		status    string
		cursor    string
		limit     string
		wantField string
	}{
		{"invalid_job_id", "not-a-uuid", "", "", "", "job_id"},
		{"invalid_status", jobID.String(), "completed", "", "", "status"},
		{"whitespace_status", jobID.String(), " ", "", "", "status"},
		{"invalid_cursor", jobID.String(), "", "bad-cursor", "", "cursor"},
		{"limit_zero", jobID.String(), "", "", "0", "limit"},
		{"limit_negative", jobID.String(), "", "", "-5", "limit"},
		{"limit_over_max", jobID.String(), "", "", "201", "limit"},
		{"limit_non_int", jobID.String(), "", "", "abc", "limit"},
	}
	for _, tc := range badQueries {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ValidateTaskListQuery(tc.jobID, tc.status, tc.cursor, tc.limit, limits)
			if !errors.Is(err, ErrValidation) {
				t.Fatalf("expected ErrValidation, got %v", err)
			}
			var ve *ValidationError
			if !errors.As(err, &ve) || ve.Field != tc.wantField {
				t.Fatalf("expected field %q, got %+v", tc.wantField, err)
			}
		})
	}
}
