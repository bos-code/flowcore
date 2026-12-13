package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash"
	"io"
	"sort"
	"strings"
	"unicode/utf8"
)

const fingerprintDomainSeparator = "flowcore:job-submission:v1"

// CanonicalizeJSON validates and normalizes a raw JSON payload into compact
// canonical JSON with lexicographically sorted object keys.
//
// Empty or JSON-whitespace-only inputs are normalized to "{}".
// Invalid UTF-8, invalid JSON syntax, trailing tokens, and embedded NUL bytes
// or \u0000 escapes (rejected by PostgreSQL jsonb) are rejected without echoing
// raw payload content in errors.
func CanonicalizeJSON(raw json.RawMessage) ([]byte, error) {
	if isJSONWhitespaceOnly(raw) {
		return []byte("{}"), nil
	}
	if !utf8.Valid(raw) {
		return nil, errors.New("payload contains invalid UTF-8")
	}
	if bytes.IndexByte(raw, 0) >= 0 {
		return nil, errors.New("payload contains unsupported NUL byte")
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()

	var decoded any
	if err := dec.Decode(&decoded); err != nil {
		return nil, errors.New("payload must be valid JSON")
	}

	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return nil, errors.New("payload must contain a single JSON value")
	}

	var out bytes.Buffer
	enc := json.NewEncoder(&out)
	enc.SetEscapeHTML(false)

	if err := writeCanonicalJSON(&out, enc, decoded); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func isJSONWhitespaceOnly(b []byte) bool {
	for _, c := range b {
		switch c {
		case ' ', '\t', '\n', '\r':
		default:
			return false
		}
	}
	return true
}

func writeCanonicalJSON(buf *bytes.Buffer, enc *json.Encoder, v any) error {
	switch val := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(val))
		for k := range val {
			if strings.IndexByte(k, 0) >= 0 {
				return errors.New("payload contains unsupported NUL byte in object key")
			}
			keys = append(keys, k)
		}
		sort.Strings(keys)

		buf.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := encodeCompactValue(buf, enc, k); err != nil {
				return errors.New("payload contains unencodable object key")
			}
			buf.WriteByte(':')
			if err := writeCanonicalJSON(buf, enc, val[k]); err != nil {
				return err
			}
		}
		buf.WriteByte('}')
		return nil

	case []any:
		buf.WriteByte('[')
		for i, elem := range val {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonicalJSON(buf, enc, elem); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
		return nil

	case string:
		if strings.IndexByte(val, 0) >= 0 {
			return errors.New("payload contains unsupported NUL byte in string")
		}
		if err := encodeCompactValue(buf, enc, val); err != nil {
			return errors.New("payload contains unencodable string")
		}
		return nil

	default:
		if err := encodeCompactValue(buf, enc, val); err != nil {
			return errors.New("payload contains invalid JSON value")
		}
		return nil
	}
}

func encodeCompactValue(buf *bytes.Buffer, enc *json.Encoder, v any) error {
	if err := enc.Encode(v); err != nil {
		return err
	}
	// json.Encoder.Encode always appends a trailing newline.
	b := buf.Bytes()
	if len(b) > 0 && b[len(b)-1] == '\n' {
		buf.Truncate(len(b) - 1)
	}
	return nil
}

// EstimatePGJSONBTextBytes returns the byte length of canonical JSON when
// formatted by PostgreSQL jsonb::text, which inserts a single ASCII space
// after each structural ',' and ':' outside string literals.
func EstimatePGJSONBTextBytes(canonical []byte) int {
	inString := false
	escaped := false
	extraSpaces := 0

	for _, b := range canonical {
		if inString {
			if escaped {
				escaped = false
				continue
			}
			switch b {
			case '\\':
				escaped = true
			case '"':
				inString = false
			}
			continue
		}

		switch b {
		case '"':
			inString = true
		case ',', ':':
			extraSpaces++
		}
	}

	return len(canonical) + extraSpaces
}

// ComputeRequestFingerprint computes a deterministic length-prefixed SHA-256
// digest over the submission version tag, idempotency key, task count, and
// normalized task specifications.
func ComputeRequestFingerprint(idempotencyKey string, tasks []TaskSpec) [32]byte {
	h := sha256.New()
	writeLengthPrefixedString(h, fingerprintDomainSeparator)
	writeLengthPrefixedString(h, idempotencyKey)
	writeUint64(h, uint64(len(tasks)))

	for _, task := range tasks {
		writeLengthPrefixedString(h, task.Type)
		writeUint32(h, uint32(task.MaxAttempts))
		writeLengthPrefixedBytes(h, task.CanonicalPayload)
	}

	var digest [32]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func writeUint32(h hash.Hash, v uint32) {
	var buf [4]byte
	binary.BigEndian.PutUint32(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeUint64(h hash.Hash, v uint64) {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], v)
	_, _ = h.Write(buf[:])
}

func writeLengthPrefixedString(h hash.Hash, s string) {
	writeUint64(h, uint64(len(s)))
	_, _ = io.WriteString(h, s)
}

func writeLengthPrefixedBytes(h hash.Hash, b []byte) {
	writeUint64(h, uint64(len(b)))
	_, _ = h.Write(b)
}
