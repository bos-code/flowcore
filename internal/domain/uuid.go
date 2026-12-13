package domain

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

// UUID is an RFC 4122 / RFC 9562 128-bit universally unique identifier.
type UUID [16]byte

// Zero is the all-zero nil UUID.
var Zero UUID

var (
	uuidV7Mu    sync.Mutex
	uuidV7State struct {
		initialized bool
		lastTs      uint64
		lastRandA   uint16
	}
)

// ParseUUID parses a canonical 36-character hyphenated UUID string (8-4-4-4-12)
// in either lowercase or uppercase hexadecimal.
func ParseUUID(s string) (UUID, error) {
	if len(s) != 36 {
		return Zero, errors.New("UUID must be 36 characters in 8-4-4-4-12 format")
	}
	if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
		return Zero, errors.New("UUID must use canonical 8-4-4-4-12 hyphenation")
	}

	var u UUID
	// Decode the 5 hex groups directly into the 16-byte array without allocations.
	groups := [5][2]int{
		{0, 8},
		{9, 13},
		{14, 18},
		{19, 23},
		{24, 36},
	}
	dst := 0
	for _, g := range groups {
		for i := g[0]; i < g[1]; i += 2 {
			hi, okHi := parseHexNibble(s[i])
			lo, okLo := parseHexNibble(s[i+1])
			if !okHi || !okLo {
				return Zero, errors.New("UUID contains non-hexadecimal character")
			}
			u[dst] = (hi << 4) | lo
			dst++
		}
	}
	return u, nil
}

func parseHexNibble(b byte) (byte, bool) {
	switch {
	case b >= '0' && b <= '9':
		return b - '0', true
	case b >= 'a' && b <= 'f':
		return b - 'a' + 10, true
	case b >= 'A' && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}

// String formats u as a canonical 36-character lowercase hyphenated UUID.
func (u UUID) String() string {
	var buf [36]byte
	hex.Encode(buf[0:8], u[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], u[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], u[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], u[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], u[10:16])
	return string(buf[:])
}

// IsZero reports whether u is the all-zero nil UUID.
func (u UUID) IsZero() bool {
	return u == Zero
}

// MarshalText implements encoding.TextMarshaler.
func (u UUID) MarshalText() ([]byte, error) {
	return []byte(u.String()), nil
}

// UnmarshalText implements encoding.TextUnmarshaler.
func (u *UUID) UnmarshalText(text []byte) error {
	if u == nil {
		return errors.New("cannot unmarshal UUID into nil pointer")
	}
	parsed, err := ParseUUID(string(text))
	if err != nil {
		return err
	}
	*u = parsed
	return nil
}

// NewUUIDv4 generates a random RFC 4122 version 4 UUID using crypto/rand.
func NewUUIDv4() (UUID, error) {
	var u UUID
	if _, err := io.ReadFull(rand.Reader, u[:]); err != nil {
		return Zero, fmt.Errorf("read random bytes for UUIDv4: %w", err)
	}
	u[6] = (u[6] & 0x0f) | 0x40
	u[8] = (u[8] & 0x3f) | 0x80
	return u, nil
}

// NewUUIDv7 generates a single RFC 9562 monotonic version 7 UUID.
func NewUUIDv7() (UUID, error) {
	ids, err := NewBatchUUIDv7(1)
	if err != nil {
		return Zero, err
	}
	return ids[0], nil
}

// NewBatchUUIDv7 generates count RFC 9562 version 7 UUIDs with strictly increasing
// unsigned byte order (ids[i] < ids[i+1] for all 0 <= i < count-1).
//
// Bit layout: 48-bit unix_ts_ms | 4-bit version (7) | 12-bit monotonic rand_a |
// 2-bit variant (10) | 62-bit crypto-random rand_b.
func NewBatchUUIDv7(count int) ([]UUID, error) {
	if count < 0 {
		return nil, fmt.Errorf("UUIDv7 batch count must be non-negative (got %d)", count)
	}
	if count == 0 {
		return []UUID{}, nil
	}

	// Read 2 seed bytes for rand_a plus 8 random bytes per UUID for rand_b
	// outside the mutex so entropy generation never blocks concurrent callers.
	randBuf := make([]byte, 2+count*8)
	if _, err := io.ReadFull(rand.Reader, randBuf); err != nil {
		return nil, fmt.Errorf("read random bytes for UUIDv7 batch: %w", err)
	}

	seedRandA := (uint16(randBuf[0])<<8 | uint16(randBuf[1])) & 0x07FF
	nowMilli := time.Now().UnixMilli()
	var nowMs uint64
	if nowMilli > 0 {
		nowMs = uint64(nowMilli)
	}

	ids := make([]UUID, count)

	uuidV7Mu.Lock()
	for i := 0; i < count; i++ {
		if i == 0 && (!uuidV7State.initialized || nowMs > uuidV7State.lastTs) {
			uuidV7State.initialized = true
			uuidV7State.lastTs = nowMs
			uuidV7State.lastRandA = seedRandA
		} else if uuidV7State.lastRandA >= 0x0FFF {
			// RFC 9562 monotonic counter overflow: advance logical ms timestamp.
			uuidV7State.lastTs++
			uuidV7State.lastRandA = 0
		} else {
			uuidV7State.lastRandA++
		}

		ts := uuidV7State.lastTs
		randA := uuidV7State.lastRandA

		var u UUID
		u[0] = byte(ts >> 40)
		u[1] = byte(ts >> 32)
		u[2] = byte(ts >> 24)
		u[3] = byte(ts >> 16)
		u[4] = byte(ts >> 8)
		u[5] = byte(ts)
		u[6] = 0x70 | byte((randA>>8)&0x0F)
		u[7] = byte(randA)

		offset := 2 + i*8
		copy(u[8:16], randBuf[offset:offset+8])
		u[8] = (u[8] & 0x3F) | 0x80

		ids[i] = u
	}
	uuidV7Mu.Unlock()

	return ids, nil
}
