package protocol

import (
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"math"
)

// Timestamp represents nanoseconds since epoch in [0, math.MaxInt64].
type Timestamp uint64

// MaxTimestamp is the upper bound accepted by Convex timestamps.
const MaxTimestamp = Timestamp(math.MaxInt64)

// NewTimestamp constructs a validated Timestamp from uint64.
func NewTimestamp(v uint64) (Timestamp, error) {
	if v > uint64(MaxTimestamp) {
		return 0, fmt.Errorf("convex: timestamp %d overflow i64", v)
	}
	return Timestamp(v), nil
}

// TimestampFromInt64 constructs a validated Timestamp from int64.
func TimestampFromInt64(v int64) (Timestamp, error) {
	if v < 0 {
		return 0, fmt.Errorf("convex: timestamp %d cannot be negative", v)
	}
	return Timestamp(uint64(v)), nil
}

// EncodeBase64 encodes ts as an 8-byte little-endian standard base64 string.
func (ts Timestamp) EncodeBase64() (string, error) {
	if ts > MaxTimestamp {
		return "", fmt.Errorf("convex: timestamp %d overflow i64", ts)
	}
	var raw [8]byte
	binary.LittleEndian.PutUint64(raw[:], uint64(ts))
	return base64.StdEncoding.EncodeToString(raw[:]), nil
}

// DecodeTimestampBase64 decodes an 8-byte little-endian base64 timestamp.
func DecodeTimestampBase64(s string) (Timestamp, error) {
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return 0, fmt.Errorf("convex: invalid timestamp base64: %w", err)
	}
	if len(b) != 8 {
		return 0, fmt.Errorf("convex: timestamp must be 8 bytes, got %d", len(b))
	}
	return NewTimestamp(binary.LittleEndian.Uint64(b))
}
