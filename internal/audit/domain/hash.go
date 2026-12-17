package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"strings"
	"time"
)

const (
	hashPrefix = "kiroku.v1\n"
	// maxDecimalPlaces bounds the search for the exact decimal of a number; JSON from the products never needs more.
	maxDecimalPlaces = 64
	timeLayout       = "2006-01-02T15:04:05.000000000Z"
)

// GenesisHash is the prev_hash of the first entry of a chain.
var GenesisHash = strings.Repeat("0", 64)

var ErrNotCanonical = errors.New("canonical json")

// ComputeRecordHash is SHA-256("kiroku.v1\n" ‖ prev_hash ‖ "\n" ‖ canonical JSON ‖ "\n" ‖ data_hash) in hex (ADR 23
// section 7).
func ComputeRecordHash(e Entry) (string, error) {
	canonical, err := BuildCanonicalRecord(e)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(hashPrefix))
	h.Write([]byte(e.PrevHash))
	h.Write([]byte{'\n'})
	h.Write(canonical)
	h.Write([]byte{'\n'})
	h.Write([]byte(e.DataHash))
	return hex.EncodeToString(h.Sum(nil)), nil
}

// BuildCanonicalRecord is the canonical JSON of the hashed fields of an entry.
func BuildCanonicalRecord(e Entry) ([]byte, error) {
	details := e.Details
	if details == nil {
		details = map[string]any{}
	}
	return BuildCanonicalJSON(map[string]any{
		"tenant_id":   e.TenantID.String(),
		"chain":       string(e.Chain),
		"seq":         e.Seq,
		"event_id":    e.EventID.String(),
		"source":      e.Source,
		"kind":        string(e.Kind),
		"action":      e.Action,
		"target_type": e.TargetType,
		"target_id":   e.TargetID,
		"actor_id":    e.Actor.ID,
		"actor_type":  e.Actor.Type,
		"result":      e.Result,
		"error_code":  e.ErrorCode,
		"client_ip":   e.ClientIP,
		"trace_id":    e.TraceID,
		"occurred_at": FormatTime(e.OccurredAt),
		"recorded_at": FormatTime(e.RecordedAt),
		"details":     details,
	})
}

// FormatTime is RFC 3339 in UTC with nine fraction digits, always.
func FormatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func ComputeDataHash(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// BuildCanonicalJSON writes v with the object keys sorted, no insignificant space, no HTML escaping and every number
// as its exact decimal without exponent or trailing zeros. Postgres jsonb keeps the same value, so the JSON read back
// from a row gives the same bytes.
func BuildCanonicalJSON(v any) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	return CanonicalizeJSON(raw)
}

// CanonicalizeJSON rewrites a JSON document in the canonical form of BuildCanonicalJSON.
func CanonicalizeJSON(raw []byte) ([]byte, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotCanonical, err)
	}
	if dec.More() {
		return nil, fmt.Errorf("%w: trailing data", ErrNotCanonical)
	}
	var buf bytes.Buffer
	if err := writeCanonical(&buf, value); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func writeCanonical(buf *bytes.Buffer, value any) error {
	switch v := value.(type) {
	case nil:
		buf.WriteString("null")
	case bool:
		if v {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case json.Number:
		n, err := formatNumber(v)
		if err != nil {
			return err
		}
		buf.WriteString(n)
	case string:
		return writeString(buf, v)
	case []any:
		buf.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				buf.WriteByte(',')
			}
			if err := writeCanonical(buf, item); err != nil {
				return err
			}
		}
		buf.WriteByte(']')
	case map[string]any:
		return writeObject(buf, v)
	default:
		return fmt.Errorf("%w: unexpected %T", ErrNotCanonical, value)
	}
	return nil
}

func writeObject(buf *bytes.Buffer, v map[string]any) error {
	keys := make([]string, 0, len(v))
	for k := range v {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	buf.WriteByte('{')
	for i, k := range keys {
		if i > 0 {
			buf.WriteByte(',')
		}
		if err := writeString(buf, k); err != nil {
			return err
		}
		buf.WriteByte(':')
		if err := writeCanonical(buf, v[k]); err != nil {
			return err
		}
	}
	buf.WriteByte('}')
	return nil
}

// writeString escapes only what JSON requires, as RFC 8785 does: the quote, the backslash and the control characters.
func writeString(buf *bytes.Buffer, s string) error {
	const hexDigits = "0123456789abcdef"
	buf.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"' || r == '\\':
			buf.WriteByte('\\')
			buf.WriteRune(r)
		case r == '\b':
			buf.WriteString(`\b`)
		case r == '\f':
			buf.WriteString(`\f`)
		case r == '\n':
			buf.WriteString(`\n`)
		case r == '\r':
			buf.WriteString(`\r`)
		case r == '\t':
			buf.WriteString(`\t`)
		case r < 0x20:
			buf.WriteString(`\u00`)
			buf.WriteByte(hexDigits[r>>4])
			buf.WriteByte(hexDigits[r&0xf])
		default:
			buf.WriteRune(r)
		}
	}
	buf.WriteByte('"')
	return nil
}

func formatNumber(n json.Number) (string, error) {
	r, ok := new(big.Rat).SetString(n.String())
	if !ok {
		return "", fmt.Errorf("%w: number %q", ErrNotCanonical, n)
	}
	if r.IsInt() {
		return r.Num().String(), nil
	}
	scaled := new(big.Rat).Set(r)
	ten := big.NewRat(10, 1)
	for places := 1; places <= maxDecimalPlaces; places++ {
		scaled.Mul(scaled, ten)
		if scaled.IsInt() {
			return r.FloatString(places), nil
		}
	}
	return "", fmt.Errorf("%w: number %q has more than %d decimal places", ErrNotCanonical, n, maxDecimalPlaces)
}
