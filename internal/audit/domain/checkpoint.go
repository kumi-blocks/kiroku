package domain

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

const (
	CheckpointRing      = "kiroku-checkpoint"
	CheckpointAlgorithm = "ES256"
)

// Checkpoint is the signed head of a chain at 00:00 UTC of a day (ADR 23 section 9).
type Checkpoint struct {
	ID         ids.UUID
	TenantID   ids.UUID
	Chain      Chain
	Seq        int64
	RecordHash string
	At         time.Time
	KeyID      string
	Signature  string
	CreatedAt  time.Time
}

// BuildCheckpointPayload is the canonical JSON that is signed.
func BuildCheckpointPayload(c Checkpoint) ([]byte, error) {
	return BuildCanonicalJSON(map[string]any{
		"tenant_id":   c.TenantID.String(),
		"chain":       string(c.Chain),
		"seq":         c.Seq,
		"record_hash": c.RecordHash,
		"at":          FormatTime(c.At),
	})
}

var b64 = base64.RawURLEncoding

// BuildSigningInput is the JWS signing input, base64url(header) "." base64url(payload).
func BuildSigningInput(kid string, payload []byte) (string, error) {
	header, err := json.Marshal(map[string]string{"alg": CheckpointAlgorithm, "kid": kid, "typ": "kiroku-checkpoint"})
	if err != nil {
		return "", fmt.Errorf("checkpoint header: %w", err)
	}
	return b64.EncodeToString(header) + "." + b64.EncodeToString(payload), nil
}

// BuildCompactJWS appends the raw ES256 signature (r ‖ s) to the signing input.
func BuildCompactJWS(signingInput string, signature []byte) string {
	return signingInput + "." + b64.EncodeToString(signature)
}

// CheckpointDay is the 00:00 UTC that closes the day before now.
func CheckpointDay(now time.Time) time.Time {
	return now.UTC().Truncate(day)
}
