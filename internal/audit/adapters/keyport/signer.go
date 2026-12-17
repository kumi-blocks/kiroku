package keyport

import (
	"context"
	"fmt"
	"sync"

	"github.com/kumi-blocks/libs/kumi-keys/go/keys"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// Signer signs checkpoints with the newest key of the kiroku-checkpoint ring of the key port (ADR 22, ADR 23
// section 9).
type Signer struct {
	signer keys.Signer
	ring   string

	mu      sync.Mutex
	ensured bool
}

var _ domain.CheckpointSigner = (*Signer)(nil)

func NewSigner(signer keys.Signer, ring string) *Signer {
	if ring == "" {
		ring = domain.CheckpointRing
	}
	return &Signer{signer: signer, ring: ring}
}

// EnsureRing creates the ring on providers that can, or checks the one there holds ES256 keys; a failure is tried
// again on the next call.
func (s *Signer) EnsureRing(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ensured {
		return nil
	}
	if err := s.signer.EnsureRing(ctx, s.ring, keys.ES256); err != nil {
		return err
	}
	s.ensured = true
	return nil
}

func (s *Signer) SignCheckpoint(ctx context.Context, payload []byte) (string, string, error) {
	if err := s.EnsureRing(ctx); err != nil {
		return "", "", fmt.Errorf("keyport: ring %s: %w", s.ring, err)
	}
	versions, err := s.signer.ListVersions(ctx, s.ring)
	if err != nil {
		return "", "", fmt.Errorf("keyport: list %s: %w", s.ring, err)
	}
	if len(versions) == 0 {
		return "", "", fmt.Errorf("keyport: ring %s has no key", s.ring)
	}
	newest := versions[len(versions)-1]
	input, err := domain.BuildSigningInput(newest.KID, payload)
	if err != nil {
		return "", "", err
	}
	signature, err := s.signer.Sign(ctx, s.ring, newest.KID, []byte(input))
	if err != nil {
		return "", "", fmt.Errorf("keyport: sign with %s: %w", newest.KID, err)
	}
	return newest.KID, domain.BuildCompactJWS(input, signature), nil
}

func (s *Signer) ListKeys(ctx context.Context) ([]domain.SigningKey, error) {
	if err := s.EnsureRing(ctx); err != nil {
		return nil, fmt.Errorf("keyport: ring %s: %w", s.ring, err)
	}
	versions, err := s.signer.ListVersions(ctx, s.ring)
	if err != nil {
		return nil, fmt.Errorf("keyport: list %s: %w", s.ring, err)
	}
	out := make([]domain.SigningKey, 0, len(versions))
	for _, v := range versions {
		out = append(out, domain.SigningKey{KeyID: v.KID, Algorithm: string(v.Algorithm), PublicKey: v.PublicKey})
	}
	return out, nil
}
