//go:build integration

package integration

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/httpapi"
	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
)

// TestCheckpointVerifiesWithThePublishedKey signs yesterday's head with a local key of the kiroku-checkpoint ring
// and checks the JWS with nothing but the JWK Set the API publishes.
func TestCheckpointVerifiesWithThePublishedKey(t *testing.T) {
	keyDir := t.TempDir()
	writeSigningKey(t, filepath.Join(keyDir, domain.CheckpointRing))
	lookup := func(name string) (string, bool) {
		value, ok := map[string]string{"KEYS_PROVIDER": "local", "KEYS_LOCAL_DIR": keyDir}[name]
		return value, ok
	}
	signer, err := bootstrap.OpenCheckpointSigner(context.Background(), domain.CheckpointRing, lookup)
	if err != nil {
		t.Fatal(err)
	}
	k := startKiroku(t, options{signer: signer})
	tenant := newTenant()
	entries := k.recordChanges(tenant, clock.NewFake(time.Now().Add(-24*time.Hour)), 3, time.Minute)
	k.recordChanges(tenant, newFakeNow(), 1, time.Second)

	store := k.store()
	sign := command.NewSignCheckpoints(command.SignCheckpointsDeps{
		UnitOfWork: store, Checkpoints: store, Entries: store, Signer: signer, Clock: clock.System(), Logger: slog.New(slog.DiscardHandler),
	})
	ctx := tenancy.WithTenant(context.Background(), tenant)
	for range 2 {
		if err = sign.Execute(ctx); err != nil {
			t.Fatal(err)
		}
	}
	var list httpapi.CheckpointList
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/checkpoints?chain=change", nil, http.StatusOK, &list)
	if len(list.Data) != 1 {
		t.Fatalf("checkpoints = %+v, want one for the day", list.Data)
	}
	checkpoint := list.Data[0]
	if checkpoint.Seq != 3 || checkpoint.RecordHash != entries[2].RecordHash || !checkpoint.At.Equal(domain.CheckpointDay(time.Now())) {
		t.Fatalf("checkpoint = %+v", checkpoint)
	}
	payload := verifyJWS(t, checkpoint.Signature, k.readSigningKey(tenant, checkpoint.KeyID))
	if payload["record_hash"] != entries[2].RecordHash || payload["tenant_id"] != tenant.ID.String() || payload["chain"] != "change" {
		t.Fatalf("signed payload = %v", payload)
	}
	if result := k.verify(tenant, domain.ChainChange); result.Checkpoint == nil || result.Checkpoint.Seq != 3 {
		t.Fatalf("verify names no checkpoint: %+v", result)
	}
	var published int
	queryAdmin(t, &published, "SELECT count(*) FROM kiroku_kiroku.outbox WHERE tenant_id = $1 AND event_type = $2", tenant.ID, domain.CheckpointSignedType)
	if published != 1 {
		t.Fatalf("%d checkpoint events in the outbox, want 1", published)
	}
}

func (k *kiroku) readSigningKey(tenant tenancy.Tenant, kid string) httpapi.JWK {
	k.t.Helper()
	var keys httpapi.JWKSet
	k.callJSON(tenant, http.MethodGet, "/kiroku/v1/checkpoints/keys", nil, http.StatusOK, &keys)
	if len(keys.Keys) != 1 || keys.Keys[0].KeyID != kid {
		k.t.Fatalf("keys = %+v", keys)
	}
	return keys.Keys[0]
}

func writeSigningKey(t *testing.T, ringDir string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.MkdirAll(ringDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(ringDir, "v1.pem"), pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// verifyJWS checks a compact ES256 JWS as RFC 7515 asks and returns its payload.
func verifyJWS(t *testing.T, jws string, jwk httpapi.JWK) map[string]any {
	t.Helper()
	parts := strings.Split(jws, ".")
	if len(parts) != 3 {
		t.Fatalf("jws has %d parts", len(parts))
	}
	enc := base64.RawURLEncoding
	var header map[string]string
	rawHeader, err := enc.DecodeString(parts[0])
	if err != nil || json.Unmarshal(rawHeader, &header) != nil || header["alg"] != "ES256" || header["kid"] != jwk.KeyID {
		t.Fatalf("header = %s", rawHeader)
	}
	x, errX := enc.DecodeString(jwk.X)
	y, errY := enc.DecodeString(jwk.Y)
	signature, errS := enc.DecodeString(parts[2])
	if errX != nil || errY != nil || errS != nil || len(signature) != 64 {
		t.Fatalf("jwk or signature undecodable")
	}
	pub, err := ecdsa.ParseUncompressedPublicKey(elliptic.P256(), append(append([]byte{4}, x...), y...))
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	r, s := new(big.Int).SetBytes(signature[:32]), new(big.Int).SetBytes(signature[32:])
	if !ecdsa.Verify(pub, digest[:], r, s) {
		t.Fatal("the signature does not verify with the published key")
	}
	rawPayload, err := enc.DecodeString(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err = json.Unmarshal(rawPayload, &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}
