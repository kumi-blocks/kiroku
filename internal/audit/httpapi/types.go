package httpapi

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"encoding/base64"
	"time"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/query"
)

type Page struct {
	NextCursor string `json:"next_cursor,omitempty" doc:"Present when has_more is true"`
	HasMore    bool   `json:"has_more"`
}

type EntryList struct {
	Data []domain.EntryDocument `json:"data"`
	Page Page                   `json:"page"`
}

type VerifyRequest struct {
	Chain   string `json:"chain" enum:"change,access" doc:"The chain to verify"`
	FromSeq int64  `json:"from_seq,omitempty" minimum:"1" doc:"First seq of the range; 1 when absent"`
	ToSeq   int64  `json:"to_seq,omitempty" minimum:"1" doc:"Last seq of the range; the head of the chain when absent"`
}

type Break struct {
	Seq    int64  `json:"seq" doc:"The first seq that does not hold"`
	Reason string `json:"reason" enum:"hash_mismatch,broken_link,gap" doc:"hash_mismatch: the entry changed; broken_link: its prev_hash is not the hash before it; gap: an entry is missing"`
}

type ArchiveRef struct {
	Month       string `json:"month" doc:"yyyy-mm"`
	FirstSeq    int64  `json:"first_seq"`
	LastSeq     int64  `json:"last_seq"`
	LastHash    string `json:"last_hash"`
	ManifestKey string `json:"manifest" doc:"Object key of the manifest in the archive bucket"`
}

type VerifyResult struct {
	OK         bool                       `json:"ok"`
	Chain      string                     `json:"chain" enum:"change,access"`
	FromSeq    int64                      `json:"from_seq"`
	ToSeq      int64                      `json:"to_seq"`
	Checked    int64                      `json:"checked" doc:"Entries whose hash and link were checked"`
	Anchor     string                     `json:"anchor" enum:"genesis,archive,hot_start,entry" doc:"What the first entry was linked to: the genesis, an archived month, the entry before the range, or nothing known (the older entries expired without an archive)"`
	Broken     *Break                     `json:"broken,omitempty"`
	Archive    *ArchiveRef                `json:"archive,omitempty" doc:"The archived month the range starts after, when it starts before the hot part"`
	Checkpoint *domain.CheckpointDocument `json:"checkpoint,omitempty" doc:"The nearest signed checkpoint covering the end of the range"`
}

type EntryVerification struct {
	OK      bool   `json:"ok"`
	EntryID string `json:"entry_id" format:"uuid"`
	Chain   string `json:"chain" enum:"change,access"`
	Seq     int64  `json:"seq"`
	Anchor  string `json:"anchor" enum:"genesis,archive,hot_start,entry"`
	Broken  *Break `json:"broken,omitempty"`
}

type CheckpointList struct {
	Data []domain.CheckpointDocument `json:"data"`
	Page Page                        `json:"page"`
}

type JWK struct {
	KeyType   string `json:"kty" enum:"EC"`
	Curve     string `json:"crv" enum:"P-256"`
	X         string `json:"x"`
	Y         string `json:"y"`
	KeyID     string `json:"kid"`
	Algorithm string `json:"alg" enum:"ES256"`
	Use       string `json:"use" enum:"sig"`
}

type JWKSet struct {
	Keys []JWK `json:"keys"`
}

type ExportRequest struct {
	Format     string     `json:"format" enum:"csv,ndjson"`
	From       *time.Time `json:"from,omitempty" doc:"Entries recorded at or after"`
	To         *time.Time `json:"to,omitempty" doc:"Entries recorded before"`
	Source     string     `json:"source,omitempty" maxLength:"64"`
	Kind       string     `json:"kind,omitempty" enum:"change,access"`
	Actor      string     `json:"actor,omitempty" maxLength:"255" doc:"Actor id"`
	Action     string     `json:"action,omitempty" maxLength:"255"`
	TargetType string     `json:"target_type,omitempty" maxLength:"255"`
	TargetID   string     `json:"target_id,omitempty" maxLength:"255"`
	Result     string     `json:"result,omitempty" enum:"success,failure"`
}

type Export struct {
	ID          string     `json:"id" format:"uuid"`
	Format      string     `json:"format" enum:"csv,ndjson"`
	Status      string     `json:"status" enum:"pending,ready,failed,expired"`
	EntryCount  int64      `json:"entry_count"`
	SizeBytes   int64      `json:"size_bytes"`
	Error       string     `json:"error,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	CompletedAt *time.Time `json:"completed_at,omitempty"`
	ExpiresAt   time.Time  `json:"expires_at"`
}

type Settings struct {
	AccessReads   string     `json:"access_reads" enum:"sensitive,all,none" doc:"Which successful reads go to the trail: of sensitive routes, all of them, or none. Denials always do."`
	StreamKinds   []string   `json:"stream_kinds" doc:"Kinds of entry also published on kiroku.entry.v1"`
	ChangeHotDays int        `json:"change_hot_days"`
	AccessHotDays int        `json:"access_hot_days"`
	ArchiveYears  int        `json:"archive_years"`
	Version       int64      `json:"version" doc:"0 while the tenant never changed the defaults"`
	UpdatedAt     *time.Time `json:"updated_at,omitempty"`
}

type UpdateSettingsRequest struct {
	AccessReads   *string  `json:"access_reads,omitempty" enum:"sensitive,all,none"`
	StreamKinds   []string `json:"stream_kinds,omitempty" maxItems:"2" enum:"change,access"`
	ChangeHotDays *int     `json:"change_hot_days,omitempty" minimum:"30" maximum:"3650"`
	AccessHotDays *int     `json:"access_hot_days,omitempty" minimum:"1" maximum:"395"`
	ArchiveYears  *int     `json:"archive_years,omitempty" minimum:"1" maximum:"10"`
}

func toVerifyResult(r query.VerifyResult) VerifyResult {
	out := VerifyResult{OK: r.Broken == nil, Chain: string(r.Chain), FromSeq: r.FromSeq, ToSeq: r.ToSeq, Checked: r.Checked, Anchor: r.Anchor}
	if r.Broken != nil {
		out.Broken = &Break{Seq: r.Broken.Seq, Reason: r.Broken.Reason}
	}
	if r.Archive != nil {
		out.Archive = &ArchiveRef{Month: domain.FormatMonth(r.Archive.Month), FirstSeq: r.Archive.FirstSeq, LastSeq: r.Archive.LastSeq,
			LastHash: r.Archive.LastHash, ManifestKey: r.Archive.ManifestKey}
	}
	if r.Checkpoint != nil {
		doc := domain.ToCheckpointDocument(*r.Checkpoint)
		out.Checkpoint = &doc
	}
	if out.Anchor == "" {
		out.Anchor = domain.AnchorGenesis
	}
	return out
}

func toExport(e domain.Export) Export {
	return Export{ID: e.ID.String(), Format: e.Format, Status: e.Status, EntryCount: e.Count, SizeBytes: e.Size, Error: e.Error,
		CreatedAt: e.CreatedAt, CompletedAt: e.CompletedAt, ExpiresAt: e.ExpiresAt}
}

func toSettings(s domain.Settings) Settings {
	out := Settings{AccessReads: s.AccessReads, StreamKinds: make([]string, 0, len(s.StreamKinds)), ChangeHotDays: s.ChangeHotDays,
		AccessHotDays: s.AccessHotDays, ArchiveYears: s.ArchiveYears, Version: s.Version}
	for _, k := range s.StreamKinds {
		out.StreamKinds = append(out.StreamKinds, string(k))
	}
	if !s.UpdatedAt.IsZero() {
		updated := s.UpdatedAt
		out.UpdatedAt = &updated
	}
	return out
}

// toJWK writes a P-256 public key as RFC 7517 asks; the checkpoint ring holds nothing else.
func toJWK(k domain.SigningKey) (JWK, bool) {
	pub, ok := k.PublicKey.(*ecdsa.PublicKey)
	if !ok || pub.Curve != elliptic.P256() {
		return JWK{}, false
	}
	point, err := pub.ECDH()
	if err != nil {
		return JWK{}, false
	}
	raw := point.Bytes()
	enc := base64.RawURLEncoding
	return JWK{KeyType: "EC", Curve: "P-256", X: enc.EncodeToString(raw[1:33]), Y: enc.EncodeToString(raw[33:65]),
		KeyID: k.KeyID, Algorithm: domain.CheckpointAlgorithm, Use: "sig"}, true
}
