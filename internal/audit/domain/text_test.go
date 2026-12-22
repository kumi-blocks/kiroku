package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func TestCleanTextIsStorableAndKeepsLongTextsApart(t *testing.T) {
	for name, tc := range map[string]struct{ text, want string }{
		"plain":         {"/kura/v1/accounts/ção", "/kura/v1/accounts/ção"},
		"line break":    {"first\nsecond", "first\nsecond"},
		"nul":           {"a\x00b", "a\uFFFDb"},
		"invalid utf-8": {"a\xffb", "a\uFFFDb"},
	} {
		if got := cleanText(tc.text, 64); got != tc.want {
			t.Errorf("%s: %q, want %q", name, got, tc.want)
		}
	}
	long := strings.Repeat("あ", 1000)
	one, other := cleanText(long+"1", 64), cleanText(long+"2", 64)
	if len(one) > 64 || !utf8.ValidString(one) || one == other || !strings.HasPrefix(one, "ああ") {
		t.Fatalf("cut texts = %q and %q", one, other)
	}
	if again := cleanText(one, 64); again != one {
		t.Fatalf("cleaned twice: %q", again)
	}
}

func TestBuildEntryHashesWhatTheTableStores(t *testing.T) {
	hostile := "\x00\xff" + strings.Repeat("x", 9000)
	e, err := BuildEntry(ids.NewV7(), testTenant, ChainHead{Chain: ChainChange}, Draft{
		EventID: ids.NewV7(), Source: hostile, Kind: KindChange, Action: hostile, TargetType: hostile, TargetID: hostile,
		Actor: Actor{ID: hostile, Type: hostile, Label: hostile}, Result: ResultSuccess, ErrorCode: hostile, ClientIP: hostile, TraceID: hostile,
		OccurredAt: time.Now(), DataHash: ComputeDataHash(nil),
		Details: map[string]any{"a\x00": "b\x00", "n": json.Number("12345678901234567890"), "raw": json.RawMessage(`{"k":["\u0000",1.50]}`)},
	}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"source": e.Source, "action": e.Action, "target_type": e.TargetType, "target_id": e.TargetID, "actor_id": e.Actor.ID,
		"actor_type": e.Actor.Type, "label": e.Actor.Label, "error_code": e.ErrorCode, "client_ip": e.ClientIP, "trace_id": e.TraceID,
	} {
		if !utf8.ValidString(text) || strings.Contains(text, "\x00") || len(text) > maxLabelBytes {
			t.Errorf("%s = %d bytes, %.20q", name, len(text), text)
		}
	}
	if indexed := len(e.TargetType) + len(e.TargetID); indexed > 2000 {
		t.Errorf("%d bytes in the target index", indexed)
	}
	details, err := BuildCanonicalJSON(e.Details)
	if want := `{"a�":"b�","n":12345678901234567890,"raw":{"k":["�",1.5]}}`; err != nil || string(details) != want {
		t.Fatalf("details = %s, %v", details, err)
	}
	if hash, err := ComputeRecordHash(e); err != nil || hash != e.RecordHash {
		t.Fatalf("hash = %s, %v", hash, err)
	}
}

func TestSnapshotOfAPayloadWithNUL(t *testing.T) {
	s, ok := BuildSnapshot([]byte(`{"status":"a\u0000b","amounts":{"k\u0000":1.0}}`), FindFieldPolicy("kura", "transaction"), make([]byte, SaltSize))
	if !ok || string(s.Values["status"]) != `"a�b"` || string(s.Values["amounts"]) != `{"k�":1}` {
		t.Fatalf("snapshot = %v %s", ok, s.Values)
	}
}
