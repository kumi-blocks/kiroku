package domain

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

var (
	testTenant = mustParseID("01990000-0000-7000-8000-00000000000a")
	testEvent  = mustParseID("01990000-0000-7000-8000-000000000001")
)

func mustParseID(s string) ids.UUID {
	id, err := ids.Parse(s)
	if err != nil {
		panic(err)
	}
	return id
}

func buildGoldenEntry() Entry {
	return Entry{
		TenantID: testTenant, Chain: ChainChange, Seq: 1, EventID: testEvent, Source: "kura", Kind: KindChange,
		Action: "kura.transaction.created", TargetType: "transaction", TargetID: "tx-1",
		Actor: Actor{ID: "user-1", Type: ActorUser, Label: "not hashed"}, Result: ResultSuccess,
		OccurredAt: time.Date(2026, 12, 1, 10, 0, 0, 123456000, time.UTC),
		RecordedAt: time.Date(2026, 12, 1, 10, 0, 1, 0, time.UTC),
		Details:    map[string]any{"amount": "10.50", "n": json.Number("1.50"), "note": "<a&b>"},
		DataHash:   ComputeDataHash([]byte(`{"id":"tx-1"}`)),
		PrevHash:   GenesisHash,
	}
}

func TestRecordHashMatchesTheGoldenVector(t *testing.T) {
	e := buildGoldenEntry()
	if e.DataHash != "493fdc7b7f846407850b5c5d5dc6cdf6208463a3c287a87a748760f3a70fb68f" {
		t.Fatalf("data hash = %s", e.DataHash)
	}
	got, err := ComputeRecordHash(e)
	if err != nil {
		t.Fatal(err)
	}
	if got != "5823fdf0d7939281d3a3e0bf779038fddd0f51894ff406e1af2ef1678f5ce686" {
		t.Fatalf("record hash = %s", got)
	}
}

func TestActorLabelIsNotHashed(t *testing.T) {
	a, b := buildGoldenEntry(), buildGoldenEntry()
	b.Actor.Label = ""
	ha, _ := ComputeRecordHash(a)
	hb, _ := ComputeRecordHash(b)
	if ha != hb {
		t.Fatal("the label changed the hash")
	}
}

func TestCanonicalJSON(t *testing.T) {
	cases := map[string]string{
		`{"b":1,"a":{"d":[1,2],"c":null}}`: `{"a":{"c":null,"d":[1,2]},"b":1}`,
		`{"x":1.50}`:                       `{"x":1.5}`,
		`{"x":1e3}`:                        `{"x":1000}`,
		`{"x":-0.000120}`:                  `{"x":-0.00012}`,
		`{"x":12345678901234567890123}`:    `{"x":12345678901234567890123}`,
		`{"s":"<a&b> é  "}`:                "{\"s\":\"<a&b> é  \"}",
		` [ true , false ] `:               `[true,false]`,
		`["a\"b\\c\n\u0001\/"]`:            `["a\"b\\c\n\u0001/"]`,
	}
	for in, want := range cases {
		got, err := CanonicalizeJSON([]byte(in))
		if err != nil {
			t.Errorf("%s: %v", in, err)
			continue
		}
		if string(got) != want {
			t.Errorf("%s: got %s, want %s", in, got, want)
		}
	}
}

func TestCanonicalJSONRefusesInvalidInput(t *testing.T) {
	for _, in := range []string{`{"a":1} {}`, `{"a":`, `{"x":1e-70}`} {
		if _, err := CanonicalizeJSON([]byte(in)); !errors.Is(err, ErrNotCanonical) {
			t.Errorf("%s: err = %v", in, err)
		}
	}
}

func TestFormatTimeAlwaysHasNineDigits(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	if got := FormatTime(at); got != "2026-01-02T02:04:05.000000000Z" {
		t.Fatalf("got %s", got)
	}
}

func TestBuildEntryLinksAfterTheHead(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 1500, time.UTC)
	first, err := BuildEntry(ids.NewV7(), testTenant, ChainHead{Chain: ChainChange}, Draft{Kind: KindChange, EventID: testEvent, OccurredAt: now}, now)
	if err != nil {
		t.Fatal(err)
	}
	if first.Seq != 1 || first.PrevHash != GenesisHash || first.RecordedAt.Nanosecond()%1000 != 0 {
		t.Fatalf("first = %+v", first)
	}
	head := ChainHead{Chain: ChainChange, LastSeq: 1, LastHash: first.RecordHash, LastRecordedAt: first.RecordedAt}
	second, err := BuildEntry(ids.NewV7(), testTenant, head, Draft{Kind: KindChange, EventID: testEvent}, now.Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if second.Seq != 2 || second.PrevHash != first.RecordHash || !second.RecordedAt.Equal(first.RecordedAt) {
		t.Fatalf("second = %+v", second)
	}
}
