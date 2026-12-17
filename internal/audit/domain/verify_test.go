package domain

import (
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

func buildTestChain(t *testing.T, n int) []Entry {
	t.Helper()
	head := ChainHead{Chain: ChainChange}
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	out := make([]Entry, 0, n)
	for i := range n {
		e, err := BuildEntry(ids.NewV7(), testTenant, head, Draft{Kind: KindChange, EventID: ids.NewV7(), Action: "a", Details: map[string]any{"i": i}}, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
		head = ChainHead{Chain: ChainChange, LastSeq: e.Seq, LastHash: e.RecordHash, LastRecordedAt: e.RecordedAt}
	}
	return out
}

func TestVerifyEntries(t *testing.T) {
	genesis := Anchor{Kind: AnchorGenesis}
	cases := []struct {
		name   string
		mutate func([]Entry) []Entry
		want   *Break
	}{
		{"ok", func(c []Entry) []Entry { return c }, nil},
		{"tampered", func(c []Entry) []Entry { c[2].Action = "other"; return c }, &Break{Seq: 3, Reason: ReasonHashMismatch}},
		{"gap", func(c []Entry) []Entry { return append(c[:2:2], c[3:]...) }, &Break{Seq: 3, Reason: ReasonGap}},
		{"broken link", func(c []Entry) []Entry {
			c[3].PrevHash = GenesisHash
			c[3].RecordHash, _ = ComputeRecordHash(c[3])
			return c
		}, &Break{Seq: 4, Reason: ReasonBrokenLink}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := VerifyEntries(genesis, 1, tc.mutate(buildTestChain(t, 5)))
			if (got == nil) != (tc.want == nil) || (got != nil && *got != *tc.want) {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestVerifyStartsFromAnAnchor(t *testing.T) {
	chain := buildTestChain(t, 5)
	anchor := Anchor{Seq: 2, Hash: chain[1].RecordHash, Kind: AnchorArchive}
	if b := VerifyEntries(anchor, 3, chain[2:]); b != nil {
		t.Fatalf("break %+v", b)
	}
	wrong := Anchor{Seq: 2, Hash: GenesisHash, Kind: AnchorArchive}
	if b := VerifyEntries(wrong, 3, chain[2:]); b == nil || b.Reason != ReasonBrokenLink || b.Seq != 3 {
		t.Fatalf("break %+v", b)
	}
}

func TestCheckEndFindsADeletedTail(t *testing.T) {
	chain := buildTestChain(t, 4)
	last := chain[3]
	head := ChainHead{Chain: ChainChange, LastSeq: last.Seq, LastHash: last.RecordHash}
	v := NewChainVerifier(Anchor{}, 1)
	v.Check(chain[:3])
	v.CheckEnd(head, head.LastSeq)
	if b := v.Broken(); b == nil || b.Seq != 4 || b.Reason != ReasonGap {
		t.Fatalf("break %+v", b)
	}
	v = NewChainVerifier(Anchor{}, 1)
	v.Check(chain)
	v.CheckEnd(head, head.LastSeq)
	if v.Broken() != nil || v.Checked() != 4 {
		t.Fatalf("break %+v checked %d", v.Broken(), v.Checked())
	}
}
