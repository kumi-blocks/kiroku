package domain

const (
	ReasonHashMismatch = "hash_mismatch"
	ReasonBrokenLink   = "broken_link"
	ReasonGap          = "gap"
)

// Anchor is the link a verified range must start from: the genesis, the last hash of an archived month, or nothing
// known when the start of the hot part was purged without an archive.
type Anchor struct {
	Seq  int64
	Hash string
	Kind string
}

const (
	AnchorGenesis = "genesis"
	AnchorArchive = "archive"
	AnchorHot     = "hot_start"
	AnchorEntry   = "entry"
)

// Break is the first link of a range that does not hold.
type Break struct {
	Seq    int64
	Reason string
}

// ChainVerifier checks a chain in seq order, one batch at a time, carrying the last link between batches.
type ChainVerifier struct {
	expectSeq  int64
	expectHash string
	trustFirst bool
	checked    int64
	lastSeq    int64
	lastHash   string
	broken     *Break
}

// NewChainVerifier starts at anchor. Without one (zero Seq and empty Hash) the first entry's prev_hash is taken as
// it is: the part of the chain before it is gone and nothing records its last hash.
func NewChainVerifier(anchor Anchor, fromSeq int64) *ChainVerifier {
	v := &ChainVerifier{expectSeq: fromSeq}
	switch {
	case anchor.Hash != "":
		v.expectSeq, v.expectHash = anchor.Seq+1, anchor.Hash
	case fromSeq <= 1:
		v.expectSeq, v.expectHash = 1, GenesisHash
	default:
		v.trustFirst = true
	}
	return v
}

// Check consumes the next entries; it returns false once a break was found.
func (v *ChainVerifier) Check(entries []Entry) bool {
	for _, e := range entries {
		if v.broken != nil {
			return false
		}
		v.checkEntry(e)
	}
	return v.broken == nil
}

func (v *ChainVerifier) checkEntry(e Entry) {
	if v.trustFirst {
		v.trustFirst = false
		v.expectSeq, v.expectHash = e.Seq, e.PrevHash
	}
	if e.Seq != v.expectSeq {
		v.broken = &Break{Seq: v.expectSeq, Reason: ReasonGap}
		return
	}
	hash, err := ComputeRecordHash(e)
	if err != nil || hash != e.RecordHash {
		v.broken = &Break{Seq: e.Seq, Reason: ReasonHashMismatch}
		return
	}
	if e.PrevHash != v.expectHash {
		v.broken = &Break{Seq: e.Seq, Reason: ReasonBrokenLink}
		return
	}
	v.checked++
	v.lastSeq, v.lastHash = e.Seq, e.RecordHash
	v.expectSeq, v.expectHash = e.Seq+1, e.RecordHash
}

// CheckEnd compares the end of the range with the link that must follow it: the chain head when the range reaches it.
// A deleted last entry leaves no gap inside the range, only a head ahead of it.
func (v *ChainVerifier) CheckEnd(head ChainHead, toSeq int64) {
	if v.broken != nil || toSeq < head.LastSeq {
		return
	}
	switch {
	case v.lastSeq < head.LastSeq:
		v.broken = &Break{Seq: v.expectSeq, Reason: ReasonGap}
	case v.lastSeq == head.LastSeq && v.lastHash != head.LastHash:
		v.broken = &Break{Seq: v.lastSeq, Reason: ReasonBrokenLink}
	}
}

func (v *ChainVerifier) Broken() *Break { return v.broken }

func (v *ChainVerifier) Checked() int64 { return v.checked }

func (v *ChainVerifier) LastSeq() int64 { return v.lastSeq }

// VerifyEntries is the whole check over entries already in memory.
func VerifyEntries(anchor Anchor, fromSeq int64, entries []Entry) *Break {
	v := NewChainVerifier(anchor, fromSeq)
	v.Check(entries)
	return v.Broken()
}
