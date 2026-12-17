package query

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

const verifyBatch = 1000

type VerifyDeps struct {
	Entries     domain.EntryReader
	Archives    domain.ArchiveRepository
	Checkpoints domain.CheckpointRepository
	Settings    domain.SettingsRepository
	Clock       clock.Clock
}

type VerifyChainInput struct {
	Chain   domain.Chain
	FromSeq int64
	// ToSeq 0 verifies up to the head of the chain.
	ToSeq int64
}

type VerifyResult struct {
	Chain      domain.Chain
	FromSeq    int64
	ToSeq      int64
	Checked    int64
	Broken     *domain.Break
	Anchor     string
	Archive    *domain.Archive
	Checkpoint *domain.Checkpoint
}

// VerifyChain recomputes every hash of a range and checks every link (ADR 23 section 7). A range that starts before
// the hot part starts from the manifest of the archived month before it, which the answer points to.
type VerifyChain struct {
	deps VerifyDeps
}

func NewVerifyChain(deps VerifyDeps) *VerifyChain {
	return &VerifyChain{deps: deps}
}

func (uc *VerifyChain) Execute(ctx context.Context, in VerifyChainInput) (VerifyResult, error) {
	out := VerifyResult{Chain: in.Chain, FromSeq: max(in.FromSeq, 1)}
	head, err := uc.deps.Entries.ReadChainHead(ctx, in.Chain)
	if err != nil {
		return out, err
	}
	out.ToSeq = head.LastSeq
	if in.ToSeq > 0 && in.ToSeq < head.LastSeq {
		out.ToSeq = in.ToSeq
	}
	if head.LastSeq == 0 || out.FromSeq > out.ToSeq {
		out.Anchor = domain.AnchorGenesis
		return out, nil
	}
	anchor, err := uc.findAnchor(ctx, &out, head)
	if err != nil || out.Broken != nil || anchor == nil {
		return out, err
	}
	out.Anchor = anchor.Kind
	verifier := domain.NewChainVerifier(*anchor, out.FromSeq)
	next := out.FromSeq
	for next <= out.ToSeq {
		batch, readErr := uc.deps.Entries.ReadChainRange(ctx, in.Chain, next, out.ToSeq, verifyBatch)
		if readErr != nil {
			return out, readErr
		}
		if !verifier.Check(batch) || len(batch) < verifyBatch {
			break
		}
		next = batch[len(batch)-1].Seq + 1
	}
	verifier.CheckEnd(head, out.ToSeq)
	out.Checked, out.Broken = verifier.Checked(), verifier.Broken()
	out.Checkpoint, err = uc.deps.Checkpoints.FindCoveringCheckpoint(ctx, in.Chain, out.ToSeq)
	return out, err
}

// findAnchor answers the link the range starts from, or nil with out.Broken set when it is missing, or nil without a
// break when the whole hot part of the chain expired.
func (uc *VerifyChain) findAnchor(ctx context.Context, out *VerifyResult, head domain.ChainHead) (*domain.Anchor, error) {
	firstHot, ok, err := uc.deps.Entries.ReadFirstSeq(ctx, out.Chain)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, uc.explainEmptyChain(ctx, out, head)
	}
	if out.FromSeq > firstHot {
		prev, readErr := uc.deps.Entries.ReadChainRange(ctx, out.Chain, out.FromSeq-1, out.FromSeq-1, 1)
		if readErr != nil {
			return nil, readErr
		}
		if len(prev) == 0 {
			out.Broken = &domain.Break{Seq: out.FromSeq - 1, Reason: domain.ReasonGap}
			return nil, nil
		}
		return &domain.Anchor{Seq: prev[0].Seq, Hash: prev[0].RecordHash, Kind: domain.AnchorEntry}, nil
	}
	out.FromSeq = firstHot
	if firstHot == 1 {
		return &domain.Anchor{Hash: domain.GenesisHash, Kind: domain.AnchorGenesis}, nil
	}
	archive, err := uc.deps.Archives.FindArchiveEndingAt(ctx, out.Chain, firstHot-1)
	if err != nil {
		return nil, err
	}
	if archive != nil {
		out.Archive = archive
		return &domain.Anchor{Seq: archive.LastSeq, Hash: archive.LastHash, Kind: domain.AnchorArchive}, nil
	}
	if out.Chain == domain.ChainChange {
		out.Broken = &domain.Break{Seq: uc.findFirstMissing(ctx, firstHot), Reason: domain.ReasonGap}
		return nil, nil
	}
	return &domain.Anchor{Kind: domain.AnchorHot}, nil
}

// findFirstMissing is the first change seq that is neither archived nor in Postgres.
func (uc *VerifyChain) findFirstMissing(ctx context.Context, firstHot int64) int64 {
	last, err := uc.deps.Archives.ReadLastArchive(ctx, domain.ChainChange)
	if err != nil || last == nil || last.LastSeq >= firstHot {
		return 1
	}
	return last.LastSeq + 1
}

// explainEmptyChain accepts a chain with no entry left only when its last one is past the hot retention.
func (uc *VerifyChain) explainEmptyChain(ctx context.Context, out *VerifyResult, head domain.ChainHead) error {
	settings, err := uc.deps.Settings.ReadSettings(ctx)
	if err != nil {
		return err
	}
	if head.LastRecordedAt.Before(settings.HotCutoff(out.Chain, uc.deps.Clock.Now())) {
		out.Anchor, out.FromSeq = domain.AnchorHot, head.LastSeq+1
		return nil
	}
	out.Broken = &domain.Break{Seq: 1, Reason: domain.ReasonGap}
	return nil
}

type VerifyEntryResult struct {
	Entry  domain.Entry
	Broken *domain.Break
	Anchor string
}

// VerifyEntry recomputes the hash of one entry and checks its link to the entry before it.
type VerifyEntry struct {
	entries  domain.EntryReader
	archives domain.ArchiveRepository
}

func NewVerifyEntry(entries domain.EntryReader, archives domain.ArchiveRepository) *VerifyEntry {
	return &VerifyEntry{entries: entries, archives: archives}
}

func (uc *VerifyEntry) Execute(ctx context.Context, id ids.UUID) (VerifyEntryResult, error) {
	e, err := uc.entries.GetEntry(ctx, id)
	if err != nil {
		return VerifyEntryResult{}, err
	}
	out := VerifyEntryResult{Entry: e}
	anchor := domain.Anchor{Hash: domain.GenesisHash, Kind: domain.AnchorGenesis}
	if e.Seq > 1 {
		if anchor, err = uc.findPrevious(ctx, e); err != nil {
			return out, err
		}
	}
	out.Anchor = anchor.Kind
	if anchor.Kind == domain.AnchorHot && e.Chain == domain.ChainChange {
		out.Broken = &domain.Break{Seq: e.Seq - 1, Reason: domain.ReasonGap}
		return out, nil
	}
	out.Broken = domain.VerifyEntries(anchor, e.Seq, []domain.Entry{e})
	return out, nil
}

func (uc *VerifyEntry) findPrevious(ctx context.Context, e domain.Entry) (domain.Anchor, error) {
	prev, err := uc.entries.ReadChainRange(ctx, e.Chain, e.Seq-1, e.Seq-1, 1)
	if err != nil {
		return domain.Anchor{}, err
	}
	if len(prev) == 1 {
		return domain.Anchor{Seq: prev[0].Seq, Hash: prev[0].RecordHash, Kind: domain.AnchorEntry}, nil
	}
	archive, err := uc.archives.FindArchiveEndingAt(ctx, e.Chain, e.Seq-1)
	if err != nil {
		return domain.Anchor{}, err
	}
	if archive != nil {
		return domain.Anchor{Seq: archive.LastSeq, Hash: archive.LastHash, Kind: domain.AnchorArchive}, nil
	}
	return domain.Anchor{Kind: domain.AnchorHot}, nil
}
