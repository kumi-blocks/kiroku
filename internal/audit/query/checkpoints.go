package query

import (
	"context"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type ListCheckpoints struct {
	checkpoints domain.CheckpointRepository
}

func NewListCheckpoints(checkpoints domain.CheckpointRepository) *ListCheckpoints {
	return &ListCheckpoints{checkpoints: checkpoints}
}

type CheckpointPage struct {
	Checkpoints []domain.Checkpoint
	HasMore     bool
}

func (uc *ListCheckpoints) Execute(ctx context.Context, chain domain.Chain, afterSeq int64, limit int) (CheckpointPage, error) {
	found, err := uc.checkpoints.ListCheckpoints(ctx, chain, afterSeq, limit+1)
	if err != nil {
		return CheckpointPage{}, err
	}
	if len(found) > limit {
		return CheckpointPage{Checkpoints: found[:limit], HasMore: true}, nil
	}
	return CheckpointPage{Checkpoints: found}, nil
}

// ListSigningKeys answers the public keys of the checkpoint ring; without a key port there is none.
type ListSigningKeys struct {
	signer domain.CheckpointSigner
}

func NewListSigningKeys(signer domain.CheckpointSigner) *ListSigningKeys {
	return &ListSigningKeys{signer: signer}
}

func (uc *ListSigningKeys) Execute(ctx context.Context) ([]domain.SigningKey, error) {
	if uc.signer == nil {
		return []domain.SigningKey{}, nil
	}
	return uc.signer.ListKeys(ctx)
}
