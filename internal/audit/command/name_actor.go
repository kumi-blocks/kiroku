package command

import (
	"context"
	"fmt"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-events/go/actorfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// NameActor keeps what the identity provider says about the name of an actor (ADR 27). It never touches a chain: the
// entries take the name when they are read.
type NameActor struct {
	uow    domain.UnitOfWork
	labels domain.LabelRepository
	clock  clock.Clock
}

func NewNameActor(uow domain.UnitOfWork, labels domain.LabelRepository, clk clock.Clock) *NameActor {
	return &NameActor{uow: uow, labels: labels, clock: clk}
}

func (uc *NameActor) Execute(ctx context.Context, event cloudevent.Event) error {
	name, err := cloudevent.ParseType(event.Type)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidFact, err)
	}
	if name.Aggregate != actorfact.Aggregate || name.Major != actorfact.Major {
		return fmt.Errorf("%w: %s is not a directory fact", ErrInvalidFact, event.Type)
	}
	switch name.Fact {
	case actorfact.FactLabeled:
		return uc.saveName(ctx, event)
	case actorfact.FactForgotten:
		return uc.forget(ctx, event)
	case actorfact.FactRemoved:
		// The key left the topic because its tenant is being erased, which erases the names here too (ADR 44).
		return nil
	default:
		return fmt.Errorf("%w: unknown directory fact %s", ErrInvalidFact, event.Type)
	}
}

func (uc *NameActor) saveName(ctx context.Context, event cloudevent.Event) error {
	fact, err := actorfact.ParseLabeled(event)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidFact, err)
	}
	name := domain.BuildDirectoryName(fact.ActorID, fact.Label, fact.OccurredAt)
	return uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		return uc.labels.SaveDirectoryName(ctx, name, uc.clock.Now())
	})
}

func (uc *NameActor) forget(ctx context.Context, event cloudevent.Event) error {
	fact, err := actorfact.ParseForgotten(event)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidFact, err)
	}
	return uc.uow.RunInTx(ctx, func(ctx context.Context) error {
		return uc.labels.ForgetActor(ctx, domain.CleanActorID(fact.ActorID), fact.OccurredAt, uc.clock.Now())
	})
}
