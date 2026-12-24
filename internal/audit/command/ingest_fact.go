package command

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"

	"github.com/kumi-blocks/libs/kumi-events/go/auditfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

// ErrInvalidFact is a fact Kiroku cannot read; retrying it never helps.
var ErrInvalidFact = errors.New("invalid fact")

type IngestFactDeps struct {
	UnitOfWork domain.UnitOfWork
	Entries    domain.EntryRepository
	Record     *RecordEntry
	Captures   domain.CapturePeriods
	// Random fills the salt of a new target state; crypto/rand when nil.
	Random io.Reader
}

// IngestFact turns a fact from the services into a change entry (ADR 23 section 8): an audit fact keeps its own
// action, result and details; a domain fact becomes the diff of its aggregate against the last state Kiroku saw.
// A fact with an operator block never brings a name: the customer sees that Kumi acted, and by which id, and the trail
// of the platform has the name from the directory (ADR 27).
type IngestFact struct {
	deps IngestFactDeps
}

func NewIngestFact(deps IngestFactDeps) *IngestFact {
	if deps.Random == nil {
		deps.Random = rand.Reader
	}
	return &IngestFact{deps: deps}
}

type IngestFactInput struct {
	Event   cloudevent.Event
	TraceID string
}

func (uc *IngestFact) Execute(ctx context.Context, in IngestFactInput) (domain.Entry, error) {
	name, err := cloudevent.ParseType(in.Event.Type)
	if err != nil {
		return domain.Entry{}, fmt.Errorf("%w: %w", ErrInvalidFact, err)
	}
	var entry domain.Entry
	err = uc.deps.UnitOfWork.RunInTx(ctx, func(ctx context.Context) error {
		var draft domain.Draft
		if name.Aggregate == auditfact.Aggregate && name.Fact == auditfact.FactName {
			draft, err = buildAuditDraft(name, in)
		} else {
			draft, err = uc.buildDomainDraft(ctx, name, in)
		}
		if err != nil {
			return err
		}
		entry, err = uc.deps.Record.appendEntry(ctx, draft)
		return err
	})
	return entry, err
}

func buildAuditDraft(name cloudevent.TypeName, in IngestFactInput) (domain.Draft, error) {
	fact, err := auditfact.ParseFact(in.Event.Data)
	if err != nil {
		return domain.Draft{}, fmt.Errorf("%w: %w", ErrInvalidFact, err)
	}
	if fact.Action == "" || (fact.Result != auditfact.ResultSuccess && fact.Result != auditfact.ResultFailure) {
		return domain.Draft{}, fmt.Errorf("%w: audit fact %s needs an action and a result", ErrInvalidFact, in.Event.ID)
	}
	details := maps.Clone(fact.Details)
	if details == nil {
		details = map[string]any{}
	}
	label := fact.ActorLabel
	if fact.Operator != nil {
		details["operator"] = map[string]any{
			"id": fact.Operator.ID, "role": fact.Operator.Role, "reason": fact.Operator.Reason,
			"mfa": fact.Operator.MFA, "approved_by": fact.Operator.ApprovedBy,
		}
		label = ""
	}
	addIfSet(details, "reason", fact.Reason)
	addIfSet(details, "channel", fact.Channel)
	if fact.Version != 0 {
		details["version"] = fact.Version
	}
	occurredAt := fact.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = in.Event.Time
	}
	return domain.Draft{
		EventID:    in.Event.ID,
		Source:     name.Product,
		Kind:       domain.KindChange,
		Action:     prefixAction(name.Product, fact.Action),
		TargetType: fact.TargetType,
		TargetID:   fact.TargetID,
		Actor:      domain.Actor{ID: in.Event.Actor.ID, Type: in.Event.Actor.Type, Label: label},
		Result:     fact.Result,
		ErrorCode:  fact.ErrorCode,
		ClientIP:   fact.ClientIP,
		TraceID:    in.TraceID,
		OccurredAt: occurredAt,
		Details:    details,
		DataHash:   domain.ComputeDataHash(in.Event.Data),
	}, nil
}

func (uc *IngestFact) buildDomainDraft(ctx context.Context, name cloudevent.TypeName, in IngestFactInput) (domain.Draft, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return domain.Draft{}, err
	}
	key := domain.TargetKey{Source: name.Product, Type: name.Aggregate, ID: domain.CleanTargetID(in.Event.Subject)}
	details := map[string]any{"version": in.Event.AggregateVersion, "changes": map[string]any{}, "baseline": true}
	if key.ID != "" {
		prev, err := uc.deps.Entries.ReadTargetState(ctx, key)
		if err != nil {
			return domain.Draft{}, err
		}
		prev = domain.DropStale(prev, uc.deps.Captures.FindCaptureStart(tenant.ID, in.Event.Time))
		outcome, err := domain.ApplyFact(prev, key, in.Event.AggregateVersion, in.Event.Data, uc.newSalt)
		if err != nil {
			return domain.Draft{}, err
		}
		if outcome.Save {
			if err = uc.deps.Entries.SaveTargetState(ctx, outcome.State, in.Event.Time); err != nil {
				return domain.Draft{}, err
			}
		}
		details = outcome.Details
	}
	return domain.Draft{
		EventID:    in.Event.ID,
		Source:     name.Product,
		Kind:       domain.KindChange,
		Action:     name.Family(),
		TargetType: name.Aggregate,
		TargetID:   in.Event.Subject,
		Actor:      domain.Actor{ID: in.Event.Actor.ID, Type: in.Event.Actor.Type},
		Result:     domain.ResultSuccess,
		TraceID:    in.TraceID,
		OccurredAt: in.Event.Time,
		Details:    details,
		DataHash:   domain.ComputeDataHash(in.Event.Data),
	}, nil
}

func (uc *IngestFact) newSalt() ([]byte, error) {
	salt := make([]byte, domain.SaltSize)
	_, err := io.ReadFull(uc.deps.Random, salt)
	return salt, err
}

func prefixAction(product, action string) string {
	if strings.HasPrefix(action, product+".") {
		return action
	}
	return product + "." + action
}

func addIfSet(details map[string]any, key, value string) {
	if value != "" {
		details[key] = value
	}
}
