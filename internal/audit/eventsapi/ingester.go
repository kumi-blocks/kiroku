package eventsapi

import (
	"context"
	"errors"
	"log/slog"
	"strings"

	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"
	"go.opentelemetry.io/otel/trace"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
)

// ConsumerName is the group of the change ingest (ADR 23 section 1); KAFKA_GROUP_SUFFIX is appended to it.
const ConsumerName = "kiroku"

// DefaultTopics are the topics of the facts that make the change chain.
var DefaultTopics = []string{
	"kura.ledger.v1", "kura.asset.v1", "kura.account.v1", "kura.holder.v1", "kura.fee_package.v1",
	"kura.transaction.v1", "kura.hold.v1", "kura.scheduled_transaction.v1",
	"kagi.audit.v1", "kanri.audit.v1", "nagare.audit.v1",
}

// skippedTypes are facts about the platform's own bookkeeping, not about anything a customer did.
var skippedTypes = []string{"kura.daily_close."}

type Ingester struct {
	ingest *command.IngestFact
	logger *slog.Logger
}

func NewIngester(ingest *command.IngestFact, logger *slog.Logger) *Ingester {
	return &Ingester{ingest: ingest, logger: logger}
}

// HandleEvent runs inside the inbox transaction the consumer's deduper opened, so the entry commits with the record
// of the event.
func (i *Ingester) HandleEvent(ctx context.Context, event cloudevent.Event) error {
	if _, err := tenancy.Require(ctx); err != nil {
		return consumer.MarkPermanent(err)
	}
	for _, prefix := range skippedTypes {
		if strings.HasPrefix(event.Type, prefix) {
			return nil
		}
	}
	entry, err := i.ingest.Execute(ctx, command.IngestFactInput{Event: event, TraceID: readTraceID(ctx)})
	if errors.Is(err, command.ErrInvalidFact) {
		return consumer.MarkPermanent(err)
	}
	if err != nil {
		return err
	}
	i.logger.DebugContext(ctx, "fact recorded", "event_id", event.ID.String(), "event_type", event.Type, "seq", entry.Seq)
	return nil
}

func readTraceID(ctx context.Context) string {
	if sc := trace.SpanContextFromContext(ctx); sc.HasTraceID() {
		return sc.TraceID().String()
	}
	return ""
}
