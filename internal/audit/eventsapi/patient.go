package eventsapi

import (
	"context"
	"log/slog"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
)

const (
	initialBackoff = 200 * time.Millisecond
	maxBackoff     = 10 * time.Second
)

// PatientDeduper tries again, until ctx ends, an effect that failed for a passing reason: a database that is down holds
// the consumer and costs no entry. Any other error goes back to the consumer.
type PatientDeduper struct {
	inner     consumer.Deduper
	isPassing func(error) bool
	logger    *slog.Logger
}

var _ consumer.Deduper = (*PatientDeduper)(nil)

func NewPatientDeduper(inner consumer.Deduper, isPassing func(error) bool, logger *slog.Logger) *PatientDeduper {
	return &PatientDeduper{inner: inner, isPassing: isPassing, logger: logger}
}

func (d *PatientDeduper) ProcessOnce(ctx context.Context, name string, eventID ids.UUID, effect func(context.Context) error) (bool, error) {
	for backoff := initialBackoff; ; backoff = min(2*backoff, maxBackoff) {
		duplicate, err := d.inner.ProcessOnce(ctx, name, eventID, effect)
		if err == nil || !d.isPassing(err) {
			return duplicate, err
		}
		d.logger.WarnContext(ctx, "database unavailable, the entry waits", "consumer", name, "event_id", eventID.String(), "error", err)
		if waitErr := wait(ctx, backoff); waitErr != nil {
			return false, waitErr
		}
	}
}

func wait(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
