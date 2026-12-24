//go:build integration

package integration

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/inbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/platform/bootstrap"
)

// TestInboxCleanupKeepsARedeliveredFactOutOfTheTrail delivers a fact again after the cleanup: the row inside the
// retention still refuses it, the old one is gone, and the other tenant keeps its own.
func TestInboxCleanupKeepsARedeliveredFactOutOfTheTrail(t *testing.T) {
	k := startKiroku(t, options{})
	tenant, other := newTenant(), newTenant()
	newFact := func(aggID string) fact {
		return newKuraFact("kura.transaction.created.v1", "transaction", aggID, 1, `{"id":"`+aggID+`","amount":"1.00","status":"posted"}`)
	}
	recent, old, ofOther := newFact("tx-recent"), newFact("tx-old"), newFact("tx-other")
	publish(t, tenant, "/kura", recent, old)
	publish(t, other, "/kura", ofOther)
	k.waitForEntries(tenant, "kind=change", 2)
	k.waitForEntries(other, "kind=change", 1)
	age := func(id ids.UUID, by time.Duration) {
		execAdmin(t, `UPDATE kiroku_kiroku.inbox SET processed_at = $1 WHERE event_id = $2`, time.Now().Add(-by), id)
	}
	age(recent.id, inbox.MinRetention-time.Hour)
	age(old.id, inbox.MinRetention+time.Hour)
	age(ofOther.id, inbox.MinRetention+time.Hour)

	run, err := bootstrap.NewInboxCleanupLoop(k.db, time.Hour, clock.System(), slog.New(slog.DiscardHandler)).Build(tenant)
	if err != nil {
		t.Fatal(err)
	}
	if err = run(tenancy.WithTenant(context.Background(), tenant)); err != nil {
		t.Fatal(err)
	}

	countRows := func(id ids.UUID) (rows int) {
		queryAdmin(t, &rows, `SELECT count(*) FROM kiroku_kiroku.inbox WHERE event_id = $1`, id)
		return rows
	}
	if countRows(recent.id) != 1 || countRows(old.id) != 0 || countRows(ofOther.id) != 1 {
		t.Fatalf("inbox rows: recent %d, old %d, of the other tenant %d", countRows(recent.id), countRows(old.id), countRows(ofOther.id))
	}
	publish(t, tenant, "/kura", recent)
	k.waitForConsumers()
	if entries := k.waitForEntries(tenant, "kind=change", 2); len(entries) != 2 {
		t.Fatalf("a fact inside the retention entered the trail again: %d entries", len(entries))
	}
}
