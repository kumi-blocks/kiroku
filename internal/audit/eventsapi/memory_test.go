package eventsapi

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/clock"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-store/go/outbox"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type txKey struct{}

// memoryStore keeps the trail of one tenant and counts the transactions it opens. A statement outside a transaction
// panics, so no work escapes the count.
type memoryStore struct {
	domain.SettingsRepository
	domain.LabelRepository
	transactions int
	heads        map[domain.Chain]domain.ChainHead
	entries      []domain.Entry
	states       map[domain.TargetKey]domain.TargetState
	// failInsert, when set, answers for the database before an entry is kept.
	failInsert func(e domain.Entry) error
}

func newMemoryStore() *memoryStore {
	return &memoryStore{heads: map[domain.Chain]domain.ChainHead{}, states: map[domain.TargetKey]domain.TargetState{}}
}

func (s *memoryStore) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if ctx.Value(txKey{}) != nil {
		return fn(ctx)
	}
	s.transactions++
	return fn(context.WithValue(ctx, txKey{}, true))
}

func requireTx(ctx context.Context) {
	if ctx.Value(txKey{}) == nil {
		panic("statement outside a transaction")
	}
}

func (s *memoryStore) LockChainHead(ctx context.Context, chain domain.Chain) (domain.ChainHead, error) {
	requireTx(ctx)
	head := s.heads[chain]
	head.Chain = chain
	return head, nil
}

func (s *memoryStore) SaveChainHead(ctx context.Context, head domain.ChainHead) error {
	requireTx(ctx)
	s.heads[head.Chain] = head
	return nil
}

func (s *memoryStore) InsertEntry(ctx context.Context, e domain.Entry) error {
	requireTx(ctx)
	if s.failInsert != nil {
		if err := s.failInsert(e); err != nil {
			return err
		}
	}
	s.entries = append(s.entries, e)
	return nil
}

func (s *memoryStore) ReadTargetState(ctx context.Context, key domain.TargetKey) (*domain.TargetState, error) {
	requireTx(ctx)
	state, ok := s.states[key]
	if !ok {
		return nil, nil
	}
	return &state, nil
}

func (s *memoryStore) SaveTargetState(ctx context.Context, state domain.TargetState, now time.Time) error {
	requireTx(ctx)
	state.UpdatedAt = now
	s.states[state.Key] = state
	return nil
}

func (s *memoryStore) SaveFactLabel(ctx context.Context, _, _ string, _ time.Time) error {
	requireTx(ctx)
	return nil
}

func (s *memoryStore) WriteOutbox(ctx context.Context, _ ...outbox.Message) error {
	requireTx(ctx)
	return nil
}

func (s *memoryStore) ReadSettings(ctx context.Context) (domain.Settings, error) {
	requireTx(ctx)
	tenant, err := tenancy.Require(ctx)
	return domain.DefaultSettings(tenant.ID), err
}

func (s *memoryStore) listActions(chain domain.Chain) []string {
	var actions []string
	for _, e := range s.entries {
		if e.Chain == chain {
			actions = append(actions, e.Action)
		}
	}
	return actions
}

func (s *memoryStore) verify(t *testing.T, chain domain.Chain) {
	t.Helper()
	entries := slices.DeleteFunc(slices.Clone(s.entries), func(e domain.Entry) bool { return e.Chain != chain })
	verifier := domain.NewChainVerifier(domain.Anchor{Hash: domain.GenesisHash, Kind: domain.AnchorGenesis}, 1)
	verifier.Check(entries)
	verifier.CheckEnd(s.heads[chain], s.heads[chain].LastSeq)
	if broken := verifier.Broken(); broken != nil || verifier.Checked() != int64(len(entries)) {
		t.Fatalf("chain %s: %d of %d checked, broken at %+v", chain, verifier.Checked(), len(entries), broken)
	}
}

// memoryInbox opens the transaction of the store around the effect, as the inbox does.
type memoryInbox struct {
	*consumer.MemoryDeduper
	store *memoryStore
}

func newMemoryInbox(store *memoryStore) *memoryInbox {
	return &memoryInbox{MemoryDeduper: consumer.NewMemoryDeduper(), store: store}
}

func (i *memoryInbox) ProcessOnce(ctx context.Context, name string, eventID ids.UUID, effect func(context.Context) error) (bool, error) {
	var duplicate bool
	err := i.store.RunInTx(ctx, func(ctx context.Context) error {
		var err error
		duplicate, err = i.MemoryDeduper.ProcessOnce(ctx, name, eventID, effect)
		if err != nil {
			return fmt.Errorf("process %s: %w", eventID, err)
		}
		return nil
	})
	return duplicate, err
}

func newMemoryRecorder(store *memoryStore, clk clock.Clock) *command.RecordEntry {
	return command.NewRecordEntry(command.RecordEntryDeps{
		UnitOfWork: store, Entries: store, Settings: store, IDs: ids.NewGenerator(clk), Clock: clk,
	})
}
