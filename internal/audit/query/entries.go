package query

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-core/go/ids"

	"github.com/kumi-blocks/kiroku/internal/audit/domain"
)

type ListEntriesInput struct {
	Filter domain.EntryFilter
	After  *domain.EntryCursor
	Limit  int
}

type EntryPage struct {
	Entries []domain.Entry
	HasMore bool
}

type ListEntries struct {
	entries domain.EntryReader
}

func NewListEntries(entries domain.EntryReader) *ListEntries {
	return &ListEntries{entries: entries}
}

// Execute reads one more entry than the limit, only to say whether there is a next page.
func (uc *ListEntries) Execute(ctx context.Context, in ListEntriesInput) (EntryPage, error) {
	found, err := uc.entries.ListEntries(ctx, in.Filter, in.After, in.Limit+1)
	if err != nil {
		return EntryPage{}, err
	}
	if len(found) > in.Limit {
		return EntryPage{Entries: found[:in.Limit], HasMore: true}, nil
	}
	return EntryPage{Entries: found}, nil
}

type GetEntry struct {
	entries domain.EntryReader
}

func NewGetEntry(entries domain.EntryReader) *GetEntry {
	return &GetEntry{entries: entries}
}

func (uc *GetEntry) Execute(ctx context.Context, id ids.UUID) (domain.Entry, error) {
	return uc.entries.GetEntry(ctx, id)
}
