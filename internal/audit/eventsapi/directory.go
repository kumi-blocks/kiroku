package eventsapi

import (
	"context"

	"github.com/kumi-blocks/libs/kumi-events/go/actorfact"
	"github.com/kumi-blocks/libs/kumi-events/go/cloudevent"
	"github.com/kumi-blocks/libs/kumi-events/go/consumer"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
)

// DirectoryConsumerName is the group of the names of the actors. It is apart from the ingest, so a name that fails never
// holds an entry, and its topic can be read again alone: after a restored backup, that forgets again who was forgotten.
const DirectoryConsumerName = "kiroku-directory"

// DefaultDirectoryTopics are the topics of the identity providers (ADR 27).
var DefaultDirectoryTopics = []string{actorfact.BuildTopic("kagi")}

type Directory struct {
	name *command.NameActor
}

func NewDirectory(name *command.NameActor) *Directory {
	return &Directory{name: name}
}

// HandleEvent runs inside the inbox transaction the consumer's deduper opened.
func (d *Directory) HandleEvent(ctx context.Context, event cloudevent.Event) error {
	if _, err := tenancy.Require(ctx); err != nil {
		return consumer.MarkPermanent(err)
	}
	err := d.name.Execute(ctx, event)
	if command.IsRefused(err) {
		return consumer.MarkPermanent(err)
	}
	return err
}
