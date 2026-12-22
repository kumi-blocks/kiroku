package httpapi

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/errs"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
	"github.com/kumi-blocks/libs/kumi-core/go/page"
	"github.com/kumi-blocks/libs/kumi-tenancy/go/tenancy"

	"github.com/kumi-blocks/kiroku/internal/audit/command"
	"github.com/kumi-blocks/kiroku/internal/audit/domain"
	"github.com/kumi-blocks/kiroku/internal/audit/query"
)

const cursorSeparator = "|"

type EntryPath struct {
	EntryID string `path:"entry_id" format:"uuid" doc:"Entry id"`
}

type ExportPath struct {
	ExportID string `path:"export_id" format:"uuid" doc:"Export id"`
}

type listEntriesInput struct {
	From       string `query:"from" format:"date-time" doc:"Entries recorded at or after"`
	To         string `query:"to" format:"date-time" doc:"Entries recorded before"`
	Source     string `query:"source" maxLength:"64" doc:"The service the entry came from: kura, kagi, kanri, nagare, kiroku"`
	Kind       string `query:"kind" enum:"change,access" doc:"Only entries of this chain"`
	Actor      string `query:"actor" maxLength:"255" doc:"Actor id: the sub of a user, the client_id of an app, the job of the system"`
	Action     string `query:"action" maxLength:"255" doc:"Exact action, such as kura.transaction.created"`
	TargetType string `query:"target_type" maxLength:"255"`
	TargetID   string `query:"target_id" maxLength:"255"`
	Result     string `query:"result" enum:"success,failure"`
	Limit      int32  `query:"limit" minimum:"1" maximum:"200" default:"50" doc:"Entries per page"`
	Cursor     string `query:"cursor" doc:"Opaque value of page.next_cursor. Only valid with the same filters."`
}

type entryListOutput struct {
	Body EntryList
}

type getEntryInput struct {
	EntryPath
}

type entryOutput struct {
	Body domain.EntryDocument
}

type entryVerificationOutput struct {
	Body EntryVerification
}

type verifyChainInput struct {
	Body VerifyRequest
}

type verifyResultOutput struct {
	Body VerifyResult
}

type listCheckpointsInput struct {
	Chain  string `query:"chain" enum:"change,access" default:"change" doc:"The chain of the checkpoints"`
	Limit  int32  `query:"limit" minimum:"1" maximum:"200" default:"50" doc:"Checkpoints per page"`
	Cursor string `query:"cursor" doc:"Opaque value of page.next_cursor"`
}

type checkpointListOutput struct {
	Body CheckpointList
}

type keysOutput struct {
	CacheControl string `header:"Cache-Control"`
	Body         JWKSet
}

type createExportInput struct {
	Body ExportRequest
}

type exportOutput struct {
	Body Export
}

type getExportInput struct {
	ExportPath
}

type emptyInput struct{}

type settingsOutput struct {
	Body Settings
}

type updateSettingsInput struct {
	Body UpdateSettingsRequest
}

func (h *AuditRoutes) listEntries(ctx context.Context, in *listEntriesInput) (*entryListOutput, error) {
	filter, err := in.parseFilter()
	if err != nil {
		return nil, err
	}
	filterHash, err := hashFilters(ctx, page.Filters{
		"from": in.From, "to": in.To, "source": in.Source, "kind": in.Kind, "actor": in.Actor, "action": in.Action,
		"target_type": in.TargetType, "target_id": in.TargetID, "result": in.Result,
	})
	if err != nil {
		return nil, err
	}
	var after *domain.EntryCursor
	if in.Cursor != "" {
		if after, err = decodeEntryCursor(in.Cursor, filterHash); err != nil {
			return nil, err
		}
	}
	found, err := h.useCases.ListEntries.Execute(ctx, query.ListEntriesInput{Filter: filter, After: after, Limit: int(in.Limit)})
	if err != nil {
		return nil, err
	}
	body := EntryList{Data: make([]domain.EntryDocument, 0, len(found.Entries)), Page: Page{HasMore: found.HasMore}}
	for _, e := range found.Entries {
		body.Data = append(body.Data, domain.ToEntryDocument(e))
	}
	if found.HasMore {
		body.Page.NextCursor = encodeEntryCursor(found.Entries[len(found.Entries)-1], filterHash)
	}
	return &entryListOutput{Body: body}, nil
}

func (in *listEntriesInput) parseFilter() (domain.EntryFilter, error) {
	f := domain.EntryFilter{Source: in.Source, Kind: domain.Kind(in.Kind), ActorID: in.Actor, Action: in.Action,
		TargetType: in.TargetType, TargetID: in.TargetID, Result: in.Result}
	var err error
	if f.From, err = parseOptionalTime("from", in.From); err != nil {
		return f, err
	}
	if f.To, err = parseOptionalTime("to", in.To); err != nil {
		return f, err
	}
	return f, nil
}

func parseOptionalTime(field, raw string) (*time.Time, error) {
	if raw == "" {
		return nil, nil
	}
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return nil, newInvalidField(field, "must be an RFC 3339 date-time")
	}
	return &t, nil
}

// hashFilters binds a cursor to its filters and to the tenant of the token, so another tenant's cursor is KUMI-0011.
func hashFilters(ctx context.Context, filters page.Filters) (string, error) {
	tenant, err := tenancy.Require(ctx)
	if err != nil {
		return "", err
	}
	filters["tenant"] = tenant.ID.String()
	return page.HashFilters(filters), nil
}

func encodeEntryCursor(e domain.Entry, filterHash string) string {
	key := strconv.FormatInt(e.RecordedAt.UnixNano(), 10) + cursorSeparator + string(e.Chain) + cursorSeparator + strconv.FormatInt(e.Seq, 10)
	return page.EncodeCursor(page.Cursor{Key: key, ID: e.ID}, filterHash)
}

func decodeEntryCursor(raw, filterHash string) (*domain.EntryCursor, error) {
	cursor, err := page.DecodeCursor(raw, filterHash)
	if err != nil {
		return nil, err
	}
	invalid := errs.New(errs.InvalidCursor, "the cursor is not valid for this request")
	parts := strings.Split(cursor.Key, cursorSeparator)
	if len(parts) != 3 || !domain.Chain(parts[1]).IsKnown() {
		return nil, invalid
	}
	nanos, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return nil, invalid
	}
	seq, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil || seq < 1 {
		return nil, invalid
	}
	return &domain.EntryCursor{RecordedAt: time.Unix(0, nanos).UTC(), Chain: domain.Chain(parts[1]), Seq: seq}, nil
}

func (h *AuditRoutes) getEntry(ctx context.Context, in *getEntryInput) (*entryOutput, error) {
	id, err := parseID(in.EntryID)
	if err != nil {
		return nil, err
	}
	e, err := h.useCases.GetEntry.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return &entryOutput{Body: domain.ToEntryDocument(e)}, nil
}

func (h *AuditRoutes) verifyEntry(ctx context.Context, in *getEntryInput) (*entryVerificationOutput, error) {
	id, err := parseID(in.EntryID)
	if err != nil {
		return nil, err
	}
	out, err := h.useCases.VerifyEntry.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	body := EntryVerification{OK: out.Broken == nil, EntryID: out.Entry.ID.String(), Chain: string(out.Entry.Chain), Seq: out.Entry.Seq, Anchor: out.Anchor}
	if out.Broken != nil {
		body.Broken = &Break{Seq: out.Broken.Seq, Reason: out.Broken.Reason}
	}
	return &entryVerificationOutput{Body: body}, nil
}

func (h *AuditRoutes) verifyChain(ctx context.Context, in *verifyChainInput) (*verifyResultOutput, error) {
	if in.Body.ToSeq > 0 && in.Body.FromSeq > in.Body.ToSeq {
		return nil, newInvalidField("body.to_seq", "must not be below from_seq")
	}
	out, err := h.useCases.VerifyChain.Execute(ctx, query.VerifyChainInput{Chain: domain.Chain(in.Body.Chain), FromSeq: in.Body.FromSeq, ToSeq: in.Body.ToSeq})
	if err != nil {
		return nil, err
	}
	return &verifyResultOutput{Body: toVerifyResult(out)}, nil
}

func (h *AuditRoutes) listCheckpoints(ctx context.Context, in *listCheckpointsInput) (*checkpointListOutput, error) {
	filterHash, err := hashFilters(ctx, page.Filters{"chain": in.Chain})
	if err != nil {
		return nil, err
	}
	var afterSeq int64
	if in.Cursor != "" {
		cursor, decodeErr := page.DecodeCursor(in.Cursor, filterHash)
		if decodeErr != nil {
			return nil, decodeErr
		}
		if afterSeq, err = strconv.ParseInt(cursor.Key, 10, 64); err != nil {
			return nil, errs.New(errs.InvalidCursor, "the cursor is not valid for this request")
		}
	}
	found, err := h.useCases.ListCheckpoints.Execute(ctx, domain.Chain(in.Chain), afterSeq, int(in.Limit))
	if err != nil {
		return nil, err
	}
	body := CheckpointList{Data: make([]domain.CheckpointDocument, 0, len(found.Checkpoints)), Page: Page{HasMore: found.HasMore}}
	for _, c := range found.Checkpoints {
		body.Data = append(body.Data, domain.ToCheckpointDocument(c))
	}
	if found.HasMore {
		last := found.Checkpoints[len(found.Checkpoints)-1]
		body.Page.NextCursor = page.EncodeCursor(page.Cursor{Key: strconv.FormatInt(last.Seq, 10), ID: last.ID}, filterHash)
	}
	return &checkpointListOutput{Body: body}, nil
}

func (h *AuditRoutes) listCheckpointKeys(ctx context.Context, _ *emptyInput) (*keysOutput, error) {
	found, err := h.useCases.ListKeys.Execute(ctx)
	if err != nil {
		return nil, err
	}
	set := JWKSet{Keys: make([]JWK, 0, len(found))}
	for _, k := range found {
		if jwk, ok := toJWK(k); ok {
			set.Keys = append(set.Keys, jwk)
		}
	}
	return &keysOutput{CacheControl: "max-age=300", Body: set}, nil
}

func (h *AuditRoutes) createExport(ctx context.Context, in *createExportInput) (*exportOutput, error) {
	b := in.Body
	e, err := h.useCases.CreateExport.Execute(ctx, command.CreateExportInput{Format: b.Format, Filter: domain.EntryFilter{
		From: b.From, To: b.To, Source: b.Source, Kind: domain.Kind(b.Kind), ActorID: b.Actor, Action: b.Action,
		TargetType: b.TargetType, TargetID: b.TargetID, Result: b.Result,
	}})
	if err != nil {
		return nil, err
	}
	return &exportOutput{Body: toExport(e)}, nil
}

func (h *AuditRoutes) getExport(ctx context.Context, in *getExportInput) (*exportOutput, error) {
	id, err := parseID(in.ExportID)
	if err != nil {
		return nil, err
	}
	e, err := h.useCases.GetExport.Execute(ctx, id)
	if err != nil {
		return nil, err
	}
	return &exportOutput{Body: toExport(e)}, nil
}

// registerContent streams the file of a ready export; the errors are answered before the first byte.
func registerContent(api huma.API, h *AuditRoutes, op huma.Operation) {
	op.Responses = map[string]*huma.Response{"200": {
		Description: "The export file",
		Content: map[string]*huma.MediaType{
			"text/csv":             {Schema: &huma.Schema{Type: huma.TypeString}},
			"application/x-ndjson": {Schema: &huma.Schema{Type: huma.TypeString}},
		},
	}}
	register(api, h, op, func(ctx context.Context, in *getExportInput) (*huma.StreamResponse, error) {
		id, err := parseID(in.ExportID)
		if err != nil {
			return nil, err
		}
		content, err := h.useCases.OpenExport.Execute(ctx, id)
		if err != nil {
			return nil, err
		}
		return &huma.StreamResponse{Body: func(hctx huma.Context) {
			defer func() { _ = content.Body.Close() }()
			contentType, extension := "application/x-ndjson", "ndjson"
			if content.Export.Format == domain.ExportCSV {
				contentType, extension = "text/csv", "csv"
			}
			hctx.SetHeader("Content-Type", contentType)
			hctx.SetHeader("Content-Length", strconv.FormatInt(content.Size, 10))
			hctx.SetHeader("Content-Disposition", `attachment; filename="kiroku-`+content.Export.ID.String()+`.`+extension+`"`)
			hctx.SetStatus(http.StatusOK)
			if _, err := io.Copy(hctx.BodyWriter(), content.Body); err != nil {
				h.logger.WarnContext(ctx, "export download interrupted", "export_id", content.Export.ID.String(), "error", err)
			}
		}}, nil
	})
}

func (h *AuditRoutes) getSettings(ctx context.Context, _ *emptyInput) (*settingsOutput, error) {
	s, err := h.useCases.GetSettings.Execute(ctx)
	if err != nil {
		return nil, err
	}
	return &settingsOutput{Body: toSettings(s)}, nil
}

func (h *AuditRoutes) updateSettings(ctx context.Context, in *updateSettingsInput) (*settingsOutput, error) {
	change := domain.SettingsChange{AccessReads: in.Body.AccessReads, ChangeHotDays: in.Body.ChangeHotDays,
		AccessHotDays: in.Body.AccessHotDays, ArchiveYears: in.Body.ArchiveYears}
	if in.Body.StreamKinds != nil {
		change.StreamKinds = make([]domain.Kind, 0, len(in.Body.StreamKinds))
		for _, k := range in.Body.StreamKinds {
			change.StreamKinds = append(change.StreamKinds, domain.Kind(k))
		}
	}
	actor, _ := auth.ReadEventActor(ctx)
	s, err := h.useCases.UpdateSettings.Execute(ctx, command.UpdateSettingsInput{
		Change: change, Actor: domain.Actor{ID: actor.ID, Type: actor.Type, Label: auth.ReadActorLabel(ctx)}, ClientIP: auth.ReadClientIP(ctx),
	})
	if err != nil {
		return nil, err
	}
	return &settingsOutput{Body: toSettings(s)}, nil
}

func parseID(raw string) (ids.UUID, error) {
	id, err := ids.Parse(raw)
	if err != nil {
		return ids.Nil, errs.Wrap(errs.ValidationFailed, err, "the path has an invalid id")
	}
	return id, nil
}

func newInvalidField(field, message string) error {
	return errs.New(errs.ValidationFailed, "the request has invalid fields").
		WithFields(errs.FieldError{Field: field, Code: errs.InvalidField.Code, Message: message})
}
