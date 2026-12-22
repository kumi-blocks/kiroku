package domain

import (
	"errors"
	"strconv"
	"time"

	"github.com/kumi-blocks/libs/kumi-auth/go/auth"
	"github.com/kumi-blocks/libs/kumi-core/go/ids"
)

// The attributes of an access record (ADR 23 section 4), written by kumi-auth/accessaudit.
const (
	AttrAuditMark = "kumi.audit"
	AttrAccessID  = "kumi.access.id"
	AttrProduct   = "kumi.product"
	AttrTenantID  = "tid"
	AttrSubject   = "sub"
	AttrClientID  = "client_id"
	AttrCaller    = "kumi.caller"
	AttrTokenID   = "jti"
	AttrRoute     = "route"
	AttrMethod    = "http.method"
	AttrPattern   = "http.route"
	AttrPath      = "url.path"
	AttrStatus    = "http.status"
	AttrErrorCode = "error.code"
	AttrClientIP  = "client.ip"
	AttrSensitive = "kumi.access.sensitive"

	AuditMarkAccess = "access"
	ConsumerAccess  = "kiroku-access"
)

var ErrIncompleteAccess = errors.New("access record without tid or kumi.access.id")

// AccessRecord is one log record of kumi.access.v1 with the kumi.audit=access mark.
type AccessRecord struct {
	Attributes map[string]any
	TraceID    string
	Time       time.Time
}

func (r AccessRecord) readString(key string) string {
	switch v := r.Attributes[key].(type) {
	case string:
		return v
	case int64:
		return strconv.FormatInt(v, 10)
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return ""
}

func (r AccessRecord) IsAccess() bool {
	return r.readString(AttrAuditMark) == AuditMarkAccess
}

// ReadIDs answers the tenant and the dedup key of the record.
func (r AccessRecord) ReadIDs() (tenantID, accessID ids.UUID, err error) {
	tenantID, errTenant := ids.Parse(r.readString(AttrTenantID))
	accessID, errAccess := ids.Parse(r.readString(AttrAccessID))
	if errTenant != nil || errAccess != nil || tenantID.IsNil() || accessID.IsNil() {
		return ids.Nil, ids.Nil, ErrIncompleteAccess
	}
	return tenantID, accessID, nil
}

// BuildAccessDraft is the access entry of a record: action <product>.<route>, success below 400, the actor by the
// kind of caller of the token, the requested path as the target, data_hash over the canonical JSON
// of the attributes.
func BuildAccessDraft(r AccessRecord, now time.Time) (Draft, error) {
	_, accessID, err := r.ReadIDs()
	if err != nil {
		return Draft{}, err
	}
	canonical, err := BuildCanonicalJSON(r.Attributes)
	if err != nil {
		return Draft{}, err
	}
	status, _ := strconv.Atoi(r.readString(AttrStatus))
	result := ResultSuccess
	if status >= 400 || status == 0 {
		result = ResultFailure
	}
	path := CleanTargetID(r.readString(AttrPath))
	product := r.readString(AttrProduct)
	if product == "" {
		product = "unknown"
	}
	route := cleanText(r.readString(AttrRoute), maxNameBytes)
	occurredAt := r.Time
	if occurredAt.IsZero() {
		occurredAt = now
	}
	details := map[string]any{
		"method": cleanText(r.readString(AttrMethod), maxShortBytes),
		"path":   path,
		"status": status,
		"route":  route,
	}
	addString(details, "route_pattern", CleanTargetID(r.readString(AttrPattern)))
	addString(details, "token_id", cleanText(r.readString(AttrTokenID), maxIDBytes))
	addString(details, "client_id", cleanText(r.readString(AttrClientID), maxIDBytes))
	if sensitive, ok := r.Attributes[AttrSensitive].(bool); ok {
		details["sensitive"] = sensitive
	}
	return Draft{
		EventID:    accessID,
		Source:     product,
		Kind:       KindAccess,
		Action:     product + "." + route,
		TargetType: "route",
		TargetID:   path,
		Actor:      readAccessActor(auth.Caller(r.readString(AttrCaller)), r.readString(AttrSubject), r.readString(AttrClientID)),
		Result:     result,
		ErrorCode:  r.readString(AttrErrorCode),
		ClientIP:   r.readString(AttrClientIP),
		TraceID:    r.TraceID,
		OccurredAt: occurredAt,
		Details:    details,
		DataHash:   ComputeDataHash(canonical),
	}, nil
}

// readAccessActor answers a person by the subject and an app or a service by the client. A record without the kind of
// caller keeps the subject and no type.
func readAccessActor(caller auth.Caller, sub, clientID string) Actor {
	switch {
	case caller.IsPerson():
		return Actor{ID: sub, Type: ActorUser}
	case caller != "":
		return Actor{ID: clientID, Type: ActorApp}
	default:
		return Actor{ID: sub}
	}
}

func addString(details map[string]any, key, value string) {
	if value != "" {
		details[key] = value
	}
}
