package domain

import (
	"errors"
	"testing"
	"time"
)

func buildAccessRecord() AccessRecord {
	return AccessRecord{Attributes: map[string]any{
		AttrAuditMark: "access", AttrAccessID: "01990000-0000-7000-8000-0000000000aa", AttrProduct: "kura",
		AttrTenantID: testTenant.String(), AttrSubject: "user-1", AttrClientID: "console", AttrCaller: "person", AttrRoute: "getAccount",
		AttrMethod: "GET", AttrPath: "/kura/v1/accounts/1", AttrStatus: int64(200), AttrClientIP: "10.0.0.1",
		AttrSensitive: true,
	}, TraceID: "4bf92f3577b34da6a3ce929d0e0e4736", Time: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}

func TestBuildAccessDraft(t *testing.T) {
	d, err := BuildAccessDraft(buildAccessRecord(), time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if d.Kind != KindAccess || d.Action != "kura.getAccount" || d.Result != ResultSuccess || d.Actor != (Actor{ID: "user-1", Type: ActorUser}) {
		t.Fatalf("draft = %+v", d)
	}
	if d.TargetType != "route" || d.TargetID != "/kura/v1/accounts/1" || d.Details["sensitive"] != true || len(d.DataHash) != 64 {
		t.Fatalf("draft = %+v", d)
	}
}

func TestAccessActorAndResult(t *testing.T) {
	r := buildAccessRecord()
	r.Attributes[AttrCaller] = "app"
	r.Attributes[AttrStatus] = int64(403)
	r.Attributes[AttrErrorCode] = "KUMI-0005"
	d, err := BuildAccessDraft(r, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if d.Actor != (Actor{ID: "console", Type: ActorApp}) || d.Result != ResultFailure || d.ErrorCode != "KUMI-0005" {
		t.Fatalf("draft = %+v", d)
	}
	for caller, want := range map[string]Actor{
		"operator": {ID: "user-1", Type: ActorUser}, "service:kanri": {ID: "console", Type: ActorApp}, "": {ID: "user-1"},
	} {
		r.Attributes[AttrCaller] = caller
		if d, _ = BuildAccessDraft(r, time.Now()); d.Actor != want {
			t.Errorf("caller %q: actor = %+v, want %+v", caller, d.Actor, want)
		}
	}
}

func TestAccessWithoutTenantOrIDIsIncomplete(t *testing.T) {
	for _, attr := range []string{AttrTenantID, AttrAccessID} {
		r := buildAccessRecord()
		delete(r.Attributes, attr)
		if _, err := BuildAccessDraft(r, time.Now()); !errors.Is(err, ErrIncompleteAccess) {
			t.Errorf("without %s: err = %v", attr, err)
		}
	}
}
