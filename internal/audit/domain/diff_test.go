package domain

import (
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func fixedSalt() ([]byte, error) { return []byte("0123456789abcdef"), nil }

func TestFieldPolicies(t *testing.T) {
	holder := FindFieldPolicy("kura", "holder")
	for field, personal := range map[string]bool{
		"id": false, "status": false, "type": false, "version": false, "created_at": false, "updated_at": false,
		"ledger_id": false, "name": true, "document": true, "metadata": true, "phone": true,
	} {
		if holder.IsPersonal(field) != personal {
			t.Errorf("holder.%s personal = %v", field, !personal)
		}
	}
	account := FindFieldPolicy("kura", "account")
	if !account.IsPersonal("alias") || !account.IsPersonal("metadata") || account.IsPersonal("asset_code") {
		t.Error("account policy")
	}
	transaction := FindFieldPolicy("kura", "transaction")
	if !transaction.IsPersonal("metadata") || transaction.IsPersonal("alias") || transaction.IsPersonal("amount") {
		t.Error("transaction policy")
	}
	unknown := FindFieldPolicy("kura", "something_new")
	if unknown.IsKnown() || !unknown.IsPersonal("amount") {
		t.Error("an unknown aggregate must treat every field as personal")
	}
}

func TestFirstFactIsABaseline(t *testing.T) {
	key := TargetKey{Source: "kura", Type: "holder", ID: "h-1"}
	out, err := ApplyFact(nil, key, 1, []byte(`{"id":"h-1","name":"Ana","status":"active","version":1}`), fixedSalt)
	if err != nil {
		t.Fatal(err)
	}
	if out.Details["baseline"] != true || len(out.Details["changes"].(map[string]any)) != 0 || !out.Save {
		t.Fatalf("details = %v", out.Details)
	}
	if _, ok := out.State.Values["name"]; ok {
		t.Fatal("a personal value was kept")
	}
	if out.State.Personal["name"] == "" || string(out.State.Values["status"]) != `"active"` {
		t.Fatalf("state = %+v", out.State)
	}
}

func TestDiffKeepsOnlyTheNameOfAPersonalChange(t *testing.T) {
	key := TargetKey{Source: "kura", Type: "holder", ID: "h-1"}
	first, _ := ApplyFact(nil, key, 1, []byte(`{"id":"h-1","name":"Ana","document":"123","status":"active","version":1,"updated_at":"a"}`), fixedSalt)
	second, err := ApplyFact(&first.State, key, 2, []byte(`{"id":"h-1","name":"Ana Maria","document":"123","status":"blocked","version":2,"updated_at":"b"}`), fixedSalt)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(second.Details["changes"])
	if err != nil {
		t.Fatal(err)
	}
	want := `{"name":{"personal":true},"status":{"after":"blocked","before":"active"}}`
	if string(raw) != want {
		t.Fatalf("changes = %s, want %s", raw, want)
	}
	if strings.Contains(string(raw), "Ana") {
		t.Fatal("a personal value leaked")
	}
}

func TestOlderFactDoesNotMoveTheStateBack(t *testing.T) {
	key := TargetKey{Source: "kura", Type: "ledger", ID: "l-1"}
	first, _ := ApplyFact(nil, key, 3, []byte(`{"id":"l-1","name":"main","version":3}`), fixedSalt)
	old, err := ApplyFact(&first.State, key, 2, []byte(`{"id":"l-1","name":"old","version":2}`), fixedSalt)
	if err != nil {
		t.Fatal(err)
	}
	if old.Save || old.Details["out_of_order"] != true {
		t.Fatalf("outcome = %+v", old)
	}
}

func TestMACDependsOnTheSalt(t *testing.T) {
	a := ComputeFieldMAC([]byte("a"), "name", []byte(`"Ana"`))
	b := ComputeFieldMAC([]byte("b"), "name", []byte(`"Ana"`))
	if a == b || len(a) != 64 {
		t.Fatalf("a=%s b=%s", a, b)
	}
}

func TestAStateFromBeforeThePeriodIsForgotten(t *testing.T) {
	start := time.Date(2027, 1, 10, 0, 0, 0, 0, time.UTC)
	for name, tc := range map[string]struct {
		updatedAt time.Time
		kept      bool
	}{
		"before":   {start.Add(-time.Microsecond), false},
		"at start": {start, true},
		"after":    {start.Add(time.Hour), true},
	} {
		if got := DropStale(&TargetState{UpdatedAt: tc.updatedAt}, start); (got != nil) != tc.kept {
			t.Errorf("%s: kept = %v", name, got != nil)
		}
	}
	if DropStale(&TargetState{UpdatedAt: start}, time.Time{}) == nil {
		t.Error("a trail that was never off forgot a state")
	}
	if DropStale(nil, start) != nil {
		t.Error("a state came out of nothing")
	}
}
