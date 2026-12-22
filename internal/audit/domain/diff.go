package domain

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"time"
)

const SaltSize = 32

// skippedFields change on every fact and say nothing the entry does not already carry.
var skippedFields = map[string]bool{"version": true, "updated_at": true}

// TargetKey names the aggregate a fact is about.
type TargetKey struct {
	Source string
	Type   string
	ID     string
}

// TargetState is the last known shape of an aggregate, kept outside the chain only to compute the next diff: the
// values of the non-personal fields and an HMAC of each personal one with the row's own salt. Erasing it erases the
// subject; the next fact then starts a new baseline.
type TargetState struct {
	Key      TargetKey
	Version  int64
	Values   map[string]json.RawMessage
	Personal map[string]string
	Salt     []byte
	// UpdatedAt is when the last fact applied to the state happened, not when it was recorded.
	UpdatedAt time.Time
}

type Snapshot struct {
	Values   map[string]json.RawMessage
	Personal map[string]string
}

// BuildSnapshot reads the fields of a payload that is a JSON object; anything else gives an empty snapshot.
func BuildSnapshot(payload []byte, policy FieldPolicy, salt []byte) (Snapshot, bool) {
	payload, err := cleanJSON(payload)
	if err != nil {
		return Snapshot{}, false
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(payload, &fields); err != nil || fields == nil {
		return Snapshot{}, false
	}
	s := Snapshot{Values: map[string]json.RawMessage{}, Personal: map[string]string{}}
	for name, raw := range fields {
		if skippedFields[name] {
			continue
		}
		canonical, err := CanonicalizeJSON(raw)
		if err != nil {
			return Snapshot{}, false
		}
		if policy.IsPersonal(name) {
			s.Personal[name] = ComputeFieldMAC(salt, name, canonical)
			continue
		}
		s.Values[name] = canonical
	}
	return s, true
}

// ComputeFieldMAC is HMAC-SHA256(salt, name ‖ 0 ‖ canonical value) in hex.
func ComputeFieldMAC(salt []byte, name string, canonical []byte) string {
	mac := hmac.New(sha256.New, salt)
	mac.Write([]byte(name))
	mac.Write([]byte{0})
	mac.Write(canonical)
	return hex.EncodeToString(mac.Sum(nil))
}

// DiffSnapshots answers details.changes: before and after of each non-personal field that changed, and only
// {"personal": true} for a personal one.
func DiffSnapshots(before, after Snapshot) map[string]any {
	changes := map[string]any{}
	for _, name := range collectNames(before.Values, after.Values) {
		old, hadOld := before.Values[name]
		cur, hasCur := after.Values[name]
		if hadOld && hasCur && bytes.Equal(old, cur) {
			continue
		}
		changes[name] = map[string]any{"before": toValue(old, hadOld), "after": toValue(cur, hasCur)}
	}
	for _, name := range collectNames(before.Personal, after.Personal) {
		if before.Personal[name] != after.Personal[name] {
			changes[name] = map[string]any{"personal": true}
		}
	}
	return changes
}

func toValue(raw json.RawMessage, present bool) any {
	if !present {
		return nil
	}
	return raw
}

func collectNames[V any](a, b map[string]V) []string {
	names := make([]string, 0, len(a)+len(b))
	for name := range a {
		names = append(names, name)
	}
	for name := range b {
		if _, ok := a[name]; !ok {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// ChangeOutcome is what a fact does to the state of its target.
type ChangeOutcome struct {
	Details map[string]any
	State   TargetState
	// Save is false when the fact is older than the state: it is recorded, but does not move the state back.
	Save bool
}

// DropStale forgets a state from before captureStart: what changed while the trail was off would be told as if the
// actor of the next fact had done it (ADR 41 section 5).
func DropStale(state *TargetState, captureStart time.Time) *TargetState {
	if state != nil && state.UpdatedAt.Before(captureStart) {
		return nil
	}
	return state
}

// ApplyFact diffs a fact against the known state of its target. Without a state (first fact, or the state was
// erased or dropped) the fact is a baseline: no changes, details.baseline = true (ADR 23, attack 2).
func ApplyFact(prev *TargetState, key TargetKey, version int64, payload []byte, newSalt func() ([]byte, error)) (ChangeOutcome, error) {
	policy := FindFieldPolicy(key.Source, key.Type)
	details := map[string]any{"version": version}
	if prev != nil && version > 0 && prev.Version >= version {
		details["changes"] = map[string]any{}
		details["out_of_order"] = true
		return ChangeOutcome{Details: details}, nil
	}
	salt := []byte(nil)
	if prev != nil {
		salt = prev.Salt
	}
	if len(salt) == 0 {
		fresh, err := newSalt()
		if err != nil {
			return ChangeOutcome{}, fmt.Errorf("salt: %w", err)
		}
		salt = fresh
	}
	after, ok := BuildSnapshot(payload, policy, salt)
	if !ok {
		details["changes"] = map[string]any{}
		details["baseline"] = true
		return ChangeOutcome{Details: details}, nil
	}
	if prev == nil || len(prev.Salt) == 0 {
		details["changes"] = map[string]any{}
		details["baseline"] = true
	} else {
		details["changes"] = DiffSnapshots(Snapshot{Values: prev.Values, Personal: prev.Personal}, after)
	}
	state := TargetState{Key: key, Version: version, Values: after.Values, Personal: after.Personal, Salt: salt}
	return ChangeOutcome{Details: details, State: state, Save: true}, nil
}
