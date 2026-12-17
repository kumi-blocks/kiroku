package domain

import (
	"errors"
	"testing"
	"time"

	"github.com/kumi-blocks/libs/kumi-core/go/errs"
)

func TestShouldStream(t *testing.T) {
	s := DefaultSettings(testTenant)
	if s.ShouldStream(KindChange) || s.ShouldStream(KindAccess) {
		t.Fatal("nothing streams by default")
	}
	s.StreamKinds = []Kind{KindChange}
	if !s.ShouldStream(KindChange) || s.ShouldStream(KindAccess) {
		t.Fatal("only change streams")
	}
}

func TestApplySettings(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	reads, days := ReadsAll, 60
	next, err := DefaultSettings(testTenant).Apply(SettingsChange{AccessReads: &reads, AccessHotDays: &days, StreamKinds: []Kind{KindAccess, KindChange, KindAccess}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if next.Version != 1 || next.AccessReads != ReadsAll || next.AccessHotDays != 60 || next.ChangeHotDays != DefaultChangeHotDays || len(next.StreamKinds) != 2 {
		t.Fatalf("next = %+v", next)
	}
	changes := DescribeChanges(DefaultSettings(testTenant), next)
	if _, ok := changes["access_reads"]; !ok {
		t.Fatalf("changes = %v", changes)
	}
	if _, ok := changes["change_hot_days"]; ok {
		t.Fatalf("an unchanged field is described: %v", changes)
	}
}

func TestSettingsFloors(t *testing.T) {
	tooShort, tooLong, badReads := 29, 396, "some"
	_, err := DefaultSettings(testTenant).Apply(SettingsChange{ChangeHotDays: &tooShort, AccessHotDays: &tooLong, AccessReads: &badReads, StreamKinds: []Kind{"other"}}, time.Now())
	var kerr *errs.Error
	if !errors.As(err, &kerr) || kerr.Definition().Code != ErrInvalidSettings.Code || len(kerr.Fields()) != 4 {
		t.Fatalf("err = %v", err)
	}
}

func TestHotCutoffFollowsTheChain(t *testing.T) {
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	s := DefaultSettings(testTenant)
	if got := s.HotCutoff(ChainAccess, now); !got.Equal(now.AddDate(0, 0, -DefaultAccessHotDays)) {
		t.Fatalf("access cutoff %v", got)
	}
	if got := s.HotCutoff(ChainChange, now); !got.Equal(now.AddDate(0, 0, -DefaultChangeHotDays)) {
		t.Fatalf("change cutoff %v", got)
	}
}
