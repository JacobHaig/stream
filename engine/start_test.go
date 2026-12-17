package engine

import (
	"errors"
	"strings"
	"testing"
)

func TestStartHoldsLeaseWithoutAnUpdate(t *testing.T) {
	lake := newLake(t)
	lake.drop(`{"id":1,"amount":10}`)
	first := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	second := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	for range 2 {
		if err := first.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := second.Start(t.Context()); !errors.Is(err, ErrCheckpointsInUse) {
		t.Fatalf("second Start: %v, want ErrCheckpointsInUse", err)
	}
	if err := first.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := first.Start(t.Context()); !errors.Is(err, ErrStopped) {
		t.Fatalf("Start after Stop: %v, want ErrStopped", err)
	}
	if err := second.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if result := mustUpdate(t, second, "tiers", RunOptions{}); result.FirstEpoch != 1 {
		t.Fatalf("first update after takeover: %+v", result)
	}
}

func TestStartReleasesLeaseOnPlanningFailure(t *testing.T) {
	lake := newLake(t)
	root := openRoot(t, lake.ckpt)
	marker := "tiers/" + markerKey
	if err := root.Put(t.Context(), marker, strings.NewReader("not json")); err != nil {
		t.Fatal(err)
	}
	failed := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	if err := failed.Start(t.Context()); err == nil || errors.Is(err, ErrCheckpointsInUse) {
		t.Fatalf("Start with invalid refresh marker: %v", err)
	}
	if err := root.Delete(t.Context(), marker); err != nil {
		t.Fatal(err)
	}
	next := serving(t, lake.ckpt, []Pipeline{tiers(lake, "")})
	if err := next.Start(t.Context()); err != nil {
		t.Fatalf("Start after planning failed: %v", err)
	}
}
