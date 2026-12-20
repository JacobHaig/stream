package table

import (
	"crypto/rand"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

func claimStore(t *testing.T) *store {
	t.Helper()
	opened, err := openStore(t.Context(), "mem://claims/"+strings.ToLower(rand.Text()))
	if err != nil {
		t.Fatal(err)
	}
	return opened
}

// A live claim refuses a tag below its horizon and allows one at or above
// it; once released, or once its lease ran out, it refuses nothing.
func TestCleanUpClaimHorizonAndLease(t *testing.T) {
	ctx := t.Context()
	tableStore := claimStore(t)
	claim, err := tableStore.claimCleanUp(ctx, "vacuum", 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := tableStore.checkNoCleanUp(ctx, 4); !errors.Is(err, ErrCleanUpRunning) {
		t.Fatalf("a tag below the horizon: %v, want ErrCleanUpRunning", err)
	}
	if err := tableStore.checkNoCleanUp(ctx, 5); err != nil {
		t.Fatalf("a tag at the horizon: %v", err)
	}
	claim.release(ctx)
	if err := tableStore.checkNoCleanUp(ctx, 1); err != nil {
		t.Fatalf("after the release: %v", err)
	}

	// A claim left by a crashed clean-up counts for nothing once its
	// lease ran out, and the next clean-up deletes it.
	lapsed, _ := json.Marshal(claimRecord{Format: cleanUpClaimFormat, Operation: "vacuum", Horizon: 9,
		Started: time.Now().Add(-time.Hour), Expires: time.Now().Add(-time.Minute)})
	if err := tableStore.b.Put(ctx, cleanUpPrefix+"crashed.json", strings.NewReader(string(lapsed))); err != nil {
		t.Fatal(err)
	}
	if err := tableStore.checkNoCleanUp(ctx, 1); err != nil {
		t.Fatalf("a lapsed claim: %v", err)
	}
	next, err := tableStore.claimCleanUp(ctx, "log clean-up", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer next.release(ctx)
	if found, err := tableStore.exists(ctx, cleanUpPrefix+"crashed.json"); err != nil || found {
		t.Fatalf("the lapsed claim is still there (%v, %v)", found, err)
	}
}

// A clean-up renews its claim once half the lease is gone, and refuses to
// delete after the lease ran out.
func TestCleanUpClaimRenewsAndExpires(t *testing.T) {
	ctx := t.Context()
	tableStore := claimStore(t)
	claim, err := tableStore.claimCleanUp(ctx, "vacuum", 3)
	if err != nil {
		t.Fatal(err)
	}
	defer claim.release(ctx)
	claim.record.Expires = time.Now().UTC().Add(cleanUpLease / 4)
	if err := claim.check(ctx); err != nil {
		t.Fatal(err)
	}
	if left := time.Until(claim.record.Expires); left < cleanUpLease*3/4 {
		t.Fatalf("the claim was not renewed: %v left", left)
	}
	claims, err := tableStore.liveClaims(ctx, time.Now().UTC(), false)
	if err != nil || len(claims) != 1 || !claims[0].Expires.Equal(claim.record.Expires) {
		t.Fatalf("stored claims %+v (%v), want the renewed one", claims, err)
	}
	claim.record.Expires = time.Now().UTC().Add(-time.Second)
	if err := claim.check(ctx); err == nil || !strings.Contains(err.Error(), "past its lease") {
		t.Fatalf("a delete after the lease: %v, want an error", err)
	}
}

// A claim this build cannot read stops tag writes and clean-up alike,
// rather than be taken for no claim.
func TestUnreadableCleanUpClaim(t *testing.T) {
	ctx := t.Context()
	tableStore := claimStore(t)
	if err := tableStore.b.Put(ctx, cleanUpPrefix+"future.json", strings.NewReader(`{"format":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := tableStore.checkNoCleanUp(ctx, 1); err == nil || !strings.Contains(err.Error(), "cannot be read") {
		t.Fatalf("tag beside an unreadable claim: %v", err)
	}
	if _, err := tableStore.claimCleanUp(ctx, "vacuum", 1); err == nil {
		t.Fatal("clean-up ran beside an unreadable claim")
	}
}
