package table

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// Clean-up claims. Clean-up (Vacuum and CleanLog) and tag creation must
// not miss each other: a tag created while clean-up runs could otherwise
// name a version whose files clean-up then deletes. Neither side takes a
// lock. Each one writes first and reads the other side second:
//
//   - Clean-up works out the horizon: the oldest version it keeps for its
//     retention alone. A version below it that no tag pins may lose its
//     data. Clean-up writes a claim with that horizon under _cleanup/, and
//     only then reads the tags. It deletes nothing before the claim is
//     written, and it deletes its claim when it is done.
//   - CreateTag writes the tag first, and then reads the claims. When a
//     live claim has a horizon above the tagged version, clean-up may not
//     have seen the tag, so CreateTag deletes the tag again and fails with
//     ErrCleanUpRunning. Last, it checks again that the version's log entry
//     and files exist, which catches a clean-up that ended between its
//     first check and the tag write.
//
// One of the two writes comes first. If the tag write does, clean-up reads
// the tag after its claim and keeps the version. If the claim write does,
// CreateTag reads the claim after its tag and gives up. So a tag that
// CreateTag returns always pins a version that is still whole.
//
// A clean-up that crashes leaves its claim behind. A claim therefore
// holds a lease: after Expires it counts for nothing. A clean-up that runs
// longer renews its claim before half the lease is gone, and stops with
// an error rather than delete after its lease ran out. The lease compares
// the clocks of the machines involved, as the retention period already
// does, so they must agree to within a fraction of it.

// cleanUpPrefix is where a running clean-up keeps its claim.
const cleanUpPrefix = "_cleanup/"

// cleanUpClaimFormat is the version of the claim object's format.
const cleanUpClaimFormat = 1

// cleanUpLease is how long a claim counts without a renewal.
var cleanUpLease = 10 * time.Minute

// claimRecord is the stored claim of one running clean-up.
type claimRecord struct {
	Format    int    `json:"format"`
	Operation string `json:"operation"`
	// Horizon is the oldest version the clean-up keeps for its retention
	// alone. A version below it that no tag pins may lose its data.
	Horizon int64     `json:"horizon"`
	Started time.Time `json:"started"`
	Expires time.Time `json:"expires"`
}

// cleanUpClaim is the claim a running clean-up holds.
type cleanUpClaim struct {
	store  *store
	key    string
	record claimRecord
}

// claimCleanUp writes the claim of a clean-up that may delete the data of
// versions below horizon. It deletes the claims of clean-ups whose lease
// ran out first.
func (store *store) claimCleanUp(ctx context.Context, operation string, horizon int64) (*cleanUpClaim, error) {
	now := time.Now().UTC()
	if _, err := store.liveClaims(ctx, now, true); err != nil {
		return nil, err
	}
	claim := &cleanUpClaim{store: store, key: cleanUpPrefix + strings.ToLower(rand.Text()) + ".json",
		record: claimRecord{Format: cleanUpClaimFormat, Operation: operation, Horizon: horizon, Started: now, Expires: now.Add(cleanUpLease)}}
	if err := claim.write(ctx, true); err != nil {
		return nil, err
	}
	return claim, nil
}

func (claim *cleanUpClaim) write(ctx context.Context, first bool) error {
	data, err := json.Marshal(claim.record)
	if err != nil {
		return claim.store.errorf("%s: encode the clean-up claim: %w", claim.record.Operation, err)
	}
	if first {
		err = claim.store.b.PutIfAbsent(ctx, claim.key, bytes.NewReader(data))
	} else {
		err = claim.store.b.Put(ctx, claim.key, bytes.NewReader(data))
	}
	if err != nil {
		return claim.store.errorf("%s: write the clean-up claim: %w", claim.record.Operation, err)
	}
	return nil
}

// check is called before each delete. It renews the claim once half the
// lease is gone, and fails once the lease ran out: a tag may have been
// created since without seeing the claim.
func (claim *cleanUpClaim) check(ctx context.Context) error {
	now := time.Now().UTC()
	if !now.Before(claim.record.Expires) {
		return claim.store.errorf("%s: the clean-up ran past its lease of %v, so a tag created since may not have seen it; run it again",
			claim.record.Operation, cleanUpLease)
	}
	if claim.record.Expires.Sub(now) > cleanUpLease/2 {
		return nil
	}
	claim.record.Expires = now.Add(cleanUpLease)
	return claim.write(ctx, false)
}

// release deletes the claim. A claim left behind runs out by itself.
func (claim *cleanUpClaim) release(ctx context.Context) {
	_ = claim.store.b.Delete(context.WithoutCancel(ctx), claim.key)
}

// liveClaims returns the claims whose lease has not run out at now. With
// prune, it deletes those that have.
func (store *store) liveClaims(ctx context.Context, now time.Time, prune bool) ([]claimRecord, error) {
	var live []claimRecord
	for info, err := range store.b.List(ctx, cleanUpPrefix) {
		if err != nil {
			return nil, store.errorf("list clean-up claims: %w", err)
		}
		data, err := store.get(ctx, info.Key)
		if errors.Is(err, storage.ErrNotExist) {
			continue // the clean-up ended since the listing
		}
		if err != nil {
			return nil, err
		}
		var record claimRecord
		if err := json.Unmarshal(data, &record); err != nil || record.Format != cleanUpClaimFormat {
			return nil, store.errorf("clean-up claim %s cannot be read (format %d; this build reads format %d): delete it once no clean-up runs",
				info.Key, record.Format, cleanUpClaimFormat)
		}
		if now.Before(record.Expires) {
			live = append(live, record)
			continue
		}
		if prune {
			if err := store.b.Delete(ctx, info.Key); err != nil {
				return nil, store.errorf("delete the lapsed clean-up claim %s: %w", info.Key, err)
			}
		}
	}
	return live, nil
}

// checkNoCleanUp reports ErrCleanUpRunning when a live claim may delete
// the data of version.
func (store *store) checkNoCleanUp(ctx context.Context, version int64) error {
	claims, err := store.liveClaims(ctx, time.Now().UTC(), false)
	if err != nil {
		return err
	}
	for _, claim := range claims {
		if version < claim.Horizon {
			return store.errorf("version %d: %w (a %s keeps only version %d and later; it ends by %s): tag the version again when it ends, or tag a newer one",
				version, ErrCleanUpRunning, claim.Operation, claim.Horizon, claim.Expires.Format(time.RFC3339))
		}
	}
	return nil
}

// dropOwnTag deletes the tag named name when it is still the object data
// that this caller wrote.
func (store *store) dropOwnTag(ctx context.Context, name string, data []byte) {
	ctx = context.WithoutCancel(ctx)
	stored, err := store.get(ctx, tagKey(name))
	if err != nil || !bytes.Equal(stored, data) {
		return
	}
	_ = store.b.Delete(ctx, tagKey(name))
}

// claimedDelete deletes key under claim, after the claim's check.
func (store *store) claimedDelete(ctx context.Context, claim *cleanUpClaim, key string) error {
	if claim != nil {
		if err := claim.check(ctx); err != nil {
			return err
		}
	}
	if err := store.b.Delete(ctx, key); err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}
	return nil
}
