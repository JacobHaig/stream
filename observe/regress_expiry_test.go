package observe

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/uhstray-io/stream/storage"
)

// refusingPut is a bucket that will not write, but deletes as usual.
type refusingPut struct{ storage.Bucket }

func (b refusingPut) Put(context.Context, string, io.Reader) error {
	return errors.New("the disk is full")
}

// TestExpiredUpdatesAreDeletedWhenTheWriteFails: a save wrote the new
// update and then deleted the ones that had fallen out of the history,
// but it gave up on the deletes as soon as anything failed. The expired
// ids are already out of the history, so nothing ever comes back to
// them: their files stayed on disk for the life of the location, and a
// backend that refuses writes for a while leaves a history that grows
// without end.
func TestExpiredUpdatesAreDeletedWhenTheWriteFails(t *testing.T) {
	url := fmt.Sprintf("mem://expiry-%d", time.Now().UnixNano())
	open := func(ctx context.Context, u string) (storage.Bucket, error) {
		b, err := storage.Open(ctx, u)
		if err != nil {
			return nil, err
		}
		return refusingPut{b}, nil
	}
	// The first recorder writes three updates and keeps two, so the
	// first one expires.
	r := NewRecorder(Persist(url), HistoryLimit(2))
	r.Register(info(), "manual")
	for i := range 3 {
		r.Begin("shop", CauseManual, "", false)
		run(r, uint64(i+1), 2)
	}
	// It wrote three files; now writing stops working and update 4
	// expires update 2.
	r.root = nil
	r.opener = open
	r.Begin("shop", CauseManual, "", false)
	run(r, 4, 2)

	b, err := storage.Open(t.Context(), url+"/shop/updates")
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	for info, err := range b.List(t.Context(), "") {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	// Updates 1 and 2 expired; 3 is still in the history and 4 could not
	// be written.
	want := fmt.Sprintf("%020d.json", 3)
	if len(keys) != 1 || keys[0] != want {
		t.Fatalf("files left on disk = %v, want only %s: an expired update that was not deleted is never revisited", keys, want)
	}
}
