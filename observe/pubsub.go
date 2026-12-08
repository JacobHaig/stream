package observe

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Message is one live message for the dashboard: an event, an update
// summary or a pipeline snapshot, already encoded as JSON.
type Message struct {
	Seq  int64           // recorder-wide sequence, from 1
	Kind string          // "event", "update" or "pipeline"
	Data json.RawMessage // the JSON of an Event, an Update or a Pipeline
}

// Subscription receives live messages. C is closed when the subscriber is
// too slow (it missed messages; it should reconnect and catch up) or when
// Close is called.
type Subscription struct {
	C      <-chan Message
	c      chan Message
	r      *Recorder
	closed bool
}

// Close ends the subscription.
func (s *Subscription) Close() {
	s.r.mu.Lock()
	defer s.r.mu.Unlock()
	s.r.unsubscribe(s)
}

func (r *Recorder) unsubscribe(s *Subscription) {
	if !s.closed {
		s.closed = true
		delete(r.subs, s)
		close(s.c)
	}
}

// Subscribe returns the buffered messages after the sequence number after
// (none when after is 0), and a subscription for new ones. complete is
// false when some messages after it were already dropped from the
// buffer, or when after is past this recorder's sequence (an id from
// another process: sequences restart): the caller should reload its
// state.
func (r *Recorder) Subscribe(after int64) (replay []Message, complete bool, sub *Subscription) {
	r.mu.Lock()
	defer r.mu.Unlock()
	complete = true
	if after > 0 {
		if after > r.seq || len(r.ring) > 0 && r.ring[0].Seq > after+1 {
			complete = false
		}
		for _, m := range r.ring {
			if m.Seq > after {
				replay = append(replay, m)
			}
		}
	}
	c := make(chan Message, 256)
	sub = &Subscription{C: c, c: c, r: r}
	r.subs[sub] = struct{}{}
	return replay, complete, sub
}

// Instance returns this recorder's instance id, different in every
// process. Live message ids are "<instance>-<seq>", so that a client
// reconnecting after a restart is told to reload (ParseMessageID).
func (r *Recorder) Instance() string { return r.instance }

// MessageID returns the live id of the message with sequence seq.
func (r *Recorder) MessageID(seq int64) string {
	return r.instance + "-" + strconv.FormatInt(seq, 10)
}

// ParseMessageID returns the sequence of a live id given back by a
// client (Last-Event-ID). ok is false when the id is malformed or from
// another process (another instance): the client must reload. A bare
// number is taken as a sequence of this process.
func (r *Recorder) ParseMessageID(id string) (seq int64, ok bool) {
	num := id
	if inst, n, found := strings.Cut(id, "-"); found {
		if inst != r.instance {
			return 0, false
		}
		num = n
	}
	seq, err := strconv.ParseInt(num, 10, 64)
	if err != nil || seq < 0 {
		return 0, false
	}
	return seq, true
}

func newInstance() string {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	return hex.EncodeToString(b[:])
}

// Seq returns the sequence of the last message.
func (r *Recorder) Seq() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seq
}

// publish adds a message (called with r.mu held). data gets the message's
// sequence number.
func (r *Recorder) publish(kind string, data func(seq int64) any) int64 {
	r.seq++
	m := Message{Seq: r.seq, Kind: kind, Data: mustJSON(data(r.seq))}
	r.ring = append(r.ring, m)
	// Trim in batches (keeping up to a quarter more than ringCap), so a
	// full ring does not copy itself for every message.
	if n := len(r.ring) - r.ringCap; n > max(r.ringCap/4, 1) {
		r.ring = slices.Delete(r.ring, 0, n)
	}
	for s := range r.subs {
		select {
		case s.c <- m:
		default:
			r.unsubscribe(s) // too slow: it reconnects and catches up
		}
	}
	return r.seq
}

// PublishPipeline sends a pipeline snapshot to subscribers (the service
// calls it when a pipeline's state changes).
func (r *Recorder) PublishPipeline(p Pipeline) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publish("pipeline", func(int64) any { return p })
}

// EventFilter selects events of the event log.
type EventFilter struct {
	Pipeline string
	Type     string
	Level    string // minimum level: debug, info, warn, error
	UpdateID int64
	Limit    int
}

var levelRank = map[string]int{"debug": 0, "info": 1, "warn": 2, "error": 3}

// Events returns the buffered events that match f, oldest first, at most
// f.Limit (the newest ones).
func (r *Recorder) Events(f EventFilter) []Event {
	r.mu.Lock()
	msgs := slices.Clone(r.ring)
	r.mu.Unlock()
	out := []Event{}
	minLevel := levelRank[f.Level]
	for i := len(msgs) - 1; i >= 0 && (f.Limit <= 0 || len(out) < f.Limit); i-- {
		m := msgs[i]
		if m.Kind != "event" {
			continue
		}
		var ev Event
		if json.Unmarshal(m.Data, &ev) != nil {
			continue
		}
		if f.Pipeline != "" && ev.Pipeline != f.Pipeline || f.Type != "" && ev.Type != f.Type ||
			f.UpdateID != 0 && ev.UpdateID != f.UpdateID || levelRank[ev.Level] < minLevel {
			continue
		}
		out = append(out, ev)
	}
	slices.Reverse(out)
	return out
}
