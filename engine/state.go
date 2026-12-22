package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/uhstray-io/stream/internal/dataflow"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/storage"
)

// Operator state is saved per node. After each epoch, only the nodes whose
// state changed are written, most of them as a delta (the change since the
// node was last written); the others keep their earlier files. A manifest,
// state/<epoch>.json, lists for every stateful node the files that rebuild
// it: a full snapshot followed by deltas, in order. Node files are
// state/nodes/<epoch>-<node>.bin, by the epoch that wrote them. A small
// piece, delta or full snapshot, rides in the manifest instead of a file
// (see maxInlineDelta and maxInlineFull).
//
// Crash safety: an epoch writes its node files, then its manifest, then its
// commit record. A crash before the manifest leaves files no manifest
// points to; the replay of the epoch writes them again (an epoch's state is
// a deterministic function of the earlier state and the epoch), and prune
// deletes files that no kept manifest points to. A crash after the manifest
// but before the commit replays the epoch from the previous manifest, whose
// files are untouched.
//
// Checkpoints written before this layout hold one gob file per epoch,
// state/<epoch>.gob. They are still read; the first start converts the
// state into a manifest.

//
// Version 3 came with tableMeta.OlderRows in the commit record. A build
// that reads only version 2 would drop the mark and then damage the table,
// so it must not go on from such a checkpoint. A version 2 checkpoint has no
// marks, and is read as it is.

const (
	nodesDir           = stateDir + "nodes/"
	manifestVersion    = 3
	minManifestVersion = 2
	maxDeltas          = 32 // deltas in a chain before a node is written in full again
	minFullForDeltas   = 64 << 10

	// A delta of at most maxInlineDelta bytes rides in the manifest, while
	// the node's inline bytes stay under maxInlineChain. The manifest is
	// written whole in every commit record, so the chain is the figure to
	// bound, not the single delta.
	maxInlineDelta = 4 << 10
	maxInlineChain = 16 << 10

	// A full snapshot of at most maxInlineFull bytes rides in the manifest
	// as well, so a node whose whole state is that small costs no file of
	// its own. Such a node is written in full every time it changes, with
	// no deltas: its state in the manifest is never larger than a chain of
	// inline deltas would be, and restoring it reads one piece.
	maxInlineFull = maxInlineChain

	// A runner keeps at most keptDeltaBuffers buffers of deltas for its
	// next epoch, each of at most maxKeptDelta bytes.
	keptDeltaBuffers = 4
	maxKeptDelta     = 1 << 20
)

// bufferList keeps a few buffers from one epoch to the next, so that a
// running pipeline does not allocate a buffer for each delta it writes. A
// sync.Pool does not fit: a buffer put back once an epoch sits in the
// private slot of one processor, where the next epoch's goroutines, on
// other processors, do not find it.
type bufferList struct {
	mu   sync.Mutex
	free []*bytes.Buffer
}

// take returns an empty buffer.
func (list *bufferList) take() *bytes.Buffer {
	list.mu.Lock()
	defer list.mu.Unlock()
	if last := len(list.free) - 1; last >= 0 {
		buffer := list.free[last]
		list.free = list.free[:last]
		return buffer
	}
	return new(bytes.Buffer)
}

// give keeps buffer for a later take, unless the list is full or the
// buffer is larger than is worth keeping.
func (list *bufferList) give(buffer *bytes.Buffer) {
	if buffer.Cap() > maxKeptDelta {
		return
	}
	buffer.Reset()
	list.mu.Lock()
	defer list.mu.Unlock()
	if len(list.free) < keptDeltaBuffers {
		list.free = append(list.free, buffer)
	}
}

// stateManifest is state/<epoch>.json.
type stateManifest struct {
	Version int            `json:"version"`
	Epoch   uint64         `json:"epoch"`
	Graph   string         `json:"graph"`
	Nodes   []nodeManifest `json:"nodes"`
}

// nodeManifest lists the files of one node: a full snapshot, then deltas.
type nodeManifest struct {
	ID    int    `json:"id"`
	Label string `json:"label"`
	// Table is the table whose computation the node is part of, and Seq
	// its place among that table's stateful nodes. A recompute that keeps
	// a table finds the table's state by them, as node IDs can change when
	// other tables are edited.
	Table string    `json:"table,omitempty"`
	Seq   int       `json:"seq"`
	Files []nodeRef `json:"files"`
}

// nodeRef is one piece of a node's state: a file, or, for a small delta,
// the bytes themselves.
type nodeRef struct {
	Epoch uint64 `json:"epoch"` // the epoch that wrote it
	Size  int    `json:"size"`
	Delta bool   `json:"delta,omitempty"`
	// Data holds a small delta instead of a file. The manifest rides in
	// the commit record, so such a delta costs no object of its own, and
	// on a local disk no fsync of a file and one of its directory.
	Data []byte `json:"data,omitempty"`
}

func nodeKey(epoch uint64, id int) string {
	return fmt.Sprintf("%s%020d-%d.bin", nodesDir, epoch, id)
}

func parseNodeKey(key string) (epoch uint64, ok bool) {
	name, ok := strings.CutPrefix(key, nodesDir)
	if !ok || len(name) < 22 || name[20] != '-' {
		return 0, false
	}
	e, err := strconv.ParseUint(name[:20], 10, 64)
	return e, err == nil
}

// inlineBytes is how many of a chain's bytes ride in the manifest.
func inlineBytes(chain []nodeRef) int {
	inlined := 0
	for _, ref := range chain {
		inlined += len(ref.Data)
	}
	return inlined
}

// size is the number of bytes of the node's files.
func (n nodeManifest) size() (full, deltas int) {
	for i, f := range n.Files {
		if i == 0 {
			full = f.Size
		} else {
			deltas += f.Size
		}
	}
	return full, deltas
}

func (m *stateManifest) node(id int, label string) *nodeManifest {
	if m == nil {
		return nil
	}
	for i := range m.Nodes {
		if m.Nodes[i].ID == id && m.Nodes[i].Label == label {
			return &m.Nodes[i]
		}
	}
	return nil
}

// without returns the manifest with no files for a node, so that the next
// epoch writes the node in full.
func (m *stateManifest) without(id dataflow.NodeID) *stateManifest {
	if m == nil {
		return nil
	}
	rest := *m
	rest.Nodes = slices.DeleteFunc(slices.Clone(m.Nodes), func(saved nodeManifest) bool { return saved.ID == int(id) })
	return &rest
}

// readManifest reads the state manifest of an epoch: from its commit
// record, or, for a checkpoint written before the manifest moved there,
// from state/<epoch>.json. ok is false when there is neither.
func (c checkpoints) readManifest(ctx context.Context, epoch uint64) (*stateManifest, bool, error) {
	if rec, err := c.readCommit(ctx, epoch); err == nil && rec.State != nil {
		return checkManifest(epoch, rec.State)
	}
	data, err := c.read(ctx, epochKey(stateDir, epoch, ".json"))
	if errors.Is(err, storage.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	var m stateManifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, false, permanent(fmt.Errorf("state manifest of epoch %d: %w", epoch, err))
	}
	return checkManifest(epoch, &m)
}

func checkManifest(epoch uint64, manifest *stateManifest) (*stateManifest, bool, error) {
	if manifest.Version < minManifestVersion || manifest.Version > manifestVersion {
		return nil, false, permanent(fmt.Errorf("state manifest of epoch %d has version %d; this engine reads versions %d to %d: use the version of stream that wrote it, or run a full refresh",
			epoch, manifest.Version, minManifestVersion, manifestVersion))
	}
	return manifest, true, nil
}

// saveState writes the state of r.g after epoch: the changed nodes (as
// deltas when the graph continues the state of r.manifest), then the
// manifest. It returns the manifest; the caller makes it r.manifest once
// the epoch is committed.
func (r *runner) saveState(ctx context.Context, epoch uint64) (*stateManifest, error) {
	prev := r.manifest
	if !r.lineage {
		prev = nil // a new graph: every node is written in full
	}
	// A node whose state is a set of files on disk names them by the epoch
	// that wrote them, exactly as this package names its node files.
	r.g.SaveAt(epoch)
	m := &stateManifest{Version: manifestVersion, Epoch: epoch, Graph: r.g.Name()}
	var written []dataflow.NodeID
	var at []int // the place in m.Nodes of each node of written
	own := owners(r.g)
	seq := map[string]int{}
	for _, n := range r.g.Nodes() {
		if !n.Stateful() {
			continue
		}
		id := n.ID()
		table := own[id]
		s := seq[table]
		seq[table]++
		p := prev.node(int(id), n.Label())
		if p != nil && !r.g.Changed(id) {
			kept := *p
			kept.Table, kept.Seq = table, s
			m.Nodes = append(m.Nodes, kept)
			continue
		}
		nm := nodeManifest{ID: int(id), Label: n.Label(), Table: table, Seq: s}
		if p != nil {
			nm.Files = p.Files // the chain a delta continues; saveNode replaces it
		}
		at = append(at, len(m.Nodes))
		m.Nodes = append(m.Nodes, nm)
		written = append(written, id)
	}
	// The nodes' states are independent, so they are encoded and written
	// at the same time. Each node's file does not depend on the others, so
	// the files are the same in any order.
	errs := make([]error, len(written))
	took := make([]time.Duration, len(written))
	sem := make(chan struct{}, max(runtime.GOMAXPROCS(0), 1))
	var wg sync.WaitGroup
	for i, id := range written {
		nm := &m.Nodes[at[i]]
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			timer := dataflow.StartTimer()
			nm.Files, errs[i] = r.saveNode(ctx, epoch, id, nm.Files)
			took[i] = timer.Elapsed()
		})
	}
	wg.Wait()
	r.stateCommit = make(map[dataflow.NodeID]time.Duration, len(written))
	for i, node := range written {
		r.stateCommit[node] = took[i]
	}
	for _, err := range errs { // the first error in node order
		if err != nil {
			return nil, err
		}
	}
	if err := r.hook(hookAfterNodes, epoch); err != nil {
		return nil, err
	}
	for _, id := range written {
		r.g.Snapshotted(id)
	}
	r.lineage = true
	return m, nil
}

// saveNode writes the state of node id after epoch and returns the node's
// files: chain (the files of its last state, if any) with a delta added,
// or a new full snapshot. A node whose last full snapshot was small is
// written in full (see maxInlineFull). A small delta or full snapshot
// rides in the manifest instead of a file. A larger full snapshot is
// encoded straight into its file, so it is never held in memory as a
// whole.
//
// The files are deferred writes in a sync group, as the manifest is (see
// writeManifest). An error encoding the state is permanent; an error
// writing it is not.
func (r *runner) saveNode(ctx context.Context, epoch uint64, id dataflow.NodeID, chain []nodeRef) ([]nodeRef, error) {
	ctx = storage.Defer(ctx)
	key := nodeKey(epoch, int(id))
	if len(chain) > 0 && chain[0].Size > maxInlineFull && r.g.CanDelta(id) && len(chain) <= maxDeltas {
		files, saved, err := r.saveDelta(ctx, epoch, id, key, chain)
		if err != nil || saved {
			return files, err
		}
	}
	return r.saveFull(ctx, epoch, id, key)
}

// saveDelta adds a delta of node id to chain. saved is false when the
// chain would outgrow its full snapshot, so the node is better written in
// full.
func (r *runner) saveDelta(ctx context.Context, epoch uint64, id dataflow.NodeID, key string, chain []nodeRef) (files []nodeRef, saved bool, err error) {
	buf := r.deltaBuffers.take()
	defer r.deltaBuffers.give(buf)
	if err := guard("snapshot", func() error { return r.g.SnapshotNode(id, buf, true) }); err != nil {
		return nil, false, permanent(err)
	}
	// Keep a chain no larger than its full snapshot (or a small floor), so
	// restoring reads at most about twice the state.
	full, deltas := nodeManifest{Files: chain}.size()
	size := buf.Len()
	if deltas+size > max(full, minFullForDeltas) {
		return nil, false, nil
	}
	ref := nodeRef{Epoch: epoch, Size: size, Delta: true}
	if size <= maxInlineDelta && inlineBytes(chain)+size <= maxInlineChain {
		ref.Data = bytes.Clone(buf.Bytes())
	} else if err := r.ckpt.b.Put(ctx, key, bytes.NewReader(buf.Bytes())); err != nil {
		return nil, false, fmt.Errorf("write state of epoch %d: %w", epoch, err)
	}
	return append(slices.Clone(chain), ref), true, nil
}

// saveFull writes a full snapshot of node id: in the manifest when it is
// at most maxInlineFull bytes, in its file otherwise.
func (r *runner) saveFull(ctx context.Context, epoch uint64, id dataflow.NodeID, key string) ([]nodeRef, error) {
	sink := &snapshotSink{put: func(content io.Reader) error { return r.ckpt.b.Put(ctx, key, content) }}
	serr := guard("snapshot", func() error { return r.g.SnapshotNode(id, sink, false) })
	if sink.pipe == nil { // the whole snapshot is in memory
		if serr != nil {
			return nil, permanent(serr)
		}
		if len(sink.head) > 0 {
			return []nodeRef{{Epoch: epoch, Size: len(sink.head), Data: sink.head}}, nil
		}
		// An empty snapshot cannot ride in the manifest: no data there
		// means a file.
		if err := sink.put(bytes.NewReader(nil)); err != nil {
			return nil, fmt.Errorf("write state of epoch %d: %w", epoch, err)
		}
		return []nodeRef{{Epoch: epoch}}, nil
	}
	sink.pipe.CloseWithError(serr)
	werr := <-sink.done
	switch {
	case serr != nil && (werr == nil || errors.Is(werr, serr)):
		return nil, permanent(serr) // the encoding failed, and so the write
	case werr != nil:
		return nil, fmt.Errorf("write state of epoch %d: %w", epoch, werr)
	}
	return []nodeRef{{Epoch: epoch, Size: int(sink.written)}}, nil
}

// snapshotSink takes a full snapshot as it is encoded. It keeps the first
// maxInlineFull bytes in memory; once the snapshot grows past them, it
// starts the write of the file and streams everything into it.
type snapshotSink struct {
	put     func(io.Reader) error
	head    []byte
	pipe    *io.PipeWriter // set once the file is being written
	done    chan error     // the result of put, once pipe is set
	written int64
}

func (sink *snapshotSink) Write(content []byte) (int, error) {
	if sink.pipe == nil {
		if len(sink.head)+len(content) <= maxInlineFull {
			sink.head = append(sink.head, content...)
			sink.written += int64(len(content))
			return len(content), nil
		}
		reader, writer := io.Pipe()
		head := sink.head
		sink.pipe, sink.head, sink.done = writer, nil, make(chan error, 1)
		go func() {
			err := sink.put(io.MultiReader(bytes.NewReader(head), reader))
			reader.CloseWithError(err) // a Put that stopped early fails the encoding too
			sink.done <- err
		}()
	}
	count, err := sink.pipe.Write(content)
	sink.written += int64(count)
	return count, err
}

// loadState restores g from the state of a committed epoch. It returns the
// manifest of that state. A checkpoint of the gob layout is restored, then
// converted: its state is written again as a manifest, so that later
// epochs can write deltas and reset can read it.
//
// A table of prog that keeps its rows can have another number of gates than
// it had when the state was saved. What the gates had measured is then left
// out, because it is measured again from the stored rows (measureKept). Every
// other state has to fit as it always does.
func (r *runner) loadState(ctx context.Context, prog *program, g *dataflow.Graph, epoch uint64) (*stateManifest, error) {
	m, ok, err := r.ckpt.readManifest(ctx, epoch)
	if err != nil {
		return nil, err
	}
	if !ok {
		data, err := r.ckpt.read(ctx, epochKey(stateDir, epoch, ".gob"))
		if errors.Is(err, storage.ErrNotExist) {
			return nil, permanent(fmt.Errorf("epoch %d is committed but its state snapshot is missing", epoch))
		}
		if err != nil {
			return nil, err
		}
		if err := guard("restore", func() error { return g.Restore(bytes.NewReader(data)) }); err != nil {
			return nil, &restoreFailed{err}
		}
		saved, prevG, prevLineage := r.manifest, r.g, r.lineage
		r.g, r.lineage = g, false
		m, err := r.saveState(ctx, epoch)
		r.manifest, r.g, r.lineage = saved, prevG, prevLineage
		return m, err
	}
	if m.Graph != g.Name() {
		return nil, &restoreFailed{fmt.Errorf("%w: written by pipeline %q, not %q", dataflow.ErrSnapshotMismatch, m.Graph, g.Name())}
	}
	regated, err := regatedTables(prog, g, r.meta)
	if err != nil {
		return nil, &restoreFailed{err}
	}
	want := 0
	for _, n := range g.Nodes() {
		if n.Stateful() && !regated[n.ID()].gatesOnly {
			want++
		}
	}
	var jobs []restoreJob
	for _, nm := range m.Nodes {
		job := restoreJob{id: dataflow.NodeID(nm.ID), nm: nm, regated: regated[dataflow.NodeID(nm.ID)]}
		if job.regated.gatesOnly && job.regated.table.Label() == nm.Label {
			continue
		}
		jobs = append(jobs, job)
	}
	if len(jobs) != want {
		return nil, &restoreFailed{fmt.Errorf("%w: the state has %d stateful nodes, the graph has %d", dataflow.ErrSnapshotMismatch, len(jobs), want)}
	}
	if err := r.restoreNodes(ctx, g, m.Epoch, jobs); err != nil {
		return nil, err
	}
	return m, nil
}

// restoreJob is a node to restore: node id of the graph from the files of
// nm.
type restoreJob struct {
	id      dataflow.NodeID
	nm      nodeManifest
	regated regated
}

// regated is a table that has another number of gates than it had when its
// state was saved. It is the zero value for any other node.
type regated struct {
	table *dataflow.RowTable
	saved int // how many gates the saved state has figures of
	// gatesOnly says that those figures are all the state the table's node
	// has, so that there is none to restore.
	gatesOnly bool
}

// regatedTables returns those tables by the node of the graph. stored is what
// the last commit says of the tables.
//
// Only the gates may have changed, beside rules that keep no state. With the
// same query, the node that has the table's ID and label is the one that saved
// the state, and the state is of the same kind. If the query changed too,
// that is not known, and it is an error.
func regatedTables(prog *program, graph *dataflow.Graph, stored map[string]tableMeta) (map[dataflow.NodeID]regated, error) {
	if !prog.dynamic {
		return nil, nil
	}
	tables := map[dataflow.NodeID]regated{}
	for _, info := range prog.tables {
		before, known := stored[info.Name]
		table, ok := graph.Table(info.Name).(*dataflow.RowTable)
		if !known || !ok {
			continue
		}
		saved, now := plan.GateCount(before.Definition), plan.GateCount(info.Definition)
		if saved == now {
			continue
		}
		if plan.QueryChanged(before.Definition, info.Definition) {
			return nil, fmt.Errorf("%w: table %s has %d gates and had %d, and its query changed too: change the gates first, let the pipeline commit an epoch, and then change the query",
				dataflow.ErrSnapshotMismatch, info.Name, now, saved)
		}
		tables[table.ID()] = regated{table: table, saved: saved, gatesOnly: !table.KeepsState()}
	}
	return tables, nil
}

// restoreNodes restores the nodes of jobs, of the manifest of epoch, at
// the same time: the state of one node does not depend on another's. It
// returns the error of the first job in order that failed.
func (r *runner) restoreNodes(ctx context.Context, g *dataflow.Graph, epoch uint64, jobs []restoreJob) error {
	if len(jobs) == 1 {
		return r.restoreNode(ctx, g, jobs[0], epoch)
	}
	errs := make([]error, len(jobs))
	sem := make(chan struct{}, max(runtime.GOMAXPROCS(0), 1))
	var wg sync.WaitGroup
	for i, j := range jobs {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			errs[i] = r.restoreNode(ctx, g, j, epoch)
		})
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// readNodeFile reads a node file whose size the manifest recorded, into a
// buffer of that size. A longer file is still read whole: the size is what
// it had when it was written, and a newer format may hold more. A shorter
// one was cut off, and restoring a node from half its state would lose
// whatever the rest stood for without a word, so it is an error.
func (r *runner) readNodeFile(ctx context.Context, key string, size int) ([]byte, error) {
	rc, err := r.ckpt.b.Open(ctx, key)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	data := make([]byte, size, size+1)
	n, err := io.ReadFull(rc, data)
	switch {
	case errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF):
		return nil, fmt.Errorf("read %s: %d bytes, but the manifest records %d: the file is incomplete or was replaced", key, n, size)
	case err != nil:
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	rest, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", key, err)
	}
	return append(data, rest...), nil
}

// restoreNode restores the node of job, which is one of g, from its files in
// the manifest of epoch.
func (r *runner) restoreNode(ctx context.Context, g *dataflow.Graph, job restoreJob, epoch uint64) error {
	id, nm := job.id, job.nm
	var files [][]byte
	for _, f := range nm.Files {
		if f.Data != nil {
			files = append(files, f.Data)
			continue
		}
		data, err := r.readNodeFile(ctx, nodeKey(f.Epoch, nm.ID), f.Size)
		if errors.Is(err, storage.ErrNotExist) {
			return permanent(fmt.Errorf("state of epoch %d: node %d (%s): file of epoch %d is missing", epoch, nm.ID, nm.Label, f.Epoch))
		}
		if err != nil {
			return err
		}
		files = append(files, data)
	}
	if len(files) == 0 {
		return permanent(fmt.Errorf("state of epoch %d: node %d (%s) has no files", epoch, nm.ID, nm.Label))
	}
	restore := func() error { return g.RestoreNode(id, nm.Label, files[0], files[1:]...) }
	if job.regated.table != nil {
		plain := restore
		restore = func() error { return job.regated.table.RestoreGated(job.regated.saved, plain) }
	}
	if err := guard("restore", restore); err != nil {
		return &restoreFailed{err}
	}
	return nil
}

// owners returns, for every node of g, the table it computes: the table's
// own node, and the operators between it and the sources and other tables
// it reads. Sources belong to no table (""). A node that two tables share
// is marked "?".
func owners(g *dataflow.Graph) []string {
	own := make([]string, g.Len())
	for _, t := range g.Tables() {
		seen := map[dataflow.NodeID]bool{}
		stack := []dataflow.NodeID{t.ID()}
		for len(stack) > 0 {
			id := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			n := g.Node(id)
			if seen[id] || (id != t.ID() && (n.Kind() == dataflow.KindSource || n.Kind() == dataflow.KindTable)) {
				continue
			}
			seen[id] = true
			if own[id] != "" && own[id] != t.Name() {
				own[id] = "?"
			} else {
				own[id] = t.Name()
			}
			stack = append(stack, n.Inputs()...)
		}
	}
	return own
}

// restoreFailed is an error of loadState from the graph rather than from
// storage: the saved state does not fit the graph, or cannot be decoded.
type restoreFailed struct{ err error }

func (e *restoreFailed) Error() string { return e.err.Error() }
func (e *restoreFailed) Unwrap() error { return e.err }

// pruneState deletes the state files of the epochs before keepFrom (old
// checkpoints keep their manifest in state/<epoch>.json, newer ones in the
// commit record), then every node file of an epoch up to upTo that no kept
// manifest points to: superseded full snapshots and their deltas, and files
// of attempts that crashed before their commit record.
//
// prune runs first and has deleted the commit records before keepFrom, so
// the epochs whose manifests are still live are exactly those that still
// have one.
func (r *runner) pruneState(ctx context.Context, keepFrom, upTo uint64) error {
	c := r.ckpt
	var kept []uint64
	var old, files []string
	for info, err := range c.b.List(ctx, commitsDir) {
		if err != nil {
			return err
		}
		if epoch, parsed := parseEpochKey(info.Key, commitsDir, ".json"); parsed && epoch >= keepFrom {
			kept = append(kept, epoch)
		}
	}
	for info, err := range c.b.List(ctx, stateDir) {
		if err != nil {
			return err
		}
		switch k := info.Key; {
		case strings.HasPrefix(k, nodesDir):
			files = append(files, k)
		default:
			if epoch, parsed := parseEpochKey(k, stateDir, ".json"); parsed && epoch < keepFrom {
				old = append(old, k)
			} else if e, ok := parseEpochKey(k, stateDir, ".gob"); ok && e < keepFrom {
				old = append(old, k)
			}
		}
	}
	for _, k := range old {
		if err := c.b.Delete(ctx, k); err != nil && !errors.Is(err, storage.ErrNotExist) {
			return err
		}
	}
	live := map[string]bool{}
	for _, e := range kept {
		m := r.manifests[e]
		if m == nil {
			var ok bool
			var err error
			if m, ok, err = c.readManifest(ctx, e); err != nil {
				return err
			} else if !ok {
				continue
			}
		}
		for _, n := range m.Nodes {
			for _, f := range n.Files {
				if f.Data == nil {
					live[nodeKey(f.Epoch, n.ID)] = true
				}
			}
		}
	}
	for e := range r.manifests {
		if e < keepFrom {
			delete(r.manifests, e)
		}
	}
	for _, k := range files {
		if e, ok := parseNodeKey(k); ok && e <= upTo && !live[k] {
			if err := c.b.Delete(ctx, k); err != nil && !errors.Is(err, storage.ErrNotExist) {
				return err
			}
		}
	}
	return nil
}

// remember keeps a manifest in memory, so that pruning need not read it.
func (r *runner) remember(m *stateManifest) {
	if r.manifests == nil {
		r.manifests = map[uint64]*stateManifest{}
	}
	r.manifests[m.Epoch] = m
}

// StateSize returns the size in bytes of the operator state of a pipeline
// as of its latest committed epoch (Checkpoint.StateBytes of
// ReadCheckpoint).
func StateSize(ctx context.Context, location, pipeline string) (int64, error) {
	cp, err := ReadCheckpoint(ctx, location, pipeline)
	return cp.StateBytes, err
}

// stateBytes returns the size of each node's files, by node ID.
func (m *stateManifest) stateBytes() map[int]int64 {
	out := map[int]int64{}
	if m == nil {
		return out
	}
	for _, nm := range m.Nodes {
		full, deltas := nm.size()
		out[nm.ID] = int64(full + deltas)
	}
	return out
}
