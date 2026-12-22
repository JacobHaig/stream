package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"testing"

	dyn "github.com/uhstray-io/stream"
	"github.com/uhstray-io/stream/plan"
	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/storage"
)

// joined is a pipeline with a join and two aggregates: orders join users,
// counted per name; and users counted per country, a node that only
// changes when users do.
func joined(users string) func(*lake) *dyn.Pipeline {
	return func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("joined", dyn.Storage(l.storage))
		p.StreamingTable("orders", p.ReadFiles("order_files", l.landing, dyn.JSON))
		p.StreamingTable("users", p.ReadFiles("user_files", users, dyn.JSON))
		p.MaterializedView("per_name", p.ReadTable("orders").Join(p.ReadTable("users"), "user_id = id").
			GroupBy("name").Agg(dyn.Count().As("n")))
		p.MaterializedView("per_country", p.ReadTable("users").GroupBy("country").Agg(dyn.Count().As("n")))
		return p
	}
}

func putFile(t *testing.T, url, key, body string) {
	t.Helper()
	b, err := storage.Open(t.Context(), url)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Put(t.Context(), key, strings.NewReader(body)); err != nil {
		t.Fatal(err)
	}
}

// ckptBucket opens a pipeline's checkpoint folder.
func ckptBucket(t *testing.T, ckpt, pipeline string) storage.Bucket {
	t.Helper()
	root, err := storage.Open(t.Context(), ckpt)
	if err != nil {
		t.Fatal(err)
	}
	b, err := storage.Sub(root, pipeline)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func latestManifest(t *testing.T, ckpt, pipeline string) *stateManifest {
	t.Helper()
	c := checkpoints{ckptBucket(t, ckpt, pipeline)}
	epoch, ok, err := c.latestCommit(t.Context())
	if err != nil || !ok {
		t.Fatalf("latest commit: %v %v", ok, err)
	}
	m, ok, err := c.readManifest(t.Context(), epoch)
	if err != nil || !ok {
		t.Fatalf("manifest of epoch %d: %v %v", epoch, ok, err)
	}
	return m
}

func nodeByLabel(m *stateManifest, prefix string) []nodeManifest {
	var out []nodeManifest
	for _, n := range m.Nodes {
		if strings.HasPrefix(n.Label, prefix) {
			out = append(out, n)
		}
	}
	return out
}

func listKeys(t *testing.T, b storage.Bucket, prefix string) []string {
	t.Helper()
	var keys []string
	for info, err := range b.List(t.Context(), prefix) {
		if err != nil {
			t.Fatal(err)
		}
		keys = append(keys, info.Key)
	}
	return keys
}

// TestStateIsIncremental: after the first epoch, an epoch writes only the
// nodes it changed, as small deltas; the others keep their files. Each run
// is a new engine, so the state is rebuilt from the full file and the
// deltas every time, and the tables still equal a run from scratch.
func TestStateIsIncremental(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	// Enough users and orders that the join keeps deltas: a state small
	// enough to ride in the manifest is written in full
	// (TestSmallStateRidesInTheManifest).
	var people strings.Builder
	people.WriteString(`{"id":1,"name":"ann","country":"fr"}` + "\n" + `{"id":2,"name":"bob","country":"de"}` + "\n")
	orders := []string{`{"oid":1,"user_id":1}`, `{"oid":2,"user_id":2}`}
	for id := 100; id < 1100; id++ {
		fmt.Fprintf(&people, `{"id":%d,"name":"person-%d","country":"c%d"}`+"\n", id, id, id%3)
		orders = append(orders, fmt.Sprintf(`{"oid":%d,"user_id":%d}`, 1000+id, id))
	}
	putFile(t, users, "u1.json", people.String())
	l.drop(orders...)
	def := joined(users)
	l.mustRun(def(l))
	for i := range 6 {
		l.drop(fmt.Sprintf(`{"oid":%d,"user_id":%d}`, 10+i, 1+i%2))
		l.mustRun(def(l))
	}
	m := latestManifest(t, l.ckpt, "joined")
	if m.Epoch != 7 {
		t.Fatalf("manifest epoch %d, want 7", m.Epoch)
	}
	joins := nodeByLabel(m, "join")
	if len(joins) != 1 {
		t.Fatalf("join nodes %+v", m.Nodes)
	}
	j := joins[0]
	if len(j.Files) != 7 || j.Files[0].Delta || !j.Files[6].Delta {
		t.Errorf("join files %+v, want a full snapshot then 6 deltas", j.Files)
	}
	full, deltas := j.size()
	if deltas/6 >= full {
		t.Errorf("join deltas %d bytes each on average, full %d: deltas should be small", deltas/6, full)
	}
	// The manifest records the size of every piece; the choice between a
	// delta and a full snapshot depends on it. A small piece rides in the
	// manifest instead of a file of its own.
	b := ckptBucket(t, l.ckpt, "joined")
	for _, n := range m.Nodes {
		for _, f := range n.Files {
			if f.Data != nil {
				if limit := map[bool]int{true: maxInlineDelta, false: maxInlineFull}[f.Delta]; len(f.Data) != f.Size || f.Size > limit {
					t.Errorf("node %d (%s): inline piece of epoch %d has %d bytes, manifest says %d (delta %v)", n.ID, n.Label, f.Epoch, len(f.Data), f.Size, f.Delta)
				}
				continue
			}
			info, err := b.Stat(t.Context(), nodeKey(f.Epoch, n.ID))
			if err != nil {
				t.Fatal(err)
			}
			if info.Size != int64(f.Size) || f.Size == 0 {
				t.Errorf("node %d (%s): file of epoch %d has %d bytes, manifest says %d", n.ID, n.Label, f.Epoch, info.Size, f.Size)
			}
		}
	}
	// The per-country group reads only users, which did not change.
	var untouched int
	for _, n := range nodeByLabel(m, "group") {
		if len(n.Files) == 1 && n.Files[0].Epoch == 1 {
			untouched++
		}
	}
	if untouched != 1 {
		t.Errorf("groups %+v: want the per-country group still at its epoch-1 file", nodeByLabel(m, "group"))
	}
	sameAs(t, l, def, "per_name", "per_country")
	size, err := StateSize(t.Context(), l.ckpt, "joined")
	if err != nil || size == 0 {
		t.Errorf("StateSize = %d, %v", size, err)
	}
}

// TestStatePrune: with two checkpoints kept, every node file left is
// pointed to by a kept manifest, and superseded files are gone.
func TestStatePrune(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	putFile(t, users, "u1.json", `{"id":1,"name":"ann","country":"fr"}`+"\n")
	def := joined(users)
	for i := range 12 {
		l.drop(fmt.Sprintf(`{"oid":%d,"user_id":1}`, i))
		if i == 6 {
			putFile(t, users, "u2.json", `{"id":2,"name":"bob","country":"de"}`+"\n")
		}
		l.mustRun(def(l), KeepCheckpoints(2))
	}
	b := ckptBucket(t, l.ckpt, "joined")
	live := map[string]bool{}
	manifests := 0
	for _, key := range listKeys(t, b, commitsDir) {
		epoch, found := parseEpochKey(key, commitsDir, ".json")
		if !found {
			continue
		}
		manifests++
		m, _, err := checkpoints{b}.readManifest(t.Context(), epoch)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range m.Nodes {
			for _, f := range n.Files {
				if f.Data == nil {
					live[nodeKey(f.Epoch, n.ID)] = true
				}
			}
		}
	}
	if manifests != 2 {
		t.Errorf("%d manifests, want 2", manifests)
	}
	files := listKeys(t, b, nodesDir)
	for _, k := range files {
		if !live[k] {
			t.Errorf("node file %s is not pointed to by a kept manifest", k)
		}
	}
	for k := range live {
		if !strings.Contains(strings.Join(files, " "), k) {
			t.Errorf("manifest points to missing file %s", k)
		}
	}
	sameAs(t, l, def, "per_name", "per_country")
}

// TestStateReadsGobCheckpoints: a checkpoint written before per-node state
// (one gob file per epoch) is restored, and converted to a manifest.
func TestStateReadsGobCheckpoints(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	putFile(t, users, "u1.json", `{"id":1,"name":"ann","country":"fr"}`+"\n")
	def := joined(users)
	l.drop(`{"oid":1,"user_id":1}`)
	l.mustRun(def(l))
	l.drop(`{"oid":2,"user_id":1}`)
	l.mustRun(def(l))

	// Rewrite epoch 2's state in the old layout.
	ctx := t.Context()
	b := ckptBucket(t, l.ckpt, "joined")
	prog, err := compile(ctx, def(l), func(ctx context.Context, src plan.Source) (*row.Schema, error) { return src.Schema(ctx) }, nil)
	if err != nil {
		t.Fatal(err)
	}
	g, err := prog.build()
	if err != nil {
		t.Fatal(err)
	}
	r := &runner{e: New(), ckpt: checkpoints{b}}
	if _, err := r.loadState(ctx, prog, g, 2); err != nil {
		t.Fatal(err)
	}
	var old bytes.Buffer
	if err := g.Snapshot(&old); err != nil {
		t.Fatal(err)
	}
	for _, k := range listKeys(t, b, stateDir) {
		if err := b.Delete(ctx, k); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Put(ctx, epochKey(stateDir, 2, ".gob"), bytes.NewReader(old.Bytes())); err != nil {
		t.Fatal(err)
	}
	// The old layout kept no manifest in the commit record either.
	for _, epoch := range []uint64{1, 2} {
		rec, err := (checkpoints{b}).readCommit(ctx, epoch)
		if err != nil {
			t.Fatal(err)
		}
		rec.State = nil
		data, err := json.Marshal(rec)
		if err != nil {
			t.Fatal(err)
		}
		if err := b.Put(ctx, epochKey(commitsDir, epoch, ".json"), bytes.NewReader(data)); err != nil {
			t.Fatal(err)
		}
	}

	l.drop(`{"oid":3,"user_id":1}`)
	l.mustRun(def(l))
	sameAs(t, l, def, "per_name", "per_country")
	// The conversion wrote epoch 2's state per node; epoch 3's manifest
	// builds on those files, so the old gob is not read again.
	manifest := latestManifest(t, l.ckpt, "joined")
	if manifest.Epoch != 3 {
		t.Errorf("latest manifest %d", manifest.Epoch)
	}
	converted := false
	for _, node := range manifest.Nodes {
		for _, file := range node.Files {
			if file.Epoch == 2 {
				converted = true
			}
		}
	}
	if !converted {
		t.Errorf("epoch 2 was not converted to node files: %+v", manifest.Nodes)
	}
	got, _ := l.rows("per_name")
	if want := map[string]int64{"name=ann:string n=3:int": 1}; !maps.Equal(got, want) {
		t.Errorf("per_name %v, want %v", got, want)
	}
}

// TestRecomputeKeepsState: editing per_name recomputes it (and its join)
// while per_country, whose group has state, is kept: its state is carried
// over by table, though node IDs move, and later epochs build on it.
func TestRecomputeKeepsState(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	putFile(t, users, "u1.json", `{"id":1,"name":"ann","country":"fr"}`+"\n"+`{"id":2,"name":"bob","country":"de"}`+"\n")
	l.drop(`{"oid":1,"user_id":1}`, `{"oid":2,"user_id":2}`)
	edited := func(where string) func(*lake) *dyn.Pipeline {
		return func(l *lake) *dyn.Pipeline {
			p := dyn.NewPipeline("joined", dyn.Storage(l.storage))
			// An extra table first, so that every later node ID moves.
			p.StreamingTable("audit", p.ReadFiles("audit_files", l.landing, dyn.JSON).Select("oid").Where(where))
			p.StreamingTable("orders", p.ReadFiles("order_files", l.landing, dyn.JSON))
			p.StreamingTable("users", p.ReadFiles("user_files", users, dyn.JSON))
			p.MaterializedView("per_name", p.ReadTable("orders").Join(p.ReadTable("users"), "user_id = id").
				Where(where).GroupBy("name").Agg(dyn.Count().As("n")))
			p.MaterializedView("per_country", p.ReadTable("users").GroupBy("country").Agg(dyn.Count().As("n")))
			return p
		}
	}
	l.mustRun(edited("oid > 0")(l))
	l.mustRun(edited("oid > 1")(l))
	ev := lastCommit(t, l.ckpt, "joined")
	for _, te := range ev.Tables {
		want := te.Name == "per_name" || te.Name == "audit"
		if te.Recomputed != want {
			t.Errorf("%s: recomputed %v, want %v", te.Name, te.Recomputed, want)
		}
	}
	sameAs(t, l, edited("oid > 1"), "per_name", "per_country", "audit")

	putFile(t, users, "u2.json", `{"id":3,"name":"cy","country":"fr"}`+"\n")
	l.drop(`{"oid":3,"user_id":3}`)
	l.mustRun(edited("oid > 1")(l))
	sameAs(t, l, edited("oid > 1"), "per_name", "per_country", "audit")
}

// residualJoined joins with a residual predicate (a condition besides the
// key equality), which takes the join's residual path.
func residualJoined(users string) func(*lake) *dyn.Pipeline {
	return func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("rj", dyn.Storage(l.storage))
		p.StreamingTable("orders", p.ReadFiles("order_files", l.landing, dyn.JSON))
		p.StreamingTable("users", p.ReadFiles("user_files", users, dyn.JSON))
		p.MaterializedView("per_name", p.ReadTable("orders").Join(p.ReadTable("users"), "user_id = id AND oid > id").
			GroupBy("name").Agg(dyn.Count().As("n")))
		return p
	}
}

// TestStateResidualJoinDeltas: a join with a residual predicate saves its
// new rows as deltas, so a restart restores them. Only the right side
// changes in the last epoch, which needs the left rows of every epoch.
func TestStateResidualJoinDeltas(t *testing.T) {
	l := newLake(t)
	users := memURL("users")
	putFile(t, users, "u1.json", `{"id":1,"name":"ann","country":"fr"}`+"\n"+`{"id":2,"name":"bob","country":"de"}`+"\n")
	l.drop(`{"oid":5,"user_id":1}`, `{"oid":6,"user_id":2}`)
	def := residualJoined(users)
	l.mustRun(def(l))
	for i := range 4 {
		l.drop(fmt.Sprintf(`{"oid":%d,"user_id":%d}`, 10+i, 1+i%2))
		l.mustRun(def(l))
	}
	putFile(t, users, "u2.json", `{"id":1,"name":"ann2","country":"fr"}`+"\n")
	l.drop(`{"oid":20,"user_id":3}`)
	l.mustRun(def(l))
	sameAs(t, l, def, "per_name")
}

type twoLandings struct{ a, b string }

// keptDef has two independent chains that read one file per epoch: a_t to
// a_cnt, and b_t to b_v (edit filters b_v).
func keptDef(s twoLandings, edit string) func(*lake) *dyn.Pipeline {
	return func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("kp", dyn.Storage(l.storage))
		one := dyn.FileOption("maxFilesPerEpoch", "1")
		p.StreamingTable("a_t", p.ReadFiles("a_src", s.a, dyn.JSON, one))
		p.MaterializedView("a_cnt", p.ReadTable("a_t").GroupBy("g").Agg(dyn.Count().As("n")))
		b := p.ReadTable("b_t")
		p.StreamingTable("b_t", p.ReadFiles("b_src", s.b, dyn.JSON, one))
		if edit != "" {
			b = b.Where(edit)
		}
		p.MaterializedView("b_v", b.Select("id", "amount"))
		return p
	}
}

// TestRecomputeAtRunTimeUsesLatestState: a run starts with a recompute
// (b_v edited), commits more epochs, then a column widens (a second
// recompute in the same run). The second recompute keeps a_t and a_cnt
// from the latest state, not from the state the first one kept.
func TestRecomputeAtRunTimeUsesLatestState(t *testing.T) {
	l := newLake(t)
	s := twoLandings{a: memURL("a"), b: memURL("b")}
	putFile(t, s.a, "a1.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b1.json", `{"id":1,"amount":10}`+"\n")
	l.mustRun(keptDef(s, "")(l))

	putFile(t, s.a, "a2.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b2.json", `{"id":2,"amount":3}`+"\n")
	putFile(t, s.a, "a3.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b3.json", `{"id":3,"amount":2.5}`+"\n")
	def := keptDef(s, "amount > 0")
	l.mustRun(def(l))
	sameAs(t, l, def, "a_t", "a_cnt", "b_t", "b_v")
}

// TestRecomputeAtRunTimeCommitFails: the commit of a recompute found at
// run time (a widened column) fails once. The engine restores the state
// with the program that saved it, retries, and ends equal to a run from
// scratch.
func TestRecomputeAtRunTimeCommitFails(t *testing.T) {
	l := newLake(t)
	s := twoLandings{a: memURL("a"), b: memURL("b")}
	putFile(t, s.a, "a1.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b1.json", `{"id":1,"amount":10}`+"\n")
	// b_sum's state holds int sums until amount widens to float: the
	// program of the recompute differs from the one that saved the state.
	def := func(l *lake) *dyn.Pipeline {
		p := keptDef(s, "")(l)
		p.MaterializedView("b_sum", p.ReadTable("b_t").GroupBy().Agg(dyn.Sum("amount").As("total")))
		return p
	}
	l.mustRun(def(l))

	putFile(t, s.a, "a2.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b2.json", `{"id":2,"amount":3}`+"\n")
	putFile(t, s.a, "a3.json", `{"g":"y"}`+"\n")
	putFile(t, s.b, "b3.json", `{"id":3,"amount":2.5}`+"\n")
	failed := 0
	fail := withHook(func(_ string, p hookPoint, epoch uint64) error {
		if p == hookAfterTables && epoch == 3 && failed == 0 {
			failed++
			return fmt.Errorf("injected commit failure")
		}
		return nil
	})
	l.mustRun(def(l), fail)
	if failed != 1 {
		t.Fatalf("the injected failure ran %d times, want 1", failed)
	}
	if ev := lastCommit(t, l.ckpt, "kp"); ev.Epoch != 3 || ev.Cause != CauseRecompute {
		t.Fatalf("last commit epoch %d cause %q, want epoch 3, a recompute", ev.Epoch, ev.Cause)
	}
	sameAs(t, l, def, "a_t", "a_cnt", "b_t", "b_v", "b_sum")

	// The next run restores the state that the retried recompute saved.
	putFile(t, s.a, "a4.json", `{"g":"x"}`+"\n")
	putFile(t, s.b, "b4.json", `{"id":4,"amount":1.5}`+"\n")
	l.mustRun(def(l))
	sameAs(t, l, def, "a_t", "a_cnt", "b_t", "b_v", "b_sum")
}

// TestStateCDCIsIncremental: an AUTO CDC table writes its state as deltas
// after the first epoch, like every other stateful node, and a new engine
// rebuilt from the full file and the deltas gives the same table.
func TestStateCDCIsIncremental(t *testing.T) {
	l := newLake(t)
	def := func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("cdc", dyn.Storage(l.storage))
		p.AutoCDC("users", p.ReadFiles("user_files", l.landing, dyn.JSON),
			dyn.Keys("id"), dyn.SequenceBy("seq"))
		return p
	}
	// Enough keys that the state keeps deltas: a state small enough to
	// ride in the manifest is written in full (TestSmallStateRidesInTheManifest).
	var rows []string
	for i := range 1000 {
		rows = append(rows, fmt.Sprintf(`{"id":%d,"name":"u%d","seq":1}`, i, i))
	}
	l.drop(rows...)
	l.mustRun(def(l))
	for i := range 4 {
		l.drop(fmt.Sprintf(`{"id":%d,"name":"new%d","seq":2}`, i, i))
		l.mustRun(def(l))
	}
	m := latestManifest(t, l.ckpt, "cdc")
	tables := nodeByLabel(m, "table")
	if len(tables) != 1 {
		t.Fatalf("table nodes %+v", m.Nodes)
	}
	f := tables[0].Files
	if len(f) != 5 || f[0].Delta || !f[4].Delta {
		t.Errorf("cdc table files %+v, want a full snapshot then 4 deltas", f)
	}
	sameAs(t, l, def, "users")
}

// TestSmallStateRidesInTheManifest: a node whose whole state is small never
// costs a file. Here every epoch changes every group, so a delta is as big
// as the full snapshot and too big to ride in the manifest; the full
// snapshot fits, and replaces the chain instead. Each run is a new engine,
// so the state is restored from the manifest every time.
func TestSmallStateRidesInTheManifest(t *testing.T) {
	l := newLake(t)
	def := func(l *lake) *dyn.Pipeline {
		p := dyn.NewPipeline("small", dyn.Storage(l.storage))
		p.StreamingTable("events", p.ReadFiles("event_files", l.landing, dyn.JSON))
		p.MaterializedView("per_key", p.ReadTable("events").GroupBy("k").Agg(dyn.Count().As("n"), dyn.Sum("v").As("total")))
		return p
	}
	const keys = 120
	b := ckptBucket(t, l.ckpt, "small")
	for epoch := range 6 {
		var rows []string
		for key := range keys {
			rows = append(rows, fmt.Sprintf(`{"k":"key-%03d","v":%d}`, key, epoch*keys+key))
		}
		l.drop(rows...)
		l.mustRun(def(l))
		m := latestManifest(t, l.ckpt, "small")
		groups := nodeByLabel(m, "group")
		if len(groups) != 1 {
			t.Fatalf("group nodes %+v", m.Nodes)
		}
		group := groups[0]
		if full := group.Files[0]; full.Delta || full.Data == nil || full.Size <= maxInlineDelta || full.Size > maxInlineFull {
			t.Fatalf("epoch %d: group's full snapshot is %d bytes (delta %v, inline %v), want an inline full snapshot of more than %d and at most %d bytes",
				epoch+1, full.Size, full.Delta, full.Data != nil, maxInlineDelta, maxInlineFull)
		}
		if len(group.Files) != 1 || group.Files[0].Epoch != m.Epoch {
			t.Errorf("epoch %d: group pieces %d, the first of epoch %d; want one full snapshot of epoch %d", epoch+1, len(group.Files), group.Files[0].Epoch, m.Epoch)
		}
		for _, key := range listKeys(t, b, nodesDir) {
			if strings.HasSuffix(key, fmt.Sprintf("-%d.bin", group.ID)) {
				t.Errorf("epoch %d: node file %s for the group, whose state fits in the manifest", epoch+1, key)
			}
		}
		sameAs(t, l, def, "per_key")
	}
}
