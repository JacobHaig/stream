package plan

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/uhstray-io/stream/row"
	"github.com/uhstray-io/stream/zset"
)

// The schema the nested tests read their JSON documents with.
const docSchema = "id BIGINT, tags ARRAY<STRING>, price DECIMAL(6,2), info STRUCT<name: STRING, n: INT>, attrs MAP<STRING, BIGINT>"

// randDoc returns a JSON document from a small domain: fields of the right
// and of the wrong type, missing fields, repeated names, and now and then
// text that is not JSON or is not an object.
func randDoc(random *rand.Rand) string {
	switch random.IntN(12) {
	case 0:
		return pick(random, `{"id": 1,`, `[1, 2]`, `null`, `"text"`, ``, `{"id": 1} {"id": 2}`)
	}
	var fields []string
	if random.IntN(5) > 0 {
		fields = append(fields, `"id": `+pick(random, "1", "2", "3", "1.5", `"7"`, "null", "99999999999999999999"))
	}
	if random.IntN(5) > 0 {
		var tags []string
		for range random.IntN(4) {
			tags = append(tags, pick(random, `"a"`, `"b"`, `"a"`, "null", "7", "true", `"\u00e9\/"`))
		}
		fields = append(fields, `"tags": `+pick(random, "["+strings.Join(tags, ", ")+"]", "null", `"a"`))
	}
	if random.IntN(4) > 0 {
		fields = append(fields, `"price": `+pick(random, "12.345", "-0.005", "1e2", `"7.5"`, "10000.5", "0", `"x"`))
	}
	if random.IntN(4) > 0 {
		fields = append(fields, `"info": `+pick(random, `{"name": "ann", "n": 1}`, `{"n": 2, "extra": [1, {"x": 2}]}`, `{"name": 5}`, "[]", "null"))
	}
	if random.IntN(3) > 0 {
		var entries []string
		for range random.IntN(4) {
			entries = append(entries, pick(random, `"x"`, `"y"`, `"z"`)+": "+pick(random, "1", "2", "null", `"s"`))
		}
		fields = append(fields, `"attrs": {`+strings.Join(entries, ", ")+"}")
	}
	if random.IntN(6) == 0 {
		fields = append(fields, `"id": 4`) // a repeated name: the last wins
	}
	random.Shuffle(len(fields), func(left, right int) { fields[left], fields[right] = fields[right], fields[left] })
	return "{" + strings.Join(fields, ", ") + "}"
}

// refFromJSON reads a document the way from_json(raw, docSchema) must,
// with encoding/json and not the planner's reader.
func refFromJSON(text string) row.Value {
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.UseNumber()
	var document any
	if err := decoder.Decode(&document); err != nil {
		return row.Null()
	}
	if _, err := decoder.Token(); err != io.EOF {
		return row.Null()
	}
	object, ok := document.(map[string]any)
	if !ok {
		return row.Null()
	}
	integer := func(value any) row.Value {
		if number, ok := value.(json.Number); ok {
			if parsed, err := strconv.ParseInt(string(number), 10, 64); err == nil {
				return row.Int(parsed)
			}
		}
		return row.Null()
	}
	str := func(value any) row.Value {
		switch value := value.(type) {
		case nil:
			return row.Null()
		case string:
			return row.String(value)
		case json.Number:
			return row.String(string(value))
		case bool:
			return row.String(strconv.FormatBool(value))
		}
		var buffer bytes.Buffer
		if err := json.NewEncoder(&buffer).Encode(value); err != nil {
			panic(err)
		}
		return row.String(strings.TrimSpace(buffer.String()))
	}
	fields := []row.Field{{Name: "id", Value: integer(object["id"])}, {Name: "tags"}, {Name: "price"}, {Name: "info"}, {Name: "attrs"}}
	if tags, ok := object["tags"].([]any); ok {
		elements := make([]row.Value, len(tags))
		for index, tag := range tags {
			elements[index] = str(tag)
		}
		fields[1].Value = row.Array(elements...)
	}
	switch price := object["price"].(type) {
	case json.Number:
		fields[2].Value, _ = row.ParseDecimal(string(price), 6, 2)
	case string:
		fields[2].Value, _ = row.ParseDecimal(price, 6, 2)
	}
	if info, ok := object["info"].(map[string]any); ok {
		fields[3].Value = row.Struct(row.Field{Name: "name", Value: nameOf(info["name"])}, row.Field{Name: "n", Value: integer(info["n"])})
	}
	if attrs, ok := object["attrs"].(map[string]any); ok {
		var keys, values []row.Value
		for key, value := range attrs {
			keys, values = append(keys, row.String(key)), append(values, integer(value))
		}
		fields[4].Value = row.Map(keys, values)
	}
	return row.Struct(fields...)
}

// nameOf is a STRING field read from a JSON value with no nested objects.
func nameOf(value any) row.Value {
	switch value := value.(type) {
	case string:
		return row.String(value)
	case json.Number:
		return row.String(string(value))
	}
	return row.Null()
}

// TestNestedMatchesRecompute feeds random JSON documents, with updates and
// deletes, through from_json, field access, subscripts, to_json and the
// generators, and after every epoch compares each table with the same query
// computed from scratch over the whole input.
func TestNestedMatchesRecompute(t *testing.T) {
	docs := &memSource{name: "docs", schema: schema("k int, raw string"), retracting: true}
	scan := Scan{Source: docs}
	parsed := Scan{Table: "parsed"}
	tables := []*Table{
		mv("parsed", Project{Input: scan, Items: []Item{{Expr: C("k")}, {Expr: Fn("from_json", C("raw"), V(docSchema)), Name: "body"}}}),
		mv("parts", Project{Input: parsed, Items: []Item{
			{Expr: C("k")},
			{Expr: C("body.id"), Name: "id"},
			{Expr: Field{Struct: C("body.info"), Name: "name"}, Name: "name"},
			{Expr: Subscript{Collection: C("body.tags"), Key: V(1)}, Name: "second"},
			{Expr: Subscript{Collection: C("body.attrs"), Key: V("x")}, Name: "x"},
			{Expr: Fn("to_json", C("body.info")), Name: "info_json"},
			{Expr: Add(C("body.price"), V(1)), Name: "price_up"},
		}}),
		mv("tags", Project{Input: parsed, Items: []Item{{Expr: C("k")}, {Expr: C("body.id"), Name: "id"}, {Expr: Fn("explode", C("body.tags")), Name: "tag"}}}),
		mv("positions", Project{Input: parsed, Items: []Item{{Expr: Fn("posexplode_outer", C("body.tags"))}, {Expr: C("k")}}}),
		mv("entries", Project{Input: parsed, Items: []Item{{Expr: C("k")}, {Expr: Fn("explode", C("body.attrs"))}}}),
		mv("tag_counts", Aggregate{Input: Scan{Table: "tags"}, Keys: []Item{{Expr: C("tag")}},
			Aggs: []Agg{{Func: AggCount, Name: "n"}, {Func: AggSum, Args: []Expr{C("id")}, Name: "ids"}}}),
		mv("by_info", Aggregate{Input: parsed, Keys: []Item{{Expr: C("body.info"), Name: "info"}}, Aggs: []Agg{{Func: AggCount, Name: "n"}}}),
		mv("bodies", Distinct{Input: Project{Input: parsed, Items: []Item{{Expr: C("body")}}}}),
	}
	for seed := range uint64(15) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			random := rand.New(rand.NewPCG(seed, 44))
			prog := compileT(t, &Pipeline{Name: "nested", Parallelism: 1 + int(seed%3), Tables: tables})
			runner := newRunner(t, prog)
			current := bag{}
			for step := range 10 {
				runner.mustStep(map[string]Batch{"docs": randDocBatch(random, docs.schema, current)})
				for name, want := range refNested(current) {
					if got, wanted := runner.rows(name), bagText(want); !slices.Equal(got, wanted) {
						t.Fatalf("step %d: table %s:\n got %v\nwant %v", step, name, got, wanted)
					}
				}
			}
		})
	}
}

// randDocBatch inserts new documents and deletes or updates present ones.
func randDocBatch(random *rand.Rand, schema *row.Schema, current bag) Batch {
	batch := Batch{Schema: schema}
	change := func(document row.Row, weight int64) {
		batch.Rows = append(batch.Rows, zset.Change[row.Row]{Row: document, Weight: weight})
		current[document] += weight
		if current[document] == 0 {
			delete(current, document)
		}
	}
	var present []row.Row
	for document := range current {
		present = append(present, document)
	}
	slices.SortFunc(present, func(left, right row.Row) int { return strings.Compare(left.Encoding(), right.Encoding()) })
	for range random.IntN(4) {
		if len(present) == 0 {
			break
		}
		old := present[random.IntN(len(present))]
		if current[old] <= 0 {
			continue
		}
		change(old, -1)
		if random.IntN(2) == 0 { // an update: the same key, a new document
			change(row.Make(old.Get(0), row.String(randDoc(random))), 1)
		}
	}
	for range random.IntN(5) {
		change(row.Make(row.Int(int64(random.IntN(5))), row.String(randDoc(random))), 1)
	}
	return batch
}

// refNested computes every table of TestNestedMatchesRecompute from the
// whole input.
func refNested(documents bag) map[string]bag {
	out := map[string]bag{}
	for _, name := range []string{"parsed", "parts", "tags", "positions", "entries", "tag_counts", "by_info", "bodies"} {
		out[name] = bag{}
	}
	type tagCount struct {
		count int64
		ids   *int64
	}
	counts := map[row.Value]*tagCount{}
	infos := map[row.Value]int64{}
	for document, weight := range documents {
		key, body := document.Get(0), refFromJSON(document.Get(1).Str())
		out["parsed"][row.Make(key, body)] += weight
		field := func(name string) row.Value {
			if body.IsNull() {
				return row.Null()
			}
			value, _ := body.Field(name)
			return value
		}
		docID, tags, price, info, attrs := field("id"), field("tags"), field("price"), field("info"), field("attrs")
		name, second, attrX, infoJSON, priceUp := row.Null(), row.Null(), row.Null(), row.Null(), row.Null()
		if !info.IsNull() {
			name, _ = info.Field("name")
			infoJSON = row.String(info.String())
		}
		if !tags.IsNull() && tags.Len() > 1 {
			second = tags.Element(1)
		}
		if !attrs.IsNull() {
			attrX, _ = attrs.Lookup(row.String("x"))
		}
		if !price.IsNull() {
			high, low, scale := price.Decimal()
			if scale != 2 || high != 0 && high != -1 {
				panic("price")
			}
			priceUp = must(row.ParseDecimal(strconv.FormatFloat(float64(int64(low))/100+1, 'f', 2, 64), 7, 2))
		}
		out["parts"][row.Make(key, docID, name, second, attrX, infoJSON, priceUp)] += weight
		var elements []row.Value
		if !tags.IsNull() {
			for index := range tags.Len() {
				elements = append(elements, tags.Element(index))
			}
		}
		for index, tag := range elements {
			out["tags"][row.Make(key, docID, tag)] += weight
			out["positions"][row.Make(row.Int(int64(index)), tag, key)] += weight
			entry := counts[tag]
			if entry == nil {
				entry = &tagCount{}
				counts[tag] = entry
			}
			entry.count += weight
			if !docID.IsNull() {
				if entry.ids == nil {
					entry.ids = new(int64)
				}
				*entry.ids += docID.Int() * weight
			}
		}
		if len(elements) == 0 {
			out["positions"][row.Make(row.Null(), row.Null(), key)] += weight
		}
		if !attrs.IsNull() {
			for index := range attrs.Len() {
				entryKey, entryValue := attrs.EntryAt(index)
				out["entries"][row.Make(key, entryKey, entryValue)] += weight
			}
		}
		infos[info] += weight
		out["bodies"][row.Make(body)] = 1
	}
	for tag, entry := range counts {
		if entry.count == 0 {
			continue
		}
		ids := row.Null()
		if entry.ids != nil {
			ids = row.Int(*entry.ids)
		}
		out["tag_counts"][row.Make(tag, row.Int(entry.count), ids)] = 1
	}
	for info, count := range infos {
		if count != 0 {
			out["by_info"][row.Make(info, row.Int(count))] = 1
		}
	}
	for name, rows := range out {
		out[name] = clean(rows)
	}
	return out
}
