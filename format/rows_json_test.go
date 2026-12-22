package format

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Compare a reader that remembers the fields with one starting from the
// same schema but no memory of field order. Include the error text because
// the file source uses its line number to locate a bad record.
func FuzzJSONRepeatedFields(f *testing.F) {
	const first = `{"id":1,"name":"abc","data":{"v":2}}`
	for _, input := range []string{
		first, first + "\n", first + "\r\n",
		`{"id":999999999999999999}`, `{"id":9223372036854775807}`, `{"id":9223372036854775808}`,
		`{"id":1,"name":"abc","data":{"v":2,"v":4}}`, `{"id":1,"name":"abc","data":[[[{}]]]}`,
		`{"id":1,"name":"abc","data":{{}}`, `{"id":123456789012345678x}`,
		`{"id":0,"name":"","data":[1,2]}`, `{"id":null,"name":null,"data":null}`,
		`{"id":-1,"name":"ü","data":{"v": "}"}}`, `{"id":2,"name":"a\"b","data":{}}`,
		`{"id":2,"name":"other","data":{"x":1,"x":2},"new":true}`,
		`{"id":3,"name":"x","data":{"a":1},"id":4}`, `{"id":1.5,"name":true}`,
		`{"id":01}`, `{"id":+2}`, `{"id":1,}`, `{"id":2,"name":"x","data":{"v":}}`,
		`{"id":1,"name":"x","data":{}} {}`, "{\"id\":1,\"name\":\"\xff\"}",
	} {
		f.Add(input)
	}
	f.Fuzz(func(t *testing.T, input string) {
		warm := JSONRows(strings.NewReader(first + "\n" + first + "\n" + input))
		for range 2 {
			if _, err := warm.Next(); err != nil {
				t.Fatal(err)
			}
		}
		warm.Changes()
		cold := JSONRows(strings.NewReader("\n\n"+input), WithSchema(warm.Schema()))
		got, gotErr := warm.Next()
		want, wantErr := cold.Next()
		if got != want || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) ||
			!warm.Schema().Equal(cold.Schema()) || !slices.Equal(warm.Changes(), cold.Changes()) {
			t.Fatalf("cached %v, %v, %v; fresh %v, %v, %v", got, gotErr, warm.Schema(), want, wantErr, cold.Schema())
		}
	})
}
