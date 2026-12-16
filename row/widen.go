package row

// A column can widen from Int to Float, and the rows written before it did
// still hold Ints. As rows, 5 and 5.0 are different: one could be counted,
// merged or retracted while the other stays. So wherever a row is read
// against a schema, an Int in a Float column is turned into the Float of
// the same number, and each number in a column is one value.

// FloatColumns returns the positions of the schema's Float columns: those
// WidenInts looks at. It is nil for a schema with none, and for a nil
// schema.
func (schema *Schema) FloatColumns() []int {
	var positions []int
	for index := range schema.Len() {
		if schema.Column(index).Kind == KindFloat {
			positions = append(positions, index)
		}
	}
	return positions
}

// WidenInts returns given with every Int at one of positions turned into
// the Float of the same number. It reports false, and returns given itself,
// when there was none. builder is scratch space, so that a caller with many
// rows allocates only for the rows that change.
func WidenInts(builder *Builder, given Row, positions []int) (Row, bool) {
	found := false
	for _, position := range positions {
		if given.Get(position).Kind() == KindInt {
			found = true
			break
		}
	}
	if !found {
		return given, false
	}
	builder.Reset()
	for position, value := range given.All() {
		builder.Set(position, value)
	}
	for _, position := range positions {
		if value := given.Get(position); value.Kind() == KindInt {
			builder.Set(position, Float(float64(value.Int())))
		}
	}
	return builder.Row(), true
}
