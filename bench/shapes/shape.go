package shapes

import (
	"fmt"
	"strings"
)

// A Shape is one way of arranging the same rows: how many files they are
// split into, how many rows each file holds, and how many epochs the
// files arrive in. Total rows is Files times RowsPerFile, and the matrix
// keeps that the same across shapes so that the shape is the only thing
// that changes.
type Shape struct {
	Name        string `json:"name"`
	Files       int    `json:"files"`
	RowsPerFile int    `json:"rows_per_file"`
	// Epochs is how many batches the files arrive in. 1 is one full
	// load; Files is one file per epoch.
	Epochs int `json:"epochs"`
}

// TotalRows is the rows the shape delivers.
func (s Shape) TotalRows() int { return s.Files * s.RowsPerFile }

// FilesPerEpoch is about how many files arrive in one epoch.
func (s Shape) FilesPerEpoch() float64 {
	return float64(s.Files) / float64(max(s.Epochs, 1))
}

// Matrix returns the shapes of a matrix over rows rows: the same rows
// split different ways, so that the per-file, per-row and per-epoch costs
// can be told apart. A split that does not divide rows exactly is left
// out, and so is one that repeats another.
//
// The last two shapes are a pair on purpose: the same thousand files as
// one full load and as a hundred small epochs.
func Matrix(rows int) []Shape {
	var out []Shape
	add := func(s Shape) {
		if s.Files <= 0 || s.RowsPerFile <= 0 || s.TotalRows() != rows {
			return
		}
		for _, had := range out {
			if had.Files == s.Files && had.Epochs == s.Epochs {
				return
			}
		}
		out = append(out, s)
	}
	for _, files := range []int{1, 100, 10_000, rows} {
		if files > 0 && rows%files == 0 {
			add(Shape{Name: fmt.Sprintf("%s x %s, 1 epoch", count(files, "file"), count(rows/files, "row")),
				Files: files, RowsPerFile: rows / files, Epochs: 1})
		}
	}
	// One row per epoch: as many epochs as rows.
	add(Shape{Name: "1 row per epoch", Files: rows, RowsPerFile: 1, Epochs: rows})
	// The full-load against incremental pair.
	if rows%1000 == 0 {
		add(Shape{Name: "1k files, 1 epoch (full load)", Files: 1000, RowsPerFile: rows / 1000, Epochs: 1})
		add(Shape{Name: "1k files, 100 epochs", Files: 1000, RowsPerFile: rows / 1000, Epochs: 100})
	}
	return out
}

// Select returns the shapes of Matrix whose names contain one of the
// given words, or all of them when words is empty. A shape that several
// words match is returned once, and the order is that of the matrix, so
// a word that matches more than meant costs no extra runs.
func Select(all []Shape, words []string) ([]Shape, error) {
	if len(words) == 0 {
		return all, nil
	}
	take := make([]bool, len(all))
	for _, w := range words {
		w = strings.TrimSpace(w)
		if w == "" {
			continue
		}
		found := false
		for i, s := range all {
			if strings.Contains(s.Name, w) {
				take[i], found = true, true
			}
		}
		if !found {
			return nil, fmt.Errorf("shapes: no shape matches %q", w)
		}
	}
	var out []Shape
	for i, s := range all {
		if take[i] {
			out = append(out, s)
		}
	}
	return out, nil
}

// count writes "1 file" or "100 files", with k and M for round numbers.
func count(n int, unit string) string {
	s := fmt.Sprint(n)
	switch {
	case n >= 1_000_000 && n%1_000_000 == 0:
		s = fmt.Sprintf("%dM", n/1_000_000)
	case n >= 1000 && n%1000 == 0:
		s = fmt.Sprintf("%dk", n/1000)
	}
	if n == 1 {
		return s + " " + unit
	}
	return s + " " + unit + "s"
}
