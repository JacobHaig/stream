package shapes

import (
	"math"
	"slices"
	"time"
)

// Fit is a least-squares fit of
//
//	time = PerFile*files + PerRow*rows + PerEpoch*epochs
//
// across the shapes of a matrix. The three costs are what the user wants
// to know: what one more file costs, what one more row costs, and what
// one more epoch costs.
//
// The fit weighs every shape the same in relative terms, not in
// milliseconds: without that, the one slowest shape decides the three
// costs and the fit says nothing about the others.
//
// MedianOff and WorstBy are how far the fit is from the measured time,
// as a fraction of it, for the middle shape and for the worst one; Worst
// names that shape. They are the honest answer to "how well does the fit
// hold". A model with three straight-line terms cannot describe a cost
// that grows with the square of the file count, so a shape the fit is
// badly wrong about is itself the finding: look at that shape's own
// split. R2 is the usual figure, on the same relative scale.
type Fit struct {
	PerFile   float64 `json:"per_file_us"`
	PerRow    float64 `json:"per_row_us"`
	PerEpoch  float64 `json:"per_epoch_us"`
	R2        float64 `json:"r2"`
	MedianOff float64 `json:"median_off"`
	Worst     string  `json:"worst_shape"`
	WorstBy   float64 `json:"worst_by"`
	N         int     `json:"shapes"`
	OK        bool    `json:"ok"`
}

// Predict is the time the fit expects a shape to take.
func (f Fit) Predict(r Result) time.Duration {
	us := f.PerFile*float64(r.Files) + f.PerRow*float64(r.TotalRows()) +
		f.PerEpoch*float64(max(r.Shape.Epochs, 1))
	return time.Duration(us) * time.Microsecond
}

// FitCosts fits the three costs to the results, in microseconds per file,
// per row and per epoch. It needs at least three shapes; with fewer, or
// with shapes that do not tell the three terms apart, OK is false.
func FitCosts(res []Result) Fit {
	f := Fit{N: len(res)}
	if len(res) < 3 {
		return f
	}
	// Normal equations for the three columns (files, rows, epochs).
	var a [3][3]float64
	var b [3]float64
	col := func(r Result) [3]float64 {
		return [3]float64{float64(r.Files), float64(r.TotalRows()), float64(max(r.Shape.Epochs, 1))}
	}
	// Each shape is weighted by 1/time^2, so the fit minimises relative
	// error and the slowest shape does not decide the answer on its own.
	for _, r := range res {
		y := float64(r.Wall.Microseconds())
		if y <= 0 {
			return f
		}
		x, w := col(r), 1/(y*y)
		for i := range 3 {
			for j := range 3 {
				a[i][j] += w * x[i] * x[j]
			}
			b[i] += w * x[i] * y
		}
	}
	sol, ok := solve3(a, b)
	if !ok {
		return f
	}
	f.PerFile, f.PerRow, f.PerEpoch, f.OK = sol[0], sol[1], sol[2], true

	var offs []float64
	var ssRes, ssTot float64
	for _, r := range res {
		x, y := col(r), float64(r.Wall.Microseconds())
		pred := sol[0]*x[0] + sol[1]*x[1] + sol[2]*x[2]
		rel := (pred - y) / y
		offs = append(offs, math.Abs(rel))
		ssRes += rel * rel
		if math.Abs(rel) > f.WorstBy {
			f.WorstBy, f.Worst = math.Abs(rel), r.Name
		}
	}
	// The baseline the fit is compared with: every shape takes the
	// geometric mean time, scored on the same relative scale.
	var logs float64
	for _, r := range res {
		logs += math.Log(float64(r.Wall.Microseconds()))
	}
	mean := math.Exp(logs / float64(len(res)))
	for _, r := range res {
		y := float64(r.Wall.Microseconds())
		ssTot += ((mean - y) / y) * ((mean - y) / y)
	}
	if ssTot > 0 {
		f.R2 = 1 - ssRes/ssTot
	}
	slices.Sort(offs)
	f.MedianOff = offs[len(offs)/2]
	return f
}

// solve3 solves a 3x3 system by elimination with partial pivoting. It
// reports false for a matrix that is too close to singular, which happens
// when the shapes do not tell the three costs apart.
func solve3(a [3][3]float64, b [3]float64) ([3]float64, bool) {
	var x [3]float64
	for c := range 3 {
		p := c
		for r := c + 1; r < 3; r++ {
			if math.Abs(a[r][c]) > math.Abs(a[p][c]) {
				p = r
			}
		}
		if math.Abs(a[p][c]) < 1e-9 {
			return x, false
		}
		a[c], a[p] = a[p], a[c]
		b[c], b[p] = b[p], b[c]
		for r := c + 1; r < 3; r++ {
			f := a[r][c] / a[c][c]
			for k := c; k < 3; k++ {
				a[r][k] -= f * a[c][k]
			}
			b[r] -= f * b[c]
		}
	}
	for r := 2; r >= 0; r-- {
		s := b[r]
		for k := r + 1; k < 3; k++ {
			s -= a[r][k] * x[k]
		}
		x[r] = s / a[r][r]
	}
	return x, true
}
