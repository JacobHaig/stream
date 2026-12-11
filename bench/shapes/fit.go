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
	PerFile    float64 `json:"per_file_us"`
	PerRow     float64 `json:"per_row_us"`
	PerEpoch   float64 `json:"per_epoch_us"`
	RSquared   float64 `json:"r2"`
	MedianOff  float64 `json:"median_off"`
	Worst      string  `json:"worst_shape"`
	WorstBy    float64 `json:"worst_by"`
	ShapeCount int     `json:"shapes"`
	Solved     bool    `json:"ok"`
}

// Predict is the time the fit expects a shape to take.
func (fit Fit) Predict(result Result) time.Duration {
	microseconds := fit.PerFile*float64(result.Files) + fit.PerRow*float64(result.TotalRows()) +
		fit.PerEpoch*float64(max(result.Shape.Epochs, 1))
	return time.Duration(microseconds) * time.Microsecond
}

// FitCosts fits the three costs to the results, in microseconds per file,
// per row and per epoch. It needs at least three shapes; with fewer, or
// with shapes that do not tell the three terms apart, OK is false.
func FitCosts(res []Result) Fit {
	fit := Fit{ShapeCount: len(res)}
	if len(res) < 3 {
		return fit
	}
	// Normal equations for the three columns (files, rows, epochs).
	var matrix [3][3]float64
	var rightHandSide [3]float64
	col := func(result Result) [3]float64 {
		return [3]float64{float64(result.Files), float64(result.TotalRows()), float64(max(result.Shape.Epochs, 1))}
	}
	// Each shape is weighted by 1/time^2, so the fit minimises relative
	// error and the slowest shape does not decide the answer on its own.
	for _, result := range res {
		measured := float64(result.Wall.Microseconds())
		if measured <= 0 {
			return fit
		}
		terms, weight := col(result), 1/(measured*measured)
		for i := range 3 {
			for j := range 3 {
				matrix[i][j] += weight * terms[i] * terms[j]
			}
			rightHandSide[i] += weight * terms[i] * measured
		}
	}
	sol, solved := solve3(matrix, rightHandSide)
	if !solved {
		return fit
	}
	fit.PerFile, fit.PerRow, fit.PerEpoch, fit.Solved = sol[0], sol[1], sol[2], true

	var offs []float64
	var ssRes, ssTot float64
	for _, result := range res {
		terms, measured := col(result), float64(result.Wall.Microseconds())
		pred := sol[0]*terms[0] + sol[1]*terms[1] + sol[2]*terms[2]
		rel := (pred - measured) / measured
		offs = append(offs, math.Abs(rel))
		ssRes += rel * rel
		if math.Abs(rel) > fit.WorstBy {
			fit.WorstBy, fit.Worst = math.Abs(rel), result.Name
		}
	}
	// The baseline the fit is compared with: every shape takes the
	// geometric mean time, scored on the same relative scale.
	var logs float64
	for _, result := range res {
		logs += math.Log(float64(result.Wall.Microseconds()))
	}
	mean := math.Exp(logs / float64(len(res)))
	for _, result := range res {
		measured := float64(result.Wall.Microseconds())
		ssTot += ((mean - measured) / measured) * ((mean - measured) / measured)
	}
	if ssTot > 0 {
		fit.RSquared = 1 - ssRes/ssTot
	}
	slices.Sort(offs)
	fit.MedianOff = offs[len(offs)/2]
	return fit
}

// solve3 solves a 3x3 system by elimination with partial pivoting. It
// reports false for a matrix that is too close to singular, which happens
// when the shapes do not tell the three costs apart.
func solve3(matrix [3][3]float64, rightHandSide [3]float64) ([3]float64, bool) {
	var solution [3]float64
	for c := range 3 {
		pivot := c
		for r := c + 1; r < 3; r++ {
			if math.Abs(matrix[r][c]) > math.Abs(matrix[pivot][c]) {
				pivot = r
			}
		}
		if math.Abs(matrix[pivot][c]) < 1e-9 {
			return solution, false
		}
		matrix[c], matrix[pivot] = matrix[pivot], matrix[c]
		rightHandSide[c], rightHandSide[pivot] = rightHandSide[pivot], rightHandSide[c]
		for r := c + 1; r < 3; r++ {
			factor := matrix[r][c] / matrix[c][c]
			for k := c; k < 3; k++ {
				matrix[r][k] -= factor * matrix[c][k]
			}
			rightHandSide[r] -= factor * rightHandSide[c]
		}
	}
	for r := 2; r >= 0; r-- {
		residual := rightHandSide[r]
		for k := r + 1; k < 3; k++ {
			residual -= matrix[r][k] * solution[k]
		}
		solution[r] = residual / matrix[r][r]
	}
	return solution, true
}
