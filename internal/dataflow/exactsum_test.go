package dataflow

import (
	"bytes"
	"encoding/gob"
	"errors"
	"math"
	"math/big"
	"math/rand/v2"
	"reflect"
	"slices"
	"testing"
)

// weighted is one change of a sum.
type weighted struct {
	value  float64
	weight int64
}

// exactly computes a sum and a mean with big.Rat, which shares no code with
// FloatSum.
func exactly(changes []weighted) (sum, mean float64) {
	total, count := new(big.Rat), int64(0)
	for _, change := range changes {
		term := new(big.Rat).SetFloat64(change.value)
		total.Add(total, term.Mul(term, new(big.Rat).SetInt64(change.weight)))
		count += change.weight
	}
	sum, _ = total.Float64()
	if count > 0 {
		mean, _ = total.Quo(total, new(big.Rat).SetInt64(count)).Float64()
	}
	return sum, mean
}

// floatDraws are ways to draw values: each stresses another part of a sum.
var floatDraws = map[string]func(*rand.Rand) float64{
	"tenths": func(random *rand.Rand) float64 { return float64(random.IntN(2000)-1000) / 10 },
	"near and far": func(random *rand.Rand) float64 {
		return []float64{1e16, -1e16, 1.25, 0.1, -0.1, 1e300, -1e300, 5e-324, -5e-324, 3}[random.IntN(10)]
	},
	"any bits": func(random *rand.Rand) float64 {
		for {
			if value := math.Float64frombits(random.Uint64()); !math.IsNaN(value) && !math.IsInf(value, 0) {
				return value
			}
		}
	},
	"subnormal": func(random *rand.Rand) float64 { return math.Float64frombits(random.Uint64N(1 << 53)) },
	"largest":   func(random *rand.Rand) float64 { return math.MaxFloat64 * float64(1-2*random.IntN(2)) },
	// Sums that lie on or next to the middle between two float64s.
	"halves": func(random *rand.Rand) float64 {
		return math.Ldexp(float64(1-2*random.IntN(2)), random.IntN(112)-56)
	},
}

func TestFloatSumIsExact(t *testing.T) {
	for name, draw := range floatDraws {
		t.Run(name, func(t *testing.T) {
			for seed := range uint64(300) {
				random := rand.New(rand.NewPCG(seed, 11))
				var sum FloatSum
				var changes []weighted
				for range 1 + random.IntN(30) {
					change := weighted{draw(random), 1}
					switch random.IntN(8) {
					case 0:
						change.weight = random.Int64N(1 << 40)
					case 1, 2, 3:
						if len(changes) > 0 {
							earlier := changes[random.IntN(len(changes))]
							change = weighted{earlier.value, -earlier.weight}
						}
					}
					changes = append(changes, change)
					sum.Add(change.value, change.weight)
				}
				count := int64(0)
				for _, change := range changes {
					count += change.weight
				}
				wantSum, wantMean := exactly(changes)
				if got := sum.Float64(); got != wantSum {
					t.Fatalf("seed %d: sum %v, want %v of %v", seed, got, wantSum, changes)
				}
				if count > 0 {
					if got := sum.Mean(count); got != wantMean {
						t.Fatalf("seed %d: mean %v, want %v of %v", seed, got, wantMean, changes)
					}
				}

				// Any order gives the same sum, down to its saved bytes, and
				// so does going on from a saved one.
				var other FloatSum
				random.Shuffle(len(changes), func(left, right int) { changes[left], changes[right] = changes[right], changes[left] })
				for index, change := range changes {
					if index == len(changes)/2 {
						other = saveAndLoad(t, other)
					}
					other.Add(change.value, change.weight)
				}
				if path, same := equalState(reflect.ValueOf(sum), reflect.ValueOf(other), "sum"); !same {
					t.Fatalf("seed %d: another order differs at %s", seed, path)
				}
				one, _ := sum.GobEncode()
				two, _ := other.GobEncode()
				if !bytes.Equal(one, two) {
					t.Fatalf("seed %d: another order is saved as %x, want %x", seed, two, one)
				}

				// Taking everything out again leaves nothing behind.
				for _, change := range changes {
					other.Add(change.value, -change.weight)
				}
				if !reflect.DeepEqual(other, FloatSum{}) {
					t.Fatalf("seed %d: %+v is left of an empty sum", seed, other)
				}
			}
		})
	}
}

func saveAndLoad(t *testing.T, sum FloatSum) FloatSum {
	t.Helper()
	type holder struct{ Sum FloatSum }
	var saved bytes.Buffer
	if err := gob.NewEncoder(&saved).Encode(holder{sum}); err != nil {
		t.Fatal(err)
	}
	var loaded holder
	if err := gob.NewDecoder(&saved).Decode(&loaded); err != nil {
		t.Fatal(err)
	}
	return loaded.Sum
}

func TestFloatSumOfSpecialValues(t *testing.T) {
	infinity, missing := math.Inf(1), math.NaN()
	for _, testCase := range []struct {
		name string
		in   []float64
		out  []float64
		want float64
	}{
		{"infinity stays", []float64{1, infinity}, nil, infinity},
		{"infinity leaves", []float64{1, infinity}, []float64{infinity}, 1},
		{"minus infinity", []float64{1, -infinity}, nil, -infinity},
		{"both infinities", []float64{infinity, -infinity}, nil, missing},
		{"one of both leaves", []float64{infinity, -infinity}, []float64{infinity}, -infinity},
		{"not a number leaves", []float64{0.1, missing, 0.2}, []float64{missing}, 0.30000000000000004},
		{"not a number stays", []float64{missing, infinity}, []float64{infinity}, missing},
		{"too large and back", []float64{1e308, 1e308, 5}, []float64{1e308}, 1e308},
		{"too large", []float64{1e308, 1e308}, nil, infinity},
		{"too large is made good", []float64{1e308, 1e308, -1e308}, nil, 1e308},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var sum FloatSum
			for _, value := range testCase.in {
				sum.Add(value, 1)
			}
			sum = saveAndLoad(t, sum)
			for _, value := range testCase.out {
				sum.Add(value, -1)
			}
			same := func(got float64) bool {
				return got == testCase.want || math.IsNaN(got) && math.IsNaN(testCase.want)
			}
			if got := sum.Float64(); !same(got) {
				t.Errorf("sum %v, want %v", got, testCase.want)
			}
			if loaded := saveAndLoad(t, sum); !same(loaded.Float64()) {
				t.Errorf("sum %v after a restart, want %v", loaded.Float64(), testCase.want)
			}
		})
	}
	var sum FloatSum
	sum.Add(1e308, 2)
	if got := sum.Mean(2); got != 1e308 {
		t.Errorf("the mean of two values of 1e308 is %v", got)
	}
}

// Plus must leave the sum it reads alone, also where the two share memory.
func TestFloatSumPlusIntegers(t *testing.T) {
	var integers IntegerSum
	integers.Add(math.MaxInt64, 4)
	for _, values := range [][]float64{{0.5}, {1e300, 1e-300}} {
		var sum FloatSum
		for _, value := range values {
			sum.Add(value, 1)
		}
		before, _ := sum.GobEncode()
		both := sum.Plus(integers)
		if after, _ := sum.GobEncode(); !bytes.Equal(before, after) {
			t.Errorf("Plus changed %v", values)
		}
		total := new(big.Rat).Mul(new(big.Rat).SetInt64(math.MaxInt64), new(big.Rat).SetInt64(4))
		for _, value := range values {
			total.Add(total, new(big.Rat).SetFloat64(value))
		}
		expected, _ := total.Float64()
		if got := both.Float64(); got != expected {
			t.Errorf("%v and the integers are %v, want %v", values, got, expected)
		}
	}
}

func TestIntegerSumIsExact(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 11))
	edges := []int64{math.MinInt64, math.MaxInt64, -1, 0, 1, math.MinInt64 + 1}
	for range 2000 {
		var sum IntegerSum
		want := new(big.Int)
		for range random.IntN(6) {
			value, weight := edges[random.IntN(len(edges))], random.Int64N(9)-4
			if random.IntN(2) == 0 {
				value = int64(random.Uint64())
			}
			sum.Add(value, weight)
			want.Add(want, new(big.Int).Mul(big.NewInt(value), big.NewInt(weight)))
		}
		if sum.String() != want.String() {
			t.Fatalf("sum %s, want %s", sum, want)
		}
		if total, fits := sum.Int64(); fits != want.IsInt64() || fits && total != want.Int64() {
			t.Fatalf("sum %s gives %d, %v", want, total, fits)
		}
	}
}

func TestDamagedFloatSumIsRefused(t *testing.T) {
	var sum FloatSum
	sum.Add(0.1, 1)
	whole, _ := sum.GobEncode()
	for _, encoded := range [][]byte{nil, {0x80}, {0}, {sumSpecial, 0, 2}, {0, 0xFF, 0xFF, 0xFF, 0x7F, 1}, append(slices.Clone(whole), make([]byte, 600)...)} {
		if err := new(FloatSum).GobDecode(encoded); !errors.Is(err, errState) {
			t.Errorf("%x gives %v, want an error", encoded, err)
		}
	}
}

func BenchmarkFloatSumAdd(b *testing.B) {
	for _, shape := range []struct {
		name string
		far  float64
	}{{"narrow", 0}, {"big", 1e300}} {
		b.Run(shape.name, func(b *testing.B) {
			var sum FloatSum
			sum.Add(shape.far, 1)
			b.ReportAllocs()
			for turn := 0; b.Loop(); turn++ {
				sum.Add(float64(turn%1000)/10, 1)
			}
		})
	}
}

func BenchmarkFloatSumRead(b *testing.B) {
	var sum FloatSum
	for index := range 1000 {
		sum.Add(float64(index)/10, 1)
	}
	b.ReportAllocs()
	for b.Loop() {
		if sum.Float64() < sum.Mean(1000) {
			b.Fatal("the sum is less than the mean")
		}
	}
}
