package decimal

import (
	"math"
	"math/big"
	"math/rand/v2"
	"testing"
)

// randomInt128 draws numbers of every size, with the edges near zero, near
// 2^63, near 10^38 and near 2^127 drawn often.
func randomInt128(random *rand.Rand) Int128 {
	var number Int128
	switch random.IntN(6) {
	case 0:
		number = FromInt64(random.Int64N(2001) - 1000)
	case 1:
		number = FromInt64(math.MaxInt64 - random.Int64N(3))
	case 2:
		number, _ = Pow10(MaxPrecision).Sub(FromInt64(random.Int64N(3)))
	case 3:
		number = Int128{High: math.MaxInt64, Low: math.MaxUint64 - random.Uint64N(3)}
	default:
		number = Int128{High: int64(random.Uint64() >> random.IntN(64)), Low: random.Uint64()}
	}
	if random.IntN(2) == 0 {
		number = number.Neg()
	}
	return number
}

// fits128 reports whether a big.Int has 127 bits and a sign or fewer.
func fits128(value *big.Int) bool { return value.BitLen() <= 127 }

// operation is the result of one operation, and what math/big says it is.
type operation struct {
	name string
	got  Int128
	fits bool
	want *big.Int
}

// TestArithmeticMatchesBig: add, subtract, multiply, compare and the round
// trip through big.Int give what math/big gives, and report an overflow
// exactly when 128 bits cannot hold the result.
func TestArithmeticMatchesBig(t *testing.T) {
	random := rand.New(rand.NewPCG(1, 2))
	for range 200_000 {
		left, right := randomInt128(random), randomInt128(random)
		bigLeft, bigRight := left.Big(), right.Big()
		if back, fits := FromBig(bigLeft); !fits || back != left {
			t.Fatalf("FromBig(%s) = %v, %v", bigLeft, back, fits)
		}
		sum, sumFits := left.Add(right)
		difference, differenceFits := left.Sub(right)
		product, productFits := left.Mul(right)
		checks := []operation{
			{"+", sum, sumFits, new(big.Int).Add(bigLeft, bigRight)},
			{"-", difference, differenceFits, new(big.Int).Sub(bigLeft, bigRight)},
			{"*", product, productFits, new(big.Int).Mul(bigLeft, bigRight)},
		}
		for _, check := range checks {
			if check.fits != fits128(check.want) {
				t.Fatalf("%s %s %s: fits %v, want %v", bigLeft, check.name, bigRight, check.fits, !check.fits)
			}
			if check.fits && check.got.Big().Cmp(check.want) != 0 {
				t.Fatalf("%s %s %s = %s, want %s", bigLeft, check.name, bigRight, check.got.Big(), check.want)
			}
		}
		if got, want := left.Cmp(right), bigLeft.Cmp(bigRight); got != want {
			t.Fatalf("Cmp(%s, %s) = %d, want %d", bigLeft, bigRight, got, want)
		}
	}
}

// TestRescaleAndCompare: rescaling rounds half away from zero, and Compare
// across scales agrees with exact fractions.
func TestRescaleAndCompare(t *testing.T) {
	random := rand.New(rand.NewPCG(3, 4))
	for range 100_000 {
		number := randomInt128(random)
		from, target := random.IntN(40), random.IntN(40)
		got, fits := Rescale(number, from, target)
		want := RescaleBig(number.Big(), from, target)
		if fits != fits128(want) || fits && got.Big().Cmp(want) != 0 {
			t.Fatalf("Rescale(%s, %d, %d) = %s, %v, want %s", number.Big(), from, target, got.Big(), fits, want)
		}
		other := randomInt128(random)
		otherScale := random.IntN(40)
		wantOrder := Rat(number, from).Cmp(Rat(other, otherScale))
		if order := Compare(number, from, other, otherScale); order != wantOrder {
			t.Fatalf("Compare(%s@%d, %s@%d) = %d, want %d", number.Big(), from, other.Big(), otherScale, order, wantOrder)
		}
	}
	for _, testCase := range []struct {
		number       int64
		from, target int
		want         int64
	}{
		{125, 2, 1, 13}, {-125, 2, 1, -13}, {124, 2, 1, 12}, {-124, 2, 1, -12},
		{5, 1, 0, 1}, {-5, 1, 0, -1}, {4, 1, 0, 0}, {15, 0, 2, 1500},
		{math.MaxInt64, 0, 20, 0}, {math.MaxInt64, 19, 0, 1}, {-math.MaxInt64, 19, 0, -1},
		{math.MaxInt64, 40, 0, 0},
	} {
		got, fits := Rescale(FromInt64(testCase.number), testCase.from, testCase.target)
		if testCase.target-testCase.from == 20 {
			if fits {
				t.Errorf("Rescale(%d, %d, %d) fits", testCase.number, testCase.from, testCase.target)
			}
			continue
		}
		if value, _ := got.Int64(); !fits || value != testCase.want {
			t.Errorf("Rescale(%d, %d, %d) = %d, %v, want %d", testCase.number, testCase.from, testCase.target, value, fits, testCase.want)
		}
	}
}

// TestFits: a number fits a precision when it has at most that many digits.
func TestFits(t *testing.T) {
	top, _ := Pow10(MaxPrecision).Sub(FromInt64(1))
	for _, testCase := range []struct {
		number    Int128
		precision int
		want      bool
	}{
		{FromInt64(99), 2, true}, {FromInt64(100), 2, false}, {FromInt64(-99), 2, true}, {FromInt64(-100), 2, false},
		{FromInt64(0), 1, true}, {top, MaxPrecision, true}, {top.Neg(), MaxPrecision, true},
		{Pow10(MaxPrecision), MaxPrecision, false}, {Pow10(MaxPrecision).Neg(), MaxPrecision, false},
		{Int128{High: math.MinInt64}, MaxPrecision, false},
	} {
		if got := testCase.number.Fits(testCase.precision); got != testCase.want {
			t.Errorf("%s fits %d = %v, want %v", testCase.number.Big(), testCase.precision, got, testCase.want)
		}
	}
}

// TestParseAndAppend: text is read exactly and written with every digit of
// its scale.
func TestParseAndAppend(t *testing.T) {
	for _, testCase := range []struct {
		text             string
		scale, precision int
		want             string // "" for an error, "overflow" when it does not fit
	}{
		{"12.50", 2, 10, "12.50"},
		{"12.5", 2, 10, "12.50"},
		{"-0.05", 2, 10, "-0.05"},
		{".5", 1, 3, "0.5"},
		{"+7", 0, 3, "7"},
		{"1e3", 0, 10, "1000"},
		{"2.5E-2", 3, 10, "0.025"},
		{"0.125", 2, 10, "0.13"},
		{"-0.125", 2, 10, "-0.13"},
		{"0.124", 2, 10, "0.12"},
		{"0.004", 2, 10, "0.00"},
		{"999.995", 2, 5, "overflow"},
		{"999.994", 2, 5, "999.99"},
		{"99999999999999999999999999999999999999", 0, 38, "99999999999999999999999999999999999999"},
		{"100000000000000000000000000000000000000", 0, 38, "overflow"},
		{"0.00000000000000000000000000000000000000000001", 2, 10, "0.00"},
		{"", 0, 1, ""},
		{"-", 0, 1, ""},
		{".", 0, 1, ""},
		{"1.2.3", 0, 1, ""},
		{"1e", 0, 1, ""},
		{"12a", 0, 3, ""},
		{" 1", 0, 3, ""},
	} {
		whole, from, err := Parse(testCase.text)
		if testCase.want == "" {
			if err == nil {
				t.Errorf("Parse(%q) read %s at scale %d", testCase.text, whole, from)
			}
			continue
		}
		if err != nil {
			t.Errorf("Parse(%q): %v", testCase.text, err)
			continue
		}
		number, fits := Round(whole, from, testCase.scale, testCase.precision)
		got := "overflow"
		if fits {
			got = String(number, testCase.scale)
		}
		if got != testCase.want {
			t.Errorf("%q as DECIMAL(%d, %d) = %s, want %s", testCase.text, testCase.precision, testCase.scale, got, testCase.want)
		}
	}
}

// TestFloatConversions: a float64 converts to the decimal nearest its exact
// binary value, and a decimal to the float64 nearest it.
func TestFloatConversions(t *testing.T) {
	for _, testCase := range []struct {
		value            float64
		scale, precision int
		want             string
	}{
		{0.1, 2, 10, "0.10"},
		{0.125, 2, 10, "0.13"},
		{-0.125, 2, 10, "-0.13"},
		{1.005, 2, 10, "1.00"}, // 1.005 is 1.00499999999999989... in binary
		{1e16, 0, 17, "10000000000000000"},
		{1e16, 0, 16, "overflow"},
		{5e-324, 10, 38, "0.0000000000"},
		{math.Inf(1), 0, 38, "overflow"},
		{math.NaN(), 0, 38, "overflow"},
	} {
		number, fits := FromFloat64(testCase.value, testCase.scale, testCase.precision)
		got := "overflow"
		if fits {
			got = String(number, testCase.scale)
		}
		if got != testCase.want {
			t.Errorf("FromFloat64(%v, %d, %d) = %s, want %s", testCase.value, testCase.scale, testCase.precision, got, testCase.want)
		}
	}
	random := rand.New(rand.NewPCG(5, 6))
	for range 20_000 {
		number, scale := randomInt128(random), random.IntN(39)
		want, _ := Rat(number, scale).Float64()
		if got := Float64(number, scale); got != want {
			t.Fatalf("Float64(%s, %d) = %v, want %v", number.Big(), scale, got, want)
		}
		value := math.Float64frombits(random.Uint64())
		if math.IsNaN(value) {
			continue
		}
		wantOrder := -1
		if !math.IsInf(value, 0) {
			wantOrder = Rat(number, scale).Cmp(new(big.Rat).SetFloat64(value))
		} else if value < 0 {
			wantOrder = 1
		}
		if order := CompareFloat(number, scale, value); order != wantOrder {
			t.Fatalf("CompareFloat(%s, %d, %v) = %d, want %d", number.Big(), scale, value, order, wantOrder)
		}
	}
}

// TestParseShortAgreesWithParse: the short form gives what Parse gives for
// every text it takes, and leaves the rest to Parse.
func TestParseShortAgreesWithParse(t *testing.T) {
	random := rand.New(rand.NewPCG(5, 8))
	pieces := []string{"", "-", "+", "0", "7", "9", "12", ".", "999999999", "000", "e3", "x"}
	texts := []string{"999999999999999999", "-999999999999999999", "9999999999999999999", "1.", ".5", "-.5", "+", "-", "."}
	for range 20000 {
		var text string
		for range 1 + random.IntN(5) {
			text += pieces[random.IntN(len(pieces))]
		}
		texts = append(texts, text)
	}
	for _, text := range texts {
		number, scale, short := ParseShort(text)
		whole, wantScale, err := Parse(text)
		if !short {
			continue
		}
		if err != nil || whole.Cmp(number.Big()) != 0 || scale != wantScale {
			t.Fatalf("ParseShort(%q) = %s at scale %d; Parse gives %v at scale %d, %v", text, String(number, 0), scale, whole, wantScale, err)
		}
	}
	if _, _, short := ParseShort("9999999999999999999"); short {
		t.Error("ParseShort took 19 digits")
	}
}
